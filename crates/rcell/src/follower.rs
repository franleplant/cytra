//! The follower side of fleet durability: this node holds other owners'
//! unproven frames on disk.
//!
//! Per cell, a directory under `<data>/follower/` holds the frames
//! (`e<epoch>-<txid>.ltx`, each fsynced) and `state.json`, the cell's
//! [`FollowerCell`]: seal mark and fragments. Every answer is given only
//! after the frame or the seal is durable, which is what makes a fleet
//! acknowledgement as strong as the bucket's (specs/FleetDurability.tla).

use anyhow::{Context, Result};
use rcell_logic::fleet::{Accepted, FollowerCell, Fragment, Refusal};
use rcell_logic::{Epoch, Txid};
use serde::{Deserialize, Serialize};
use sha2::Digest;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

pub struct FollowerStore {
    root: PathBuf,
    lock: Mutex<()>,
}

/// `POST /peer/frame`: hold one frame.
#[derive(Serialize, Deserialize)]
pub struct FrameReq {
    pub cell: String,
    pub owner: String,
    /// The owner's node session (binds the fragment to this incarnation).
    #[serde(default)]
    pub owner_session: String,
    pub epoch: Epoch,
    pub base: Txid,
    pub txid: Txid,
    #[serde(with = "crate::types::b64")]
    pub data: Vec<u8>,
}

#[derive(Serialize, Deserialize)]
pub enum FrameResp {
    Held(Txid),
    Sealed,
    Gap(Txid),
}

/// `POST /peer/seal`: seal through `epoch` (or only read, `seal: false`).
#[derive(Serialize, Deserialize)]
pub struct SealReq {
    pub cell: String,
    pub epoch: Epoch,
    pub seal: bool,
}

/// `POST /peer/fetch`: one held frame.
#[derive(Serialize, Deserialize)]
pub struct FetchReq {
    pub cell: String,
    pub epoch: Epoch,
    pub txid: Txid,
}

/// `POST /peer/forget`: the owner proved frames through `through` in the
/// bucket; drop them.
#[derive(Serialize, Deserialize)]
pub struct ForgetReq {
    pub cell: String,
    pub epoch: Epoch,
    pub through: Txid,
}

fn fsync_dir(dir: &Path) -> std::io::Result<()> {
    std::fs::File::open(dir)?.sync_all()
}

fn write_durable(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let tmp = path.with_extension("tmp");
    let mut f = std::fs::File::create(&tmp)?;
    f.write_all(bytes)?;
    f.sync_all()?;
    std::fs::rename(&tmp, path)?;
    fsync_dir(path.parent().unwrap_or(Path::new(".")))
}

impl FollowerStore {
    pub fn new(root: PathBuf) -> Result<Self> {
        std::fs::create_dir_all(&root)?;
        Ok(FollowerStore { root, lock: Mutex::new(()) })
    }

    fn dir(&self, cell: &str) -> PathBuf {
        self.root.join(hex::encode(&sha2::Sha256::digest(cell.as_bytes())[..12]))
    }

    fn load(&self, cell: &str) -> Result<FollowerCell> {
        match std::fs::read(self.dir(cell).join("state.json")) {
            Ok(b) => Ok(serde_json::from_slice(&b)?),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(FollowerCell::default()),
            Err(e) => Err(e.into()),
        }
    }

    fn save(&self, cell: &str, st: &FollowerCell) -> Result<()> {
        self.ensure_dir(cell)?;
        let dir = self.dir(cell);
        write_durable(&dir.join("state.json"), &serde_json::to_vec(st)?)?;
        Ok(())
    }

    /// The cell's directory, its entry in the root durable before use (a
    /// power cut must not lose a directory whose files were fsynced).
    fn ensure_dir(&self, cell: &str) -> Result<()> {
        let dir = self.dir(cell);
        if !dir.exists() {
            std::fs::create_dir_all(&dir)?;
            fsync_dir(&self.root)?;
        }
        Ok(())
    }

    fn frame_path(&self, cell: &str, epoch: Epoch, txid: Txid) -> PathBuf {
        self.dir(cell).join(format!("e{epoch}-{txid}.ltx"))
    }

    /// Hold frame `txid` of `epoch`: the frame is on disk before the state
    /// that claims it.
    pub fn append(&self, r: &FrameReq) -> Result<Result<Accepted, Refusal>> {
        let _g = self.lock.lock().unwrap();
        let mut st = self.load(&r.cell)?;
        let mut probe = st.clone();
        let res = probe.accept(r.epoch, rcell_logic::fleet::owner_of(&r.owner_session), r.base, r.txid);
        if let Ok(a) = &res {
            if a.appended {
                self.ensure_dir(&r.cell)?;
                write_durable(&self.frame_path(&r.cell, r.epoch, r.txid), &r.data).context("writing frame")?;
                st = probe;
                self.save(&r.cell, &st)?;
            }
        }
        Ok(res)
    }

    /// Seal through `epoch` (persisted) and report its fragment.
    pub fn seal(&self, r: &SealReq) -> Result<Option<Fragment>> {
        let _g = self.lock.lock().unwrap();
        let mut st = self.load(&r.cell)?;
        if !r.seal {
            return Ok(st.fragments.get(&r.epoch).copied());
        }
        let frag = st.seal(r.epoch);
        self.save(&r.cell, &st)?;
        Ok(frag)
    }

    pub fn fetch(&self, r: &FetchReq) -> Result<Option<Vec<u8>>> {
        match std::fs::read(self.frame_path(&r.cell, r.epoch, r.txid)) {
            Ok(b) => Ok(Some(b)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// Drop frames the bucket holds: the fragment of `epoch` now starts at
    /// `through` (persisted, so later calls only delete new frames), and the
    /// cell's older epochs are covered by the bucket once a newer owner proves
    /// its own frames (that owner settled every owed recovery first).
    pub fn forget(&self, r: &ForgetReq) -> Result<()> {
        let _g = self.lock.lock().unwrap();
        let mut st = self.load(&r.cell)?;
        let freed = st.advance(r.epoch, r.through);
        let older: Vec<(Epoch, Fragment)> = st.fragments.range(..r.epoch).map(|(e, f)| (*e, *f)).collect();
        if freed.is_none() && older.is_empty() {
            return Ok(());
        }
        st.forget_through(r.epoch.saturating_sub(1));
        // State first: a crash after it leaves only unreferenced files.
        self.save(&r.cell, &st)?;
        if let Some((from, to)) = freed {
            for t in from + 1..=to {
                let _ = std::fs::remove_file(self.frame_path(&r.cell, r.epoch, t));
            }
        }
        for (e, frag) in older {
            for t in frag.base + 1..=frag.end {
                let _ = std::fs::remove_file(self.frame_path(&r.cell, e, t));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frames_and_seals_survive_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let req = |txid| FrameReq {
            cell: "actor/C/x".into(),
            owner: "a".into(),
            owner_session: "s".into(),
            epoch: 3,
            base: 10,
            txid,
            data: vec![txid as u8; 8],
        };
        {
            let s = FollowerStore::new(dir.path().into()).unwrap();
            assert!(s.append(&req(11)).unwrap().is_ok());
            assert!(s.append(&req(12)).unwrap().is_ok());
        }
        let s = FollowerStore::new(dir.path().into()).unwrap();
        let frag = s.seal(&SealReq { cell: "actor/C/x".into(), epoch: 3, seal: true }).unwrap();
        assert_eq!(frag, Some(Fragment { base: 10, end: 12 }));
        assert!(matches!(s.append(&req(13)).unwrap(), Err(Refusal::Sealed { .. })));
        let got = s.fetch(&FetchReq { cell: "actor/C/x".into(), epoch: 3, txid: 12 }).unwrap();
        assert_eq!(got, Some(vec![12u8; 8]));
    }

    #[test]
    fn forget_advances_the_fragment_and_deletes_each_frame_once() {
        let dir = tempfile::tempdir().unwrap();
        let s = FollowerStore::new(dir.path().into()).unwrap();
        let req = |epoch, txid| FrameReq {
            cell: "c".into(),
            owner: "a".into(),
            owner_session: "s".into(),
            epoch,
            base: 0,
            txid,
            data: vec![1],
        };
        for t in 1..=4 {
            assert!(s.append(&req(2, t)).unwrap().is_ok());
        }
        s.forget(&ForgetReq { cell: "c".into(), epoch: 2, through: 3 }).unwrap();
        let fetch = |e, t| s.fetch(&FetchReq { cell: "c".into(), epoch: e, txid: t }).unwrap();
        assert!(fetch(2, 3).is_none() && fetch(2, 4).is_some());
        assert_eq!(s.load("c").unwrap().fragments[&2], Fragment { base: 3, end: 4 });
        // A newer epoch's owner proving frames drops the older epoch.
        assert!(s.append(&req(3, 1)).unwrap().is_ok());
        s.forget(&ForgetReq { cell: "c".into(), epoch: 3, through: 1 }).unwrap();
        assert!(fetch(2, 4).is_none());
        assert!(!s.load("c").unwrap().fragments.contains_key(&2));
    }
}

//! The follower side of fleet durability: this node holds other owners'
//! unproven frames on disk.
//!
//! Per cell, a directory under `<data>/follower/` holds the frames
//! (`e<epoch>-<txid>.ltx`, each fsynced) and `state.json`, the cell's
//! [`FollowerCell`]: seal mark and fragments. Every answer is given only
//! after the frame or the seal is durable, which is what makes a fleet
//! acknowledgement as strong as the bucket's (specs/FleetDurability.tla).

use anyhow::{Context, Result};
use cytra_logic::fleet::{Accepted, FollowerCell, Fragment, Refusal};
use cytra_logic::{Epoch, Txid};
use serde::{Deserialize, Serialize};
use sha2::Digest;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

pub struct FollowerStore {
    root: PathBuf,
    // One lock per cell: a cell's frames and state change one request at a
    // time, while different cells, which share nothing on disk, append in
    // parallel. (A single lock made every cell on a node wait behind each
    // other's fsyncs.)
    locks: Mutex<HashMap<String, Arc<Mutex<()>>>>,
    flusher: Flusher,
    /// Cells whose directory entry this process has made durable.
    ready: Mutex<std::collections::HashSet<String>>,
    /// Fault injection for tests: while set, every write fails as on a full
    /// disk.
    fail_writes: std::sync::atomic::AtomicBool,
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

/// Hand a file's data to the device. On Linux that is durable. On macOS
/// the data may still sit in the drive's cache until [`Flusher::flush`],
/// which is what lets many writes share one cache flush.
fn fsync(f: &std::fs::File) -> std::io::Result<()> {
    #[cfg(target_os = "macos")]
    {
        use std::os::fd::AsRawFd;
        retry_eintr(|| unsafe { libc::fsync(f.as_raw_fd()) })
    }
    #[cfg(not(target_os = "macos"))]
    f.sync_all()
}

/// Run a libc call until it is not interrupted; -1 becomes the OS error.
#[cfg(target_os = "macos")]
fn retry_eintr(mut call: impl FnMut() -> libc::c_int) -> std::io::Result<()> {
    loop {
        if call() != -1 {
            return Ok(());
        }
        let e = std::io::Error::last_os_error();
        if e.kind() != std::io::ErrorKind::Interrupted {
            return Err(e);
        }
    }
}

/// Hand a file's data to the device and order it before anything written
/// after it, so a rename that publishes the file can never reach stable
/// storage ahead of its contents. On macOS that is `F_BARRIERFSYNC` (an
/// fsync plus a barrier, much cheaper than a full flush), or `F_FULLFSYNC`
/// where barriers are unsupported. Elsewhere `fsync` is already stable.
fn barrier(f: &std::fs::File) -> std::io::Result<()> {
    #[cfg(target_os = "macos")]
    {
        use std::os::fd::AsRawFd;
        let fd = f.as_raw_fd();
        if retry_eintr(|| unsafe { libc::fcntl(fd, libc::F_BARRIERFSYNC) }).is_ok() {
            return Ok(());
        }
        retry_eintr(|| unsafe { libc::fcntl(fd, libc::F_FULLFSYNC) })
    }
    #[cfg(not(target_os = "macos"))]
    fsync(f)
}

fn fsync_dir(dir: &Path) -> std::io::Result<()> {
    fsync(&std::fs::File::open(dir)?)
}

/// Group commit for the device cache. Every caller's writes were handed to
/// the device (`fsync`) before it asks; the flush that answers it started
/// after it asked, so it covers those writes. One flush answers every
/// caller waiting when it starts.
struct Flusher {
    state: Mutex<FlushState>,
    done: std::sync::Condvar,
    /// The data directory, held open so a flush needs no new descriptor.
    root: std::fs::File,
}

#[derive(Default)]
struct FlushState {
    asked: u64,
    flushed: u64,
    running: bool,
}

impl Flusher {
    fn new(root: &Path) -> std::io::Result<Self> {
        Ok(Flusher {
            state: Mutex::new(FlushState::default()),
            done: std::sync::Condvar::new(),
            root: std::fs::File::open(root)?,
        })
    }

    fn flush(&self) -> std::io::Result<()> {
        let mut g = self.state.lock().unwrap();
        g.asked += 1;
        let ticket = g.asked;
        loop {
            if g.flushed >= ticket {
                return Ok(());
            }
            if !g.running {
                g.running = true;
                let covers = g.asked;
                drop(g);
                let r = device_flush(&self.root);
                g = self.state.lock().unwrap();
                g.running = false;
                if r.is_ok() {
                    g.flushed = g.flushed.max(covers);
                }
                self.done.notify_all();
                r?;
                continue;
            }
            g = self.done.wait(g).unwrap();
        }
    }
}

/// Empty the drive's cache to stable storage (macOS `F_FULLFSYNC`). Elsewhere
/// `fsync` already reached stable storage.
fn device_flush(root: &std::fs::File) -> std::io::Result<()> {
    #[cfg(target_os = "macos")]
    {
        use std::os::fd::AsRawFd;
        let fd = root.as_raw_fd();
        retry_eintr(|| unsafe { libc::fcntl(fd, libc::F_FULLFSYNC) })?;
    }
    let _ = root;
    Ok(())
}

/// Write a file and publish it (rename) so that everything written after
/// this call reaches stable storage after it: the contents are ordered
/// before the rename, and the rename before what follows (a barrier on the
/// directory). Ordered, not yet stable: a later [`Flusher::flush`] makes it
/// stable together with whatever was written after it.
fn write_ordered(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let tmp = path.with_extension("tmp");
    let mut f = std::fs::File::create(&tmp)?;
    f.write_all(bytes)?;
    barrier(&f)?;
    std::fs::rename(&tmp, path)?;
    barrier(&std::fs::File::open(path.parent().unwrap_or(Path::new(".")))?)
}

fn write_durable(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let tmp = path.with_extension("tmp");
    let mut f = std::fs::File::create(&tmp)?;
    f.write_all(bytes)?;
    // The contents are ordered before the rename that publishes them.
    barrier(&f)?;
    std::fs::rename(&tmp, path)?;
    fsync_dir(path.parent().unwrap_or(Path::new(".")))
}

impl FollowerStore {
    pub fn new(root: PathBuf) -> Result<Self> {
        std::fs::create_dir_all(&root)?;
        let flusher = Flusher::new(&root)?;
        Ok(FollowerStore {
            root,
            locks: Mutex::new(HashMap::new()),
            flusher,
            ready: Mutex::new(Default::default()),
            fail_writes: Default::default(),
        })
    }

    /// Fault injection for tests: while `on`, every write to the store fails
    /// as it would on a full disk (appends, seals and forgets refuse).
    pub fn inject_write_failures(&self, on: bool) {
        self.fail_writes.store(on, std::sync::atomic::Ordering::SeqCst);
    }

    fn check_writable(&self) -> Result<()> {
        if self.fail_writes.load(std::sync::atomic::Ordering::SeqCst) {
            anyhow::bail!("No space left on device (os error 28, injected)");
        }
        Ok(())
    }

    /// Make what `load` read stable before an answer that did not just
    /// `save` reports it. The state on disk can be ahead of stable storage:
    /// a crash or an error after an earlier rename and before its directory
    /// fsync or its flush. So fsync the cell's directory (the rename), then
    /// flush.
    fn settle(&self, cell: &str) -> Result<()> {
        let dir = self.dir(cell);
        if dir.exists() {
            fsync_dir(&dir)?;
        }
        self.flusher.flush()?;
        Ok(())
    }

    /// The lock that serializes changes to `cell`.
    fn lock(&self, cell: &str) -> Arc<Mutex<()>> {
        self.locks.lock().unwrap().entry(cell.to_string()).or_default().clone()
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
        self.check_writable()?;
        self.ensure_dir(cell)?;
        let dir = self.dir(cell);
        write_durable(&dir.join("state.json"), &serde_json::to_vec(st)?)?;
        self.flusher.flush()?;
        Ok(())
    }

    /// The cell's directory, its entry in the root durable before use (a
    /// power cut must not lose a directory whose files were fsynced).
    fn ensure_dir(&self, cell: &str) -> Result<()> {
        if self.ready.lock().unwrap().contains(cell) {
            return Ok(());
        }
        std::fs::create_dir_all(self.dir(cell))?;
        // Every time, not only on creation: a crash after an earlier run's
        // mkdir and before its root fsync leaves the entry unsynced.
        fsync_dir(&self.root)?;
        self.ready.lock().unwrap().insert(cell.to_string());
        Ok(())
    }

    fn frame_path(&self, cell: &str, epoch: Epoch, txid: Txid) -> PathBuf {
        self.dir(cell).join(format!("e{epoch}-{txid}.ltx"))
    }

    /// Hold frame `txid` of `epoch`: the frame is on disk before the state
    /// that claims it.
    pub fn append(&self, r: &FrameReq) -> Result<Result<Accepted, Refusal>> {
        let lock = self.lock(&r.cell);
        let _g = lock.lock().unwrap();
        let mut st = self.load(&r.cell)?;
        let mut probe = st.clone();
        let res = probe.accept(r.epoch, cytra_logic::fleet::owner_of(&r.owner_session), r.base, r.txid);
        if let Ok(a) = &res {
            if a.appended {
                self.ensure_dir(&r.cell)?;
                // The frame is ordered before the state that claims it, so
                // no crash leaves a state claiming a frame that is not on
                // stable storage, and the one flush in `save` makes both
                // stable before the answer. (A flush between the two cost a
                // second device-cache flush per frame; on macOS each one
                // flushes the whole drive, for every process using it.)
                self.check_writable()?;
                write_ordered(&self.frame_path(&r.cell, r.epoch, r.txid), &r.data).context("writing frame")?;
                st = probe;
                self.save(&r.cell, &st)?;
            }
        }
        if !matches!(&res, Ok(a) if a.appended) {
            self.settle(&r.cell)?;
        }
        Ok(res)
    }

    /// Seal through `epoch` (persisted) and report its fragment.
    pub fn seal(&self, r: &SealReq) -> Result<Option<Fragment>> {
        let lock = self.lock(&r.cell);
        let _g = lock.lock().unwrap();
        let mut st = self.load(&r.cell)?;
        if !r.seal {
            self.settle(&r.cell)?;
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
        let lock = self.lock(&r.cell);
        let _g = lock.lock().unwrap();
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
    fn concurrent_flushes_all_answer_and_share_device_flushes() {
        let dir = tempfile::tempdir().unwrap();
        let f = Arc::new(Flusher::new(dir.path()).unwrap());
        let threads: Vec<_> = (0..16)
            .map(|_| {
                let f = f.clone();
                std::thread::spawn(move || (0..20).for_each(|_| f.flush().unwrap()))
            })
            .collect();
        threads.into_iter().for_each(|t| t.join().unwrap());
        let g = f.state.lock().unwrap();
        assert_eq!(g.asked, 320);
        assert_eq!(g.flushed, 320, "every ticket is covered");
        assert!(!g.running);
    }

    /// An appended frame costs one device flush (its state's), not two: the
    /// frame is ordered before the state by barriers, and the state's flush
    /// makes both stable. The frame is there after a restart.
    #[test]
    fn an_append_costs_one_device_flush() {
        let dir = tempfile::tempdir().unwrap();
        let store = FollowerStore::new(dir.path().to_path_buf()).unwrap();
        let req = |txid| FrameReq {
            cell: "workflow/checkout/fl-o1".into(),
            owner: "a".into(),
            owner_session: "s".into(),
            epoch: 1,
            base: 0,
            txid,
            data: vec![txid as u8; 64],
        };
        for txid in 1..=5 {
            let before = store.flusher.state.lock().unwrap().asked;
            assert!(store.append(&req(txid)).unwrap().unwrap().appended);
            assert_eq!(store.flusher.state.lock().unwrap().asked - before, 1, "frame {txid}");
        }
        drop(store);
        let store = FollowerStore::new(dir.path().to_path_buf()).unwrap();
        let frag = store.seal(&SealReq { cell: "workflow/checkout/fl-o1".into(), epoch: 1, seal: true }).unwrap().unwrap();
        assert_eq!((frag.base, frag.end), (0, 5));
        for txid in 1..=5 {
            let got = store.fetch(&FetchReq { cell: "workflow/checkout/fl-o1".into(), epoch: 1, txid }).unwrap();
            assert_eq!(got, Some(vec![txid as u8; 64]));
        }
    }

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

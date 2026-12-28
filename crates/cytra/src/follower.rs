//! The follower side of fleet durability: this node holds other owners'
//! unproven frames on disk.
//!
//! Per cell, a directory under `<data>/follower/` holds the frames
//! (`e<epoch>-<txid>.ltx`, each fsynced) and `state.json`, the cell's
//! [`FollowerCell`]: seal mark and fragments. Every answer is given only
//! after the frame or the seal is durable, which is what makes a fleet
//! acknowledgement as strong as the bucket's (specs/FleetDurability.tla).
//!
//! `disk.id` beside them is the store's identity ([`FollowerStore::disk`]):
//! a store that lost its directory is another one, and refuses requests
//! meant for the disk that was named in own.json.

use anyhow::{Context, Result};
use cytra_logic::fleet::{same_disk, Accepted, FollowerCell, Fragment, Refusal};
use cytra_logic::{Epoch, Txid};
use serde::{Deserialize, Serialize};
use sha2::Digest;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

pub struct FollowerStore {
    root: PathBuf,
    disk: String,
    // One lock per cell: a cell's frames and state change one request at a
    // time, while different cells, which share nothing on disk, append in
    // parallel. (A single lock made every cell on a node wait behind each
    // other's fsyncs.)
    locks: Mutex<HashMap<String, Arc<Mutex<()>>>>,
    fs: Arc<dyn Fs>,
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
    /// The disk own.json names for this follower.
    #[serde(default)]
    pub disk: Option<String>,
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
    /// The disk own.json names for this follower.
    #[serde(default)]
    pub disk: Option<String>,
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

/// The follower's file operations, behind a trait so a test can record the
/// sequence of operations an answer depends on and replay every crash
/// prefix of it (see the tests). Reads go to the file system directly.
pub(crate) trait Fs: Send + Sync {
    /// Create (or truncate) a file and write `bytes`; nothing synced.
    fn write_new(&self, path: &Path, bytes: &[u8]) -> std::io::Result<()>;
    /// Hand a file's (or directory's) data to the device, ordered before
    /// anything written after it. On macOS `F_BARRIERFSYNC`, or
    /// `F_FULLFSYNC` where barriers are unsupported (logged, counted in
    /// [`barrier_fallbacks`]). Elsewhere `fsync`, which is already stable.
    fn barrier(&self, path: &Path) -> std::io::Result<()>;
    /// Hand a file's or directory's data to the device. On Linux that is
    /// stable; on macOS it may sit in the drive's cache, unordered, until
    /// [`Fs::flush`].
    fn fsync(&self, path: &Path) -> std::io::Result<()>;
    fn rename(&self, from: &Path, to: &Path) -> std::io::Result<()>;
    fn create_dir_all(&self, path: &Path) -> std::io::Result<()>;
    fn remove_file(&self, path: &Path) -> std::io::Result<()>;
    /// Empty the drive's cache to stable storage (macOS `F_FULLFSYNC`):
    /// everything handed to the device before it is stable after it.
    fn flush(&self) -> std::io::Result<()>;
}

/// The real file system.
struct RealFs {
    /// The data directory, held open so a flush needs no new descriptor.
    #[cfg_attr(not(target_os = "macos"), allow(dead_code))]
    root: std::fs::File,
}

static BARRIER_FALLBACKS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// How many barriers this process had to replace with a full device flush
/// (the file system does not support `F_BARRIERFSYNC`; the first one is
/// logged). Each costs a whole-drive cache flush, so a non-zero count
/// explains slow fleet acknowledgements.
pub fn barrier_fallbacks() -> u64 {
    BARRIER_FALLBACKS.load(std::sync::atomic::Ordering::Relaxed)
}

impl RealFs {
    fn new(root: &Path) -> std::io::Result<Self> {
        Ok(RealFs { root: std::fs::File::open(root)? })
    }
}

impl Fs for RealFs {
    fn write_new(&self, path: &Path, bytes: &[u8]) -> std::io::Result<()> {
        std::fs::File::create(path)?.write_all(bytes)
    }

    fn barrier(&self, path: &Path) -> std::io::Result<()> {
        let f = std::fs::File::open(path)?;
        #[cfg(target_os = "macos")]
        {
            use std::os::fd::AsRawFd;
            let fd = f.as_raw_fd();
            match retry_eintr(|| unsafe { libc::fcntl(fd, libc::F_BARRIERFSYNC) }) {
                Ok(()) => Ok(()),
                Err(e) => {
                    if BARRIER_FALLBACKS.fetch_add(1, std::sync::atomic::Ordering::Relaxed) == 0 {
                        tracing::warn!(
                            path = %path.display(),
                            "F_BARRIERFSYNC unsupported ({e}); follower writes fall back to F_FULLFSYNC, a full device flush per barrier"
                        );
                    }
                    retry_eintr(|| unsafe { libc::fcntl(fd, libc::F_FULLFSYNC) })
                }
            }
        }
        #[cfg(not(target_os = "macos"))]
        f.sync_all()
    }

    fn fsync(&self, path: &Path) -> std::io::Result<()> {
        fsync(&std::fs::File::open(path)?)
    }

    fn rename(&self, from: &Path, to: &Path) -> std::io::Result<()> {
        std::fs::rename(from, to)
    }

    fn create_dir_all(&self, path: &Path) -> std::io::Result<()> {
        std::fs::create_dir_all(path)
    }

    fn remove_file(&self, path: &Path) -> std::io::Result<()> {
        std::fs::remove_file(path)
    }

    fn flush(&self) -> std::io::Result<()> {
        #[cfg(target_os = "macos")]
        {
            use std::os::fd::AsRawFd;
            let fd = self.root.as_raw_fd();
            retry_eintr(|| unsafe { libc::fcntl(fd, libc::F_FULLFSYNC) })?;
        }
        Ok(())
    }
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

/// Group commit for the device cache. Every caller's writes were handed to
/// the device (`fsync`) before it asks; the flush that answers it started
/// after it asked, so it covers those writes. One flush answers every
/// caller waiting when it starts.
struct Flusher {
    state: Mutex<FlushState>,
    done: std::sync::Condvar,
    fs: Arc<dyn Fs>,
}

#[derive(Default)]
struct FlushState {
    asked: u64,
    flushed: u64,
    running: bool,
}

impl Flusher {
    fn new(fs: Arc<dyn Fs>) -> Self {
        Flusher { state: Mutex::new(FlushState::default()), done: std::sync::Condvar::new(), fs }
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
                let r = self.fs.flush();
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

fn parent(path: &Path) -> &Path {
    path.parent().unwrap_or(Path::new("."))
}

/// Write a file and publish it (rename) so that everything written after
/// this call reaches stable storage after it: the contents are ordered
/// before the rename, and the rename before what follows (a barrier on the
/// directory). Ordered, not yet stable: a later [`Flusher::flush`] makes it
/// stable together with whatever was written after it.
fn write_ordered(fs: &dyn Fs, path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let tmp = path.with_extension("tmp");
    fs.write_new(&tmp, bytes)?;
    fs.barrier(&tmp)?;
    fs.rename(&tmp, path)?;
    fs.barrier(parent(path))
}

fn write_durable(fs: &dyn Fs, path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let tmp = path.with_extension("tmp");
    fs.write_new(&tmp, bytes)?;
    // The contents are ordered before the rename that publishes them.
    fs.barrier(&tmp)?;
    fs.rename(&tmp, path)?;
    fs.fsync(parent(path))
}

/// Read the store's identity, or give a new store one. It is durable before
/// the node tells anyone, so an identity in own.json outlives a power cut
/// exactly when the store does.
fn disk_id(fs: &dyn Fs, root: &Path) -> Result<String> {
    let path = root.join("disk.id");
    match std::fs::read_to_string(&path) {
        Ok(id) if !id.is_empty() => Ok(id),
        Ok(_) => anyhow::bail!("{} is empty", path.display()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            let id = uuid::Uuid::new_v4().simple().to_string();
            write_durable(fs, &path, id.as_bytes()).with_context(|| format!("writing {}", path.display()))?;
            fs.fsync(parent(root))?;
            fs.flush()?;
            Ok(id)
        }
        Err(e) => Err(e).with_context(|| format!("reading {}", path.display())),
    }
}

impl FollowerStore {
    pub fn new(root: PathBuf) -> Result<Self> {
        std::fs::create_dir_all(&root)?;
        let fs = Arc::new(RealFs::new(&root)?);
        let disk = disk_id(&*fs, &root)?;
        Ok(Self::with_fs(root, disk, fs))
    }

    /// This store's identity: random, written when the store is created, and
    /// lost together with the frames.
    pub fn disk(&self) -> &str {
        &self.disk
    }

    /// Refuse a request meant for another disk under this node's name.
    fn check_disk(&self, named: Option<&str>) -> Result<()> {
        if !same_disk(named, &self.disk) {
            anyhow::bail!(
                "this node's follower disk is {}, not {}: the disk that held the frames was replaced",
                self.disk,
                named.unwrap_or_default()
            );
        }
        Ok(())
    }

    fn with_fs(root: PathBuf, disk: String, fs: Arc<dyn Fs>) -> Self {
        FollowerStore {
            root,
            disk,
            fs: fs.clone(),
            flusher: Flusher::new(fs),
            locks: Mutex::new(HashMap::new()),
            ready: Mutex::new(Default::default()),
            fail_writes: Default::default(),
        }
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
            self.fs.fsync(&dir)?;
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
        write_durable(&*self.fs, &dir.join("state.json"), &serde_json::to_vec(st)?)?;
        self.flusher.flush()?;
        Ok(())
    }

    /// The cell's directory, its entry in the root durable before use (a
    /// power cut must not lose a directory whose files were fsynced).
    fn ensure_dir(&self, cell: &str) -> Result<()> {
        if self.ready.lock().unwrap().contains(cell) {
            return Ok(());
        }
        self.fs.create_dir_all(&self.dir(cell))?;
        // Every time, not only on creation: a crash after an earlier run's
        // mkdir and before its root fsync leaves the entry unsynced.
        self.fs.fsync(&self.root)?;
        self.ready.lock().unwrap().insert(cell.to_string());
        Ok(())
    }

    fn frame_path(&self, cell: &str, epoch: Epoch, txid: Txid) -> PathBuf {
        self.dir(cell).join(format!("e{epoch}-{txid}.ltx"))
    }

    /// Hold frame `txid` of `epoch`: the frame is on disk before the state
    /// that claims it.
    pub fn append(&self, r: &FrameReq) -> Result<Result<Accepted, Refusal>> {
        self.check_disk(r.disk.as_deref())?;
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
                write_ordered(&*self.fs, &self.frame_path(&r.cell, r.epoch, r.txid), &r.data).context("writing frame")?;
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
        self.check_disk(r.disk.as_deref())?;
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
                let _ = self.fs.remove_file(&self.frame_path(&r.cell, r.epoch, t));
            }
        }
        for (e, frag) in older {
            for t in frag.base + 1..=frag.end {
                let _ = self.fs.remove_file(&self.frame_path(&r.cell, e, t));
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
        let f = Arc::new(Flusher::new(Arc::new(RealFs::new(dir.path()).unwrap())));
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

    /// One recorded file operation, or a mark the test adds.
    #[derive(Clone, Debug)]
    enum Op {
        Write(PathBuf, Vec<u8>),
        Barrier,
        Fsync,
        Rename(PathBuf, PathBuf),
        Mkdir(PathBuf),
        Remove(PathBuf),
        Flush,
        /// The store answered: frames of `epoch` through `txid` are held,
        /// and the seal mark is at least `sealed`.
        Answered { epoch: Epoch, txid: Txid, sealed: Epoch },
    }

    /// Runs every operation on the real file system and records it.
    struct RecFs {
        real: RealFs,
        ops: Mutex<Vec<Op>>,
    }

    impl RecFs {
        fn log(&self, op: Op) {
            self.ops.lock().unwrap().push(op);
        }
    }

    impl Fs for RecFs {
        fn write_new(&self, path: &Path, bytes: &[u8]) -> std::io::Result<()> {
            self.log(Op::Write(path.into(), bytes.to_vec()));
            self.real.write_new(path, bytes)
        }
        fn barrier(&self, path: &Path) -> std::io::Result<()> {
            self.log(Op::Barrier);
            self.real.barrier(path)
        }
        fn fsync(&self, path: &Path) -> std::io::Result<()> {
            self.log(Op::Fsync);
            self.real.fsync(path)
        }
        fn rename(&self, from: &Path, to: &Path) -> std::io::Result<()> {
            self.log(Op::Rename(from.into(), to.into()));
            self.real.rename(from, to)
        }
        fn create_dir_all(&self, path: &Path) -> std::io::Result<()> {
            self.log(Op::Mkdir(path.into()));
            self.real.create_dir_all(path)
        }
        fn remove_file(&self, path: &Path) -> std::io::Result<()> {
            self.log(Op::Remove(path.into()));
            self.real.remove_file(path)
        }
        fn flush(&self) -> std::io::Result<()> {
            self.log(Op::Flush);
            self.real.flush()
        }
    }

    /// What stable storage holds after a crash.
    #[derive(Clone, Default)]
    struct Disk {
        dirs: std::collections::BTreeSet<PathBuf>,
        files: std::collections::BTreeMap<PathBuf, Vec<u8>>,
    }

    impl Disk {
        fn apply(&mut self, op: &Op) {
            match op {
                Op::Write(p, b) => {
                    self.files.insert(p.clone(), b.clone());
                }
                // A rename that reached stable storage ahead of the data of
                // the file it publishes leaves the name with no contents.
                Op::Rename(a, b) => {
                    let data = self.files.remove(a).unwrap_or_default();
                    self.files.insert(b.clone(), data);
                }
                Op::Mkdir(p) => {
                    self.dirs.insert(p.clone());
                }
                Op::Remove(p) => {
                    self.files.remove(p);
                }
                Op::Barrier | Op::Fsync | Op::Flush | Op::Answered { .. } => {}
            }
        }

        /// A file survives only if its directory entry did.
        fn read(&self, p: &Path) -> Option<&Vec<u8>> {
            self.files.get(p).filter(|_| self.dirs.contains(super::parent(p)))
        }
    }

    /// Every state stable storage may hold after a crash at any point of
    /// `ops`, under barrier semantics (macOS without full flushes): a
    /// barrier or a flush orders everything before it ahead of everything
    /// after it, a flush also makes it stable, and an fsync guarantees
    /// nothing. So after a crash, every operation before the last ordering
    /// point is stable, and any subset of the ones after it.
    fn crash_states(root: &Path, ops: &[Op], mut check: impl FnMut(usize, &Disk)) -> usize {
        let mut base = Disk::default();
        base.dirs.insert(root.to_path_buf());
        let mut checked = 0;
        let mut since: Vec<&Op> = Vec::new();
        for (k, op) in ops.iter().enumerate() {
            if matches!(op, Op::Barrier | Op::Flush) {
                since.drain(..).for_each(|o| base.apply(o));
            } else if !matches!(op, Op::Fsync | Op::Answered { .. }) {
                since.push(op);
            }
            assert!(since.len() <= 12, "too many unordered operations to enumerate");
            for mask in 0u32..(1 << since.len()) {
                let mut d = base.clone();
                for (i, o) in since.iter().enumerate() {
                    if mask & (1 << i) != 0 {
                        d.apply(o);
                    }
                }
                check(k, &d);
                checked += 1;
            }
        }
        checked
    }

    /// Appends, a seal and a forget, with every file operation recorded and
    /// every crash state replayed: a state never claims a frame stable
    /// storage does not hold (with its bytes), never fails to parse, and
    /// never loses what an answer reported. An appended frame costs one
    /// device flush.
    #[test]
    fn no_crash_state_claims_an_absent_frame() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let fs = Arc::new(RecFs { real: RealFs::new(&root).unwrap(), ops: Mutex::new(Vec::new()) });
        let store = FollowerStore::with_fs(root.clone(), "d".into(), fs.clone());
        let cell = "workflow/checkout/fl-o1";
        let data = |epoch: Epoch, txid: Txid| vec![(epoch * 16 + txid) as u8; 64];
        let req = |epoch, base, txid| FrameReq {
            cell: cell.into(),
            owner: "a".into(),
            owner_session: format!("s{epoch}"),
            disk: None,
            epoch,
            base,
            txid,
            data: data(epoch, txid),
        };
        let flushes = || fs.ops.lock().unwrap().iter().filter(|o| matches!(o, Op::Flush)).count();
        for txid in 1..=4 {
            let before = flushes();
            assert!(store.append(&req(1, 0, txid)).unwrap().unwrap().appended);
            assert_eq!(flushes() - before, 1, "frame {txid} cost one device flush");
            fs.log(Op::Answered { epoch: 1, txid, sealed: 0 });
        }
        let frag = store.seal(&SealReq { cell: cell.into(), epoch: 1, seal: true, disk: None }).unwrap().unwrap();
        assert_eq!((frag.base, frag.end), (0, 4));
        fs.log(Op::Answered { epoch: 1, txid: 4, sealed: 1 });
        for txid in 3..=5 {
            assert!(store.append(&req(2, 2, txid)).unwrap().unwrap().appended);
            fs.log(Op::Answered { epoch: 2, txid, sealed: 1 });
        }
        // The forget drops answered frames the bucket now holds: answers are
        // checked against crashes before it.
        let forget_at = fs.ops.lock().unwrap().len();
        store.forget(&ForgetReq { cell: cell.into(), epoch: 2, through: 4 }).unwrap();

        let state = store.dir(cell).join("state.json");
        let ops = fs.ops.lock().unwrap().clone();
        let mut answered: Vec<(usize, Epoch, Txid, Epoch)> = Vec::new();
        for (k, o) in ops.iter().enumerate() {
            if let Op::Answered { epoch, txid, sealed } = o {
                answered.push((k, *epoch, *txid, *sealed));
            }
        }
        let n = crash_states(&root, &ops, |k, disk| {
            let st: FollowerCell = match disk.read(&state) {
                None => FollowerCell::default(),
                Some(b) => serde_json::from_slice(b)
                    .unwrap_or_else(|e| panic!("op {k}: state.json does not parse ({e}): {:?}", ops[k])),
            };
            for (e, f) in &st.fragments {
                for t in f.base + 1..=f.end {
                    assert_eq!(
                        disk.read(&store.frame_path(cell, *e, t)),
                        Some(&data(*e, t)),
                        "op {k} ({:?}): the state claims frame {e}-{t}, which stable storage does not hold",
                        ops[k]
                    );
                }
            }
            for (at, e, t, sealed) in &answered {
                if *at < k && k < forget_at {
                    assert!(st.sealed_to >= *sealed, "op {k}: an answered seal was lost");
                    let end = st.fragments.get(e).map(|f| f.end);
                    assert!(end >= Some(*t), "op {k}: answered frame {e}-{t} lost");
                }
            }
        });
        assert!(n > ops.len(), "{n} crash states");
    }

    #[test]
    fn a_store_keeps_its_identity_and_a_new_one_refuses_what_was_meant_for_it() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("follower");
        let first = FollowerStore::new(root.clone()).unwrap().disk().to_string();
        let frame = |disk: &str| FrameReq {
            cell: "c".into(),
            owner: "a".into(),
            owner_session: "s".into(),
            disk: Some(disk.into()),
            epoch: 1,
            base: 0,
            txid: 1,
            data: vec![1],
        };
        let seal = |disk: &str| SealReq { cell: "c".into(), epoch: 1, seal: true, disk: Some(disk.into()) };
        let s = FollowerStore::new(root.clone()).unwrap();
        assert_eq!(s.disk(), first, "a restart keeps it");
        assert!(s.append(&frame(&first)).unwrap().is_ok());

        std::fs::remove_dir_all(&root).unwrap();
        let s = FollowerStore::new(root).unwrap();
        assert_ne!(s.disk(), first);
        assert!(s.append(&frame(&first)).is_err() && s.seal(&seal(&first)).is_err());
        assert_eq!(s.load("c").unwrap(), FollowerCell::default(), "a refused request changes nothing");
        assert!(s.append(&frame(s.disk())).unwrap().is_ok());
        assert_eq!(s.seal(&seal(s.disk())).unwrap(), Some(Fragment { base: 0, end: 1 }));
    }

    #[test]
    fn frames_and_seals_survive_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let req = |txid| FrameReq {
            cell: "actor/C/x".into(),
            owner: "a".into(),
            owner_session: "s".into(),
            disk: None,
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
        let frag = s.seal(&SealReq { cell: "actor/C/x".into(), epoch: 3, seal: true, disk: None }).unwrap();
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
            disk: None,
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

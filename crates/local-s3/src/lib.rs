//! A small S3-compatible object server backed by a local directory.
//!
//! It implements the subset of the S3 REST API that cytra (and the
//! `object_store` crate) use, and it implements it *correctly* for the parts
//! that fencing depends on:
//!
//! - conditional create: `PUT` with `If-None-Match: *` fails with 412 when the
//!   object exists;
//! - conditional overwrite: `PUT` with `If-Match: <etag>` fails with 412 when
//!   the object changed, and with 404 when it is absent (as AWS does);
//! - read-after-write and list-after-write consistency (one process: a
//!   request on a key holds that key's lock, and the index is updated before
//!   a write answers);
//! - ranged reads (`Range: bytes=a-b`, `a-`, `-n`).
//!
//! Also: HEAD, DELETE, ListObjectsV2 (prefix, delimiter, pagination),
//! DeleteObjects, CopyObject, multipart uploads, and `x-amz-meta-*` metadata.
//! Requests are path-style (`/bucket/key`). Signatures are not verified: this
//! is a local development and test server, so bind it to loopback.
//!
//! [`LocalS3::in_memory`] keeps object bodies in memory instead of files
//! (multipart parts are still staged on disk until completed). Nothing
//! survives the process, and no request waits on the disk, which on a
//! machine whose disk is also flushing other processes' writes keeps
//! latency low enough for short node leases.
//!
//! On disk, a write is a temporary file, an `fsync`, a rename and an
//! `fsync` of the directory. On macOS `fsync` hands data to the drive but
//! does not flush the drive's cache (that is `F_FULLFSYNC`, which this
//! development server does not issue), so a power loss can still lose
//! recent writes there; a crash of the process cannot.

use axum::body::Body;
use axum::extract::{DefaultBodyLimit, State};
use axum::http::{HeaderMap, HeaderValue, Method, Request, StatusCode};
use axum::response::Response;
use axum::Router;
use bytes::Bytes;
use md5::{Digest, Md5};
use percent_encoding::{percent_decode_str, utf8_percent_encode, AsciiSet, NON_ALPHANUMERIC};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::Mutex;

/// Characters kept verbatim in on-disk file names. Everything else, `/`
/// included, is percent-encoded, so every key maps to one flat file name and
/// keys like `a` and `a/b` never collide as file versus directory.
const FILE_SAFE: &AsciiSet = &NON_ALPHANUMERIC.remove(b'-').remove(b'_').remove(b'.');

/// Object file names: like FILE_SAFE but with `.` encoded too, so no object
/// file name contains a dot, and temporary files (`<name>.tmp-<uuid>`) and
/// the older layout's `<name>.meta` files can never be taken for objects.
const OBJECT_SAFE: &AsciiSet = &NON_ALPHANUMERIC.remove(b'-').remove(b'_');

/// The first bytes of an object file: magic, then the metadata's length
/// (u32 LE), the metadata (JSON) and the body. One file per object, so one
/// rename commits an object, metadata and body together.
const MAGIC: &[u8; 4] = b"LS3\x01";

#[derive(Clone)]
pub struct LocalS3 {
    root: Arc<PathBuf>,
    // An in-memory index of each bucket's committed objects (loaded from
    // disk on first use), so listing and metadata never scan the disk. Held
    // only for in-memory work, never across file IO.
    index: Arc<Mutex<HashMap<String, BTreeMap<String, Meta>>>>,
    // Key locks (striped by key hash): every request on a key holds its
    // stripe across the precondition check, the file IO and the index
    // update, which makes conditional writes atomic and reads see whole
    // objects. Requests on different keys run concurrently.
    stripes: Arc<Vec<tokio::sync::Mutex<()>>>,
    // Object bodies by bucket and key, when the server keeps them in memory.
    mem: Option<Arc<Mutex<MemBuckets>>>,
}

const STRIPES: usize = 256;

/// In-memory object bodies: bucket -> key -> body.
type MemBuckets = HashMap<String, HashMap<String, Bytes>>;

#[derive(Serialize, Deserialize, Clone, Debug)]
struct Meta {
    etag: String,
    size: u64,
    last_modified: i64, // unix millis
    content_type: Option<String>,
    #[serde(default)]
    user: BTreeMap<String, String>,
    /// Stored in the older two-file layout (`<name>` + `<name>.meta`, with
    /// dots kept in the name); read as such until the next write.
    #[serde(skip)]
    legacy: bool,
}

impl LocalS3 {
    pub fn new(root: impl Into<PathBuf>) -> std::io::Result<Self> {
        let root = root.into();
        std::fs::create_dir_all(&root)?;
        // Temporary files of writes that crashed before their rename were
        // never committed. Swept here, before the server takes a request:
        // later, a sweep could remove the file of a write in flight.
        for bucket in std::fs::read_dir(&root)?.flatten() {
            for e in std::fs::read_dir(bucket.path().join("objects")).into_iter().flatten().flatten() {
                if e.file_name().to_string_lossy().contains(".tmp-") {
                    let _ = std::fs::remove_file(e.path());
                }
            }
        }
        Ok(LocalS3 {
            root: Arc::new(root),
            index: Arc::new(Mutex::new(HashMap::new())),
            stripes: Arc::new((0..STRIPES).map(|_| tokio::sync::Mutex::new(())).collect()),
            mem: None,
        })
    }

    /// Keep object bodies in memory (see the module documentation). `root`
    /// still holds multipart uploads in progress.
    ///
    /// Buckets already in `root` (from [`LocalS3::create_bucket`] or an
    /// earlier run) stay, empty: objects on disk are not served, and a
    /// warning says so.
    pub fn in_memory(mut self) -> Self {
        let mut buckets = MemBuckets::new();
        for e in std::fs::read_dir(&*self.root).into_iter().flatten().flatten() {
            let objects = e.path().join("objects");
            if !objects.is_dir() {
                continue;
            }
            let name = percent_decode_str(&e.file_name().to_string_lossy()).decode_utf8_lossy().to_string();
            if std::fs::read_dir(&objects).map(|mut d| d.next().is_some()).unwrap_or(false) {
                tracing::warn!(bucket = %name, dir = %objects.display(), "local-s3 keeps objects in memory: the objects already in this directory are not served");
            }
            buckets.insert(name, HashMap::new());
        }
        self.mem = Some(Arc::new(Mutex::new(buckets)));
        self
    }

    /// Whether `bucket` exists; on disk, the first time, this also loads the
    /// bucket's index (off the async workers).
    async fn ensure_bucket(&self, bucket: &str) -> bool {
        if let Some(m) = &self.mem {
            return m.lock().unwrap().contains_key(bucket);
        }
        if self.index.lock().unwrap().contains_key(bucket) {
            return true;
        }
        let (s3, b) = (self.clone(), bucket.to_string());
        match io(move || s3.objects_dir(&b).is_dir().then(|| all_keys_from_disk(&s3, &b))).await {
            Some(keys) => {
                self.index
                    .lock()
                    .unwrap()
                    .entry(bucket.to_string())
                    .or_insert_with(|| keys.into_iter().collect());
                true
            }
            None => false,
        }
    }

    /// Store an object's body and metadata. The caller holds the key's lock
    /// and updates the index afterwards.
    async fn store(&self, bucket: &str, key: &str, body: Bytes, meta: &Meta) -> std::io::Result<()> {
        if let Some(m) = &self.mem {
            m.lock().unwrap().entry(bucket.to_string()).or_default().insert(key.to_string(), body);
            return Ok(());
        }
        let (path, legacy, meta) = (self.object_path(bucket, key), self.legacy_path(bucket, key), meta.clone());
        io(move || {
            write_object(&path, &body, &meta)?;
            // A key the older layout held: its files go once the new one is
            // committed (a crash in between leaves both; the new one wins).
            if legacy != path {
                let _ = std::fs::remove_file(meta_path(&legacy));
                let _ = std::fs::remove_file(&legacy);
            } else {
                let _ = std::fs::remove_file(meta_path(&legacy));
            }
            Ok(())
        })
        .await
    }

    /// An object's body. The caller holds the key's lock.
    async fn load(&self, bucket: &str, key: &str) -> std::io::Result<Bytes> {
        if let Some(m) = &self.mem {
            return m
                .lock()
                .unwrap()
                .get(bucket)
                .and_then(|b| b.get(key))
                .cloned()
                .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::NotFound, key.to_string()));
        }
        if self.meta(bucket, key).is_some_and(|m| m.legacy) {
            let path = self.legacy_path(bucket, key);
            return io(move || std::fs::read(&path)).await.map(Bytes::from);
        }
        let path = self.object_path(bucket, key);
        let file = io(move || std::fs::read(&path)).await?;
        let (_, at) = parse_header(&file).ok_or_else(|| std::io::Error::other("corrupt object file"))?;
        Ok(Bytes::from(file).slice(at..))
    }

    /// Remove an object's body. The caller holds the key's lock.
    async fn erase(&self, bucket: &str, key: &str) {
        if let Some(m) = &self.mem {
            if let Some(b) = m.lock().unwrap().get_mut(bucket) {
                b.remove(key);
            }
            return;
        }
        let (p, legacy) = (self.object_path(bucket, key), self.legacy_path(bucket, key));
        io(move || {
            // The older layout's commit marker goes first, so a crash part
            // way can never bring an old version back; then the object, and
            // the removals reach the device with the directory.
            let _ = std::fs::remove_file(meta_path(&legacy));
            let _ = std::fs::remove_file(&legacy);
            let _ = std::fs::remove_file(&p);
            if let Some(dir) = p.parent() {
                if let Err(e) = std::fs::File::open(dir).and_then(|d| fsync(&d)) {
                    tracing::warn!(dir = %dir.display(), "fsync after a delete: {e}");
                }
            }
        })
        .await;
    }

    /// The lock of `bucket`/`key`, held across a whole request on that key.
    async fn key_lock(&self, bucket: &str, key: &str) -> tokio::sync::MutexGuard<'_, ()> {
        use std::hash::{Hash, Hasher};
        let mut h = std::collections::hash_map::DefaultHasher::new();
        (bucket, key).hash(&mut h);
        self.stripes[h.finish() as usize % STRIPES].lock().await
    }

    /// The committed metadata of `bucket`/`key`.
    fn meta(&self, bucket: &str, key: &str) -> Option<Meta> {
        let mut g = self.index.lock().unwrap();
        bucket_index(self, &mut g, bucket).get(key).cloned()
    }

    fn index_insert(&self, bucket: &str, key: &str, meta: Meta) {
        let mut g = self.index.lock().unwrap();
        bucket_index(self, &mut g, bucket).insert(key.to_string(), meta);
    }

    fn index_remove(&self, bucket: &str, key: &str) {
        let mut g = self.index.lock().unwrap();
        bucket_index(self, &mut g, bucket).remove(key);
    }

    /// Create a bucket directory up front (also possible with `PUT /bucket`).
    pub fn create_bucket(&self, bucket: &str) -> std::io::Result<()> {
        if let Some(m) = &self.mem {
            m.lock().unwrap().entry(bucket.to_string()).or_default();
        }
        std::fs::create_dir_all(self.objects_dir(bucket))?;
        std::fs::create_dir_all(self.uploads_dir(bucket))
    }

    pub fn router(&self) -> Router {
        Router::new()
            .fallback(handle)
            .layer(DefaultBodyLimit::disable())
            .with_state(self.clone())
    }

    /// Serve on `addr` until the future is dropped. Returns the bound address
    /// through `on_bound` (useful with port 0).
    pub async fn serve(self, addr: SocketAddr) -> anyhow::Result<()> {
        let listener = tokio::net::TcpListener::bind(addr).await?;
        axum::serve(listener, self.router()).await?;
        Ok(())
    }

    /// Bind to `addr` (port 0 picks one) and serve in a background task.
    pub async fn spawn(self, addr: SocketAddr) -> anyhow::Result<SocketAddr> {
        let listener = tokio::net::TcpListener::bind(addr).await?;
        let bound = listener.local_addr()?;
        let router = self.router();
        tokio::spawn(async move {
            if let Err(e) = axum::serve(listener, router).await {
                tracing::error!("local-s3 stopped: {e}");
            }
        });
        Ok(bound)
    }

    fn bucket_dir(&self, bucket: &str) -> PathBuf {
        self.root.join(utf8_percent_encode(bucket, FILE_SAFE).to_string())
    }
    fn objects_dir(&self, bucket: &str) -> PathBuf {
        self.bucket_dir(bucket).join("objects")
    }
    fn uploads_dir(&self, bucket: &str) -> PathBuf {
        self.bucket_dir(bucket).join("uploads")
    }
    fn object_path(&self, bucket: &str, key: &str) -> PathBuf {
        self.objects_dir(bucket).join(utf8_percent_encode(key, OBJECT_SAFE).to_string())
    }
    /// Where the older layout kept `key`'s body (its metadata: `<path>.meta`).
    fn legacy_path(&self, bucket: &str, key: &str) -> PathBuf {
        self.objects_dir(bucket).join(utf8_percent_encode(key, FILE_SAFE).to_string())
    }
}

type Index = HashMap<String, BTreeMap<String, Meta>>;

/// The bucket's index, loading it from disk on first use.
fn bucket_index<'a>(s3: &LocalS3, idx: &'a mut Index, bucket: &str) -> &'a mut BTreeMap<String, Meta> {
    idx.entry(bucket.to_string())
        .or_insert_with(|| if s3.mem.is_some() { BTreeMap::new() } else { all_keys_from_disk(s3, bucket).into_iter().collect() })
}

fn meta_path(data: &Path) -> PathBuf {
    let mut s = data.as_os_str().to_owned();
    s.push(".meta");
    PathBuf::from(s)
}

/// An older-layout object's metadata.
fn read_legacy_meta(data: &Path) -> Option<Meta> {
    let bytes = std::fs::read(meta_path(data)).ok()?;
    let mut m: Meta = serde_json::from_slice(&bytes).ok()?;
    m.legacy = true;
    Some(m)
}

/// The metadata in an object file's header, and where its body starts.
fn parse_header(file: &[u8]) -> Option<(Meta, usize)> {
    if file.len() < 8 || &file[..4] != MAGIC {
        return None;
    }
    let n = u32::from_le_bytes(file[4..8].try_into().ok()?) as usize;
    let meta = serde_json::from_slice(file.get(8..8 + n)?).ok()?;
    Some((meta, 8 + n))
}

/// An object file's metadata, reading only its header.
fn read_header(path: &Path) -> Option<Meta> {
    use std::io::Read;
    let mut f = std::fs::File::open(path).ok()?;
    let mut head = [0u8; 8];
    f.read_exact(&mut head).ok()?;
    if &head[..4] != MAGIC {
        return None;
    }
    let n = u32::from_le_bytes(head[4..8].try_into().ok()?) as usize;
    let mut meta = vec![0u8; n];
    f.read_exact(&mut meta).ok()?;
    serde_json::from_slice(&meta).ok()
}

/// Write an object (header and body) to a temporary file, flush it to the
/// device, and rename it over the object's path: the rename is the commit
/// point, so the object is either the old one or the new one, whole, even
/// across a crash or an error part way.
fn write_object(path: &Path, body: &[u8], meta: &Meta) -> std::io::Result<()> {
    use std::io::Write;
    let tmp = path.with_extension(format!("tmp-{}", uuid::Uuid::new_v4()));
    let meta = serde_json::to_vec(meta).unwrap();
    let result = (|| {
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(MAGIC)?;
        f.write_all(&(meta.len() as u32).to_le_bytes())?;
        f.write_all(&meta)?;
        f.write_all(body)?;
        fsync(&f)?;
        std::fs::rename(&tmp, path)?;
        // Committed. The rename reaches the device with the directory; a
        // failure there is logged, not returned: the object is the new one
        // now, and the caller must index it as such.
        if let Some(dir) = path.parent() {
            if let Err(e) = std::fs::File::open(dir).and_then(|d| fsync(&d)) {
                tracing::warn!(dir = %dir.display(), "fsync after a write: {e}");
            }
        }
        Ok(())
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    result
}

/// Hand a file's data to the device (`fsync`, not a full cache flush: this
/// is a development server, and a full flush per write is what makes disks
/// stall for everyone else).
fn fsync(f: &std::fs::File) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::fd::AsRawFd;
        if unsafe { libc::fsync(f.as_raw_fd()) } != 0 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(())
    }
    #[cfg(not(unix))]
    f.sync_data()
}

/// Run file IO on the blocking pool. Under disk pressure (another process
/// flushing the drive cache, say) a write or rename can block for a long
/// time; on the async workers it would hold up every request, including
/// reads of other keys that need no IO at all.
async fn io<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> T {
    tokio::task::spawn_blocking(f).await.expect("local-s3 file IO panicked")
}

fn etag_of(body: &[u8]) -> String {
    format!("\"{}\"", hex::encode(Md5::digest(body)))
}

fn now_millis() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

fn iso8601(ms: i64) -> String {
    chrono::DateTime::from_timestamp_millis(ms)
        .unwrap_or_default()
        .format("%Y-%m-%dT%H:%M:%S%.3fZ")
        .to_string()
}

fn http_date(ms: i64) -> String {
    let t = std::time::UNIX_EPOCH + std::time::Duration::from_millis(ms.max(0) as u64);
    httpdate::fmt_http_date(t)
}

fn xml_escape(s: &str) -> String {
    quick_xml::escape::escape(s).to_string()
}

fn error(status: StatusCode, code: &str, message: &str) -> Response {
    let body = format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>{code}</Code><Message>{}</Message></Error>",
        xml_escape(message)
    );
    Response::builder()
        .status(status)
        .header("content-type", "application/xml")
        .body(Body::from(body))
        .unwrap()
}

fn xml(status: StatusCode, body: String) -> Response {
    Response::builder()
        .status(status)
        .header("content-type", "application/xml")
        .body(Body::from(body))
        .unwrap()
}

fn empty(status: StatusCode) -> Response {
    Response::builder().status(status).body(Body::empty()).unwrap()
}

fn query_map(uri: &axum::http::Uri) -> BTreeMap<String, String> {
    let mut m = BTreeMap::new();
    if let Some(q) = uri.query() {
        for pair in q.split('&').filter(|p| !p.is_empty()) {
            let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
            let dec = |s: &str| percent_decode_str(&s.replace('+', " ")).decode_utf8_lossy().to_string();
            m.insert(dec(k), dec(v));
        }
    }
    m
}

fn header<'a>(h: &'a HeaderMap, name: &str) -> Option<&'a str> {
    h.get(name).and_then(|v| v.to_str().ok())
}

fn etag_matches(cond: &str, etag: &str) -> bool {
    cond.split(',').any(|c| {
        let c = c.trim();
        c == "*" || c.trim_matches('"') == etag.trim_matches('"')
    })
}

async fn handle(State(s3): State<LocalS3>, req: Request<Body>) -> Response {
    let (parts, body) = req.into_parts();
    let body = match axum::body::to_bytes(body, usize::MAX).await {
        Ok(b) => b,
        Err(e) => return error(StatusCode::BAD_REQUEST, "IncompleteBody", &e.to_string()),
    };
    // From here a request runs to the end in its own task, even if the
    // client goes away and the server drops this future: a write must not
    // stop between its precondition check, its file IO and its index update
    // (or with its key lock released while its IO still runs).
    tokio::spawn(serve(s3, parts, body))
        .await
        .unwrap_or_else(|e| error(StatusCode::INTERNAL_SERVER_ERROR, "InternalError", &e.to_string()))
}

async fn serve(s3: LocalS3, parts: axum::http::request::Parts, body: Bytes) -> Response {
    let raw_path = parts.uri.path().to_string();
    let path = percent_decode_str(raw_path.trim_start_matches('/'))
        .decode_utf8_lossy()
        .to_string();
    let (bucket, key) = match path.split_once('/') {
        Some((b, k)) => (b.to_string(), k.to_string()),
        None => (path.clone(), String::new()),
    };
    let q = query_map(&parts.uri);
    tracing::debug!(method = %parts.method, bucket, key, "local-s3 request");
    if bucket.is_empty() {
        return list_buckets(&s3).await;
    }
    let bucket_exists = s3.ensure_bucket(&bucket).await;
    let m = &parts.method;
    if key.is_empty() {
        return match *m {
            Method::PUT => match io({
                let (s3, bucket) = (s3.clone(), bucket.clone());
                move || s3.create_bucket(&bucket)
            })
            .await
            {
                Ok(()) => empty(StatusCode::OK),
                Err(e) => error(StatusCode::INTERNAL_SERVER_ERROR, "InternalError", &e.to_string()),
            },
            Method::HEAD if bucket_exists => empty(StatusCode::OK),
            _ if !bucket_exists => error(StatusCode::NOT_FOUND, "NoSuchBucket", &bucket),
            Method::GET => list_objects(&s3, &bucket, &q).await,
            Method::POST if q.contains_key("delete") => delete_objects(&s3, &bucket, &body).await,
            Method::DELETE => empty(StatusCode::NO_CONTENT),
            _ => error(StatusCode::METHOD_NOT_ALLOWED, "MethodNotAllowed", "bucket op"),
        };
    }
    if !bucket_exists {
        return error(StatusCode::NOT_FOUND, "NoSuchBucket", &bucket);
    }
    // Upload ids are ours (32 hex digits) and name a directory: refuse any
    // other, such as `../x`.
    if let Some(id) = q.get("uploadId") {
        if id.len() != 32 || !id.bytes().all(|b| b.is_ascii_hexdigit()) {
            return error(StatusCode::NOT_FOUND, "NoSuchUpload", id);
        }
    }
    match *m {
        Method::PUT if q.contains_key("uploadId") => upload_part(&s3, &bucket, &q, body).await,
        Method::PUT => {
            if let Some(src) = header(&parts.headers, "x-amz-copy-source") {
                copy_object(&s3, &bucket, &key, src, &parts.headers).await
            } else {
                put_object(&s3, &bucket, &key, &parts.headers, body).await
            }
        }
        Method::GET | Method::HEAD => get_object(&s3, &bucket, &key, &parts.headers, *m == Method::HEAD).await,
        Method::DELETE if q.contains_key("uploadId") => {
            let dir = s3.uploads_dir(&bucket).join(&q["uploadId"]);
            io(move || std::fs::remove_dir_all(dir)).await.ok();
            empty(StatusCode::NO_CONTENT)
        }
        Method::DELETE => {
            let _k = s3.key_lock(&bucket, &key).await;
            s3.index_remove(&bucket, &key);
            s3.erase(&bucket, &key).await;
            empty(StatusCode::NO_CONTENT)
        }
        Method::POST if q.contains_key("uploads") => create_multipart(&s3, &bucket, &key, &parts.headers).await,
        Method::POST if q.contains_key("uploadId") => {
            complete_multipart(&s3, &bucket, &key, &q["uploadId"], &parts.headers, &body).await
        }
        _ => error(StatusCode::METHOD_NOT_ALLOWED, "MethodNotAllowed", m.as_str()),
    }
}

fn user_meta(h: &HeaderMap) -> BTreeMap<String, String> {
    h.iter()
        .filter_map(|(k, v)| {
            let k = k.as_str();
            k.strip_prefix("x-amz-meta-")
                .map(|name| (name.to_string(), v.to_str().unwrap_or("").to_string()))
        })
        .collect()
}

/// Evaluate `If-None-Match` / `If-Match` for a write. Caller holds the key's lock.
fn write_precondition(h: &HeaderMap, existing: Option<&Meta>) -> Option<Response> {
    if let Some(inm) = header(h, "if-none-match") {
        if let Some(meta) = existing {
            if etag_matches(inm, &meta.etag) {
                return Some(error(
                    StatusCode::PRECONDITION_FAILED,
                    "PreconditionFailed",
                    "At least one of the pre-conditions you specified did not hold",
                ));
            }
        }
    }
    if let Some(im) = header(h, "if-match") {
        match existing {
            None => {
                return Some(error(StatusCode::NOT_FOUND, "NoSuchKey", "The specified key does not exist."))
            }
            Some(meta) if !etag_matches(im, &meta.etag) => {
                return Some(error(
                    StatusCode::PRECONDITION_FAILED,
                    "PreconditionFailed",
                    "At least one of the pre-conditions you specified did not hold",
                ))
            }
            _ => {}
        }
    }
    None
}

async fn put_object(s3: &LocalS3, bucket: &str, key: &str, h: &HeaderMap, body: Bytes) -> Response {
    let _k = s3.key_lock(bucket, key).await;
    if let Some(resp) = write_precondition(h, s3.meta(bucket, key).as_ref()) {
        return resp;
    }
    let meta = Meta {
        etag: etag_of(&body),
        size: body.len() as u64,
        last_modified: now_millis(),
        content_type: header(h, "content-type").map(String::from),
        user: user_meta(h),
        legacy: false,
    };
    if let Err(e) = s3.store(bucket, key, body, &meta).await {
        return error(StatusCode::INTERNAL_SERVER_ERROR, "InternalError", &e.to_string());
    }
    s3.index_insert(bucket, key, meta.clone());
    let mut r = empty(StatusCode::OK);
    r.headers_mut().insert("etag", HeaderValue::from_str(&meta.etag).unwrap());
    r
}

async fn copy_object(s3: &LocalS3, bucket: &str, key: &str, src: &str, h: &HeaderMap) -> Response {
    let src = percent_decode_str(src.trim_start_matches('/')).decode_utf8_lossy().to_string();
    let Some((src_bucket, src_key)) = src.split_once('/') else {
        return error(StatusCode::BAD_REQUEST, "InvalidArgument", "copy source");
    };
    // The source as one committed version (under its lock), then the
    // destination under its own: never two key locks at once.
    if !s3.ensure_bucket(src_bucket).await {
        return error(StatusCode::NOT_FOUND, "NoSuchBucket", src_bucket);
    }
    let (src_meta, data) = {
        let _k = s3.key_lock(src_bucket, src_key).await;
        let Some(src_meta) = s3.meta(src_bucket, src_key) else {
            return error(StatusCode::NOT_FOUND, "NoSuchKey", src_key);
        };
        match s3.load(src_bucket, src_key).await {
            Ok(d) => (src_meta, d),
            Err(e) => return error(StatusCode::INTERNAL_SERVER_ERROR, "InternalError", &e.to_string()),
        }
    };
    let _k = s3.key_lock(bucket, key).await;
    if let Some(resp) = write_precondition(h, s3.meta(bucket, key).as_ref()) {
        return resp;
    }
    let meta = Meta {
        last_modified: now_millis(),
        legacy: false,
        ..src_meta
    };
    if let Err(e) = s3.store(bucket, key, data, &meta).await {
        return error(StatusCode::INTERNAL_SERVER_ERROR, "InternalError", &e.to_string());
    }
    s3.index_insert(bucket, key, meta.clone());
    xml(
        StatusCode::OK,
        format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<CopyObjectResult><LastModified>{}</LastModified><ETag>{}</ETag></CopyObjectResult>",
            iso8601(meta.last_modified),
            xml_escape(&meta.etag)
        ),
    )
}

fn parse_range(spec: &str, size: u64) -> Option<(u64, u64)> {
    let spec = spec.strip_prefix("bytes=")?;
    let (a, b) = spec.split_once('-')?;
    let (start, end) = if a.is_empty() {
        let n: u64 = b.parse().ok()?;
        (size.saturating_sub(n), size.checked_sub(1)?)
    } else {
        let start: u64 = a.parse().ok()?;
        let end = if b.is_empty() { size.checked_sub(1)? } else { b.parse::<u64>().ok()?.min(size.checked_sub(1)?) };
        (start, end)
    };
    (start <= end && start < size).then_some((start, end))
}

async fn get_object(s3: &LocalS3, bucket: &str, key: &str, h: &HeaderMap, head: bool) -> Response {
    let _k = s3.key_lock(bucket, key).await;
    let Some(meta) = s3.meta(bucket, key) else {
        return if head { empty(StatusCode::NOT_FOUND) } else { error(StatusCode::NOT_FOUND, "NoSuchKey", key) };
    };
    if let Some(im) = header(h, "if-match") {
        if !etag_matches(im, &meta.etag) {
            return error(StatusCode::PRECONDITION_FAILED, "PreconditionFailed", "If-Match");
        }
    }
    if let Some(inm) = header(h, "if-none-match") {
        if etag_matches(inm, &meta.etag) {
            return empty(StatusCode::NOT_MODIFIED);
        }
    }
    let data = if head {
        Bytes::new()
    } else {
        match s3.load(bucket, key).await {
            Ok(d) => d,
            Err(e) => return error(StatusCode::INTERNAL_SERVER_ERROR, "InternalError", &e.to_string()),
        }
    };
    let mut builder = Response::builder()
        .header("etag", &meta.etag)
        .header("last-modified", http_date(meta.last_modified))
        .header("accept-ranges", "bytes")
        .header(
            "content-type",
            meta.content_type.clone().unwrap_or_else(|| "application/octet-stream".into()),
        );
    for (k, v) in &meta.user {
        builder = builder.header(format!("x-amz-meta-{k}"), v);
    }
    if let Some(range) = header(h, "range") {
        let Some((start, end)) = parse_range(range, meta.size) else {
            return error(StatusCode::RANGE_NOT_SATISFIABLE, "InvalidRange", range);
        };
        let len = end - start + 1;
        let body = if head { Bytes::new() } else { data.slice(start as usize..=end as usize) };
        return builder
            .status(StatusCode::PARTIAL_CONTENT)
            .header("content-range", format!("bytes {start}-{end}/{}", meta.size))
            .header("content-length", len)
            .body(Body::from(body))
            .unwrap();
    }
    builder
        .status(StatusCode::OK)
        .header("content-length", meta.size)
        .body(Body::from(data))
        .unwrap()
}

/// All committed keys in a bucket, read from disk.
fn all_keys_from_disk(s3: &LocalS3, bucket: &str) -> Vec<(String, Meta)> {
    let mut out = Vec::new();
    let Ok(rd) = std::fs::read_dir(s3.objects_dir(bucket)) else { return out };
    let mut current = HashMap::new();
    let mut legacy = Vec::new();
    for entry in rd.flatten() {
        let name = entry.file_name().to_string_lossy().to_string();
        if let Some(stem) = name.strip_suffix(".meta") {
            // The older layout: `<stem>` holds the body (dots kept).
            let key = percent_decode_str(stem).decode_utf8_lossy().to_string();
            if let Some(meta) = read_legacy_meta(&entry.path().with_file_name(stem)) {
                legacy.push((key, meta));
            }
        } else if !name.contains('.') {
            if let Some(meta) = read_header(&entry.path()) {
                current.insert(percent_decode_str(&name).decode_utf8_lossy().to_string(), meta);
            }
        }
    }
    // An object in both layouts (a crash after the new write committed,
    // before the old files went): the new one.
    for (key, meta) in legacy {
        current.entry(key).or_insert(meta);
    }
    out.extend(current);
    out
}

async fn list_objects(s3: &LocalS3, bucket: &str, q: &BTreeMap<String, String>) -> Response {
    let mut g = s3.index.lock().unwrap();
    let idx = bucket_index(s3, &mut g, bucket);
    let prefix = q.get("prefix").cloned().unwrap_or_default();
    let delimiter = q.get("delimiter").cloned().filter(|d| !d.is_empty());
    let max_keys: usize = q.get("max-keys").and_then(|v| v.parse().ok()).unwrap_or(1000).min(1000);
    // The continuation token is simply the last key/prefix returned.
    let after = q
        .get("continuation-token")
        .or_else(|| q.get("start-after"))
        .cloned()
        .unwrap_or_default();

    let mut contents = Vec::new();
    let mut prefixes: Vec<String> = Vec::new();
    let mut truncated = false;
    let mut last = String::new();
    let start = if after.as_str() > prefix.as_str() { after.clone() } else { prefix.clone() };
    for (key, meta) in idx.range(start..) {
        if !key.starts_with(&prefix) {
            break;
        }
        if !after.is_empty() && key.as_str() <= after.as_str() {
            continue;
        }
        let (key, meta) = (key.clone(), meta.clone());
        let entry = match &delimiter {
            Some(d) => match key[prefix.len()..].find(d.as_str()) {
                Some(i) => {
                    let cp = key[..prefix.len() + i + d.len()].to_string();
                    if prefixes.last() == Some(&cp) || (!after.is_empty() && cp.as_str() <= after.as_str()) {
                        continue;
                    }
                    Err(cp)
                }
                None => Ok((key, meta)),
            },
            None => Ok((key, meta)),
        };
        if contents.len() + prefixes.len() >= max_keys {
            truncated = true;
            break;
        }
        match entry {
            Ok((k, m)) => {
                last = k.clone();
                contents.push((k, m));
            }
            Err(cp) => {
                // Resume after every key under this common prefix.
                last = format!("{cp}\u{10FFFF}");
                prefixes.push(cp);
            }
        }
    }
    let mut out = String::from("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">");
    out += &format!("<Name>{}</Name><Prefix>{}</Prefix>", xml_escape(bucket), xml_escape(&prefix));
    out += &format!("<KeyCount>{}</KeyCount><MaxKeys>{max_keys}</MaxKeys>", contents.len() + prefixes.len());
    if let Some(d) = &delimiter {
        out += &format!("<Delimiter>{}</Delimiter>", xml_escape(d));
    }
    out += &format!("<IsTruncated>{truncated}</IsTruncated>");
    if truncated {
        out += &format!("<NextContinuationToken>{}</NextContinuationToken>", xml_escape(&last));
    }
    for (k, m) in &contents {
        out += &format!(
            "<Contents><Key>{}</Key><LastModified>{}</LastModified><ETag>{}</ETag><Size>{}</Size><StorageClass>STANDARD</StorageClass></Contents>",
            xml_escape(k),
            iso8601(m.last_modified),
            xml_escape(&m.etag),
            m.size
        );
    }
    for p in &prefixes {
        out += &format!("<CommonPrefixes><Prefix>{}</Prefix></CommonPrefixes>", xml_escape(p));
    }
    out += "</ListBucketResult>";
    xml(StatusCode::OK, out)
}

async fn list_buckets(s3: &LocalS3) -> Response {
    let mut out = String::from("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<ListAllMyBucketsResult><Buckets>");
    let mut names: Vec<String> = match &s3.mem {
        Some(m) => m.lock().unwrap().keys().cloned().collect(),
        None => {
            let root = s3.root.clone();
            io(move || {
                std::fs::read_dir(&*root)
                    .into_iter()
                    .flatten()
                    .flatten()
                    .filter(|e| e.path().is_dir())
                    .map(|e| percent_decode_str(&e.file_name().to_string_lossy()).decode_utf8_lossy().to_string())
                    .collect()
            })
            .await
        }
    };
    names.sort();
    for name in names {
        out += &format!("<Bucket><Name>{}</Name><CreationDate>{}</CreationDate></Bucket>", xml_escape(&name), iso8601(0));
    }
    out += "</Buckets></ListAllMyBucketsResult>";
    xml(StatusCode::OK, out)
}

/// Pull the text of every `<tag>` element out of a small XML body.
fn xml_texts(body: &[u8], tag: &str) -> Vec<String> {
    let mut reader = quick_xml::Reader::from_reader(body);
    let mut out = Vec::new();
    let mut inside = false;
    let mut buf = Vec::new();
    loop {
        match reader.read_event_into(&mut buf) {
            Ok(quick_xml::events::Event::Start(e)) => inside = e.local_name().as_ref() == tag.as_bytes(),
            Ok(quick_xml::events::Event::Text(t)) if inside => {
                out.push(t.unescape().map(|c| c.to_string()).unwrap_or_default());
                inside = false;
            }
            Ok(quick_xml::events::Event::End(_)) => inside = false,
            Ok(quick_xml::events::Event::Eof) | Err(_) => break,
            _ => {}
        }
        buf.clear();
    }
    out
}

async fn delete_objects(s3: &LocalS3, bucket: &str, body: &[u8]) -> Response {
    let mut out = String::from("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<DeleteResult>");
    for key in xml_texts(body, "Key") {
        let _k = s3.key_lock(bucket, &key).await;
        s3.index_remove(bucket, &key);
        s3.erase(bucket, &key).await;
        out += &format!("<Deleted><Key>{}</Key></Deleted>", xml_escape(&key));
    }
    out += "</DeleteResult>";
    xml(StatusCode::OK, out)
}

#[derive(Serialize, Deserialize)]
struct UploadInfo {
    key: String,
    content_type: Option<String>,
    user: BTreeMap<String, String>,
}

async fn create_multipart(s3: &LocalS3, bucket: &str, key: &str, h: &HeaderMap) -> Response {
    let id = uuid::Uuid::new_v4().simple().to_string();
    let dir = s3.uploads_dir(bucket).join(&id);
    let info = UploadInfo {
        key: key.to_string(),
        content_type: header(h, "content-type").map(String::from),
        user: user_meta(h),
    };
    let info = serde_json::to_vec(&info).unwrap();
    if let Err(e) = io(move || std::fs::create_dir_all(&dir).and_then(|_| std::fs::write(dir.join("info.json"), info))).await {
        return error(StatusCode::INTERNAL_SERVER_ERROR, "InternalError", &e.to_string());
    }
    xml(
        StatusCode::OK,
        format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<InitiateMultipartUploadResult><Bucket>{}</Bucket><Key>{}</Key><UploadId>{id}</UploadId></InitiateMultipartUploadResult>",
            xml_escape(bucket),
            xml_escape(key)
        ),
    )
}

async fn upload_part(s3: &LocalS3, bucket: &str, q: &BTreeMap<String, String>, body: Bytes) -> Response {
    let dir = s3.uploads_dir(bucket).join(&q["uploadId"]);
    let Some(n) = q.get("partNumber").and_then(|v| v.parse::<u32>().ok()) else {
        return error(StatusCode::BAD_REQUEST, "InvalidArgument", "partNumber");
    };
    let etag = etag_of(&body);
    let written = io(move || {
        if !dir.is_dir() {
            return Ok(false);
        }
        std::fs::write(dir.join(format!("part-{n:05}")), &body).map(|_| true)
    })
    .await;
    match written {
        Ok(true) => {}
        Ok(false) => return error(StatusCode::NOT_FOUND, "NoSuchUpload", &q["uploadId"]),
        Err(e) => return error(StatusCode::INTERNAL_SERVER_ERROR, "InternalError", &e.to_string()),
    }
    let mut r = empty(StatusCode::OK);
    r.headers_mut().insert("etag", HeaderValue::from_str(&etag).unwrap());
    r
}

async fn complete_multipart(
    s3: &LocalS3,
    bucket: &str,
    key: &str,
    upload_id: &str,
    h: &HeaderMap,
    body: &[u8],
) -> Response {
    let dir = s3.uploads_dir(bucket).join(upload_id);
    let numbers: Vec<u32> = xml_texts(body, "PartNumber").iter().filter_map(|n| n.parse().ok()).collect();
    enum Read {
        NoUpload,
        BadPart(u32),
        Parts(UploadInfo, Vec<u8>),
    }
    let (d, nums) = (dir.clone(), numbers.clone());
    let read = io(move || {
        let Ok(info) = std::fs::read(d.join("info.json"))
            .map_err(|_| ())
            .and_then(|b| serde_json::from_slice::<UploadInfo>(&b).map_err(|_| ()))
        else {
            return Read::NoUpload;
        };
        let mut data = Vec::new();
        for n in nums {
            match std::fs::read(d.join(format!("part-{n:05}"))) {
                Ok(p) => data.extend_from_slice(&p),
                Err(_) => return Read::BadPart(n),
            }
        }
        Read::Parts(info, data)
    })
    .await;
    let (info, data) = match read {
        Read::NoUpload => return error(StatusCode::NOT_FOUND, "NoSuchUpload", upload_id),
        Read::BadPart(n) => return error(StatusCode::BAD_REQUEST, "InvalidPart", &n.to_string()),
        Read::Parts(info, data) => (info, data),
    };
    let _k = s3.key_lock(bucket, key).await;
    if let Some(resp) = write_precondition(h, s3.meta(bucket, key).as_ref()) {
        return resp;
    }
    let meta = Meta {
        etag: format!("\"{}-{}\"", hex::encode(Md5::digest(&data)), numbers.len()),
        size: data.len() as u64,
        last_modified: now_millis(),
        content_type: info.content_type,
        user: info.user,
        legacy: false,
    };
    if let Err(e) = s3.store(bucket, key, Bytes::from(data), &meta).await {
        return error(StatusCode::INTERNAL_SERVER_ERROR, "InternalError", &e.to_string());
    }
    s3.index_insert(bucket, key, meta.clone());
    io(move || std::fs::remove_dir_all(dir)).await.ok();
    debug_assert_eq!(info.key, key);
    xml(
        StatusCode::OK,
        format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<CompleteMultipartUploadResult><Bucket>{}</Bucket><Key>{}</Key><ETag>{}</ETag></CompleteMultipartUploadResult>",
            xml_escape(bucket),
            xml_escape(key),
            xml_escape(&meta.etag)
        ),
    )
}

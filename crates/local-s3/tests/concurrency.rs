//! Concurrent conditional writers and clients that go away mid-request,
//! against both the file-backed and the in-memory server.
use md5::{Digest, Md5};
use object_store::aws::{AmazonS3Builder, S3ConditionalPut};
use object_store::path::Path;
use object_store::{ObjectStore, PutMode, PutOptions, PutPayload, UpdateVersion};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::AsyncWriteExt;

async fn server(memory: bool) -> (Arc<dyn ObjectStore>, SocketAddr, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let s3 = local_s3::LocalS3::new(dir.path()).unwrap();
    s3.create_bucket("test").unwrap();
    // in_memory() after create_bucket keeps the bucket.
    let s3 = if memory { s3.in_memory() } else { s3 };
    let addr = s3.spawn("127.0.0.1:0".parse().unwrap()).await.unwrap();
    let store = AmazonS3Builder::new()
        .with_endpoint(format!("http://{addr}"))
        .with_allow_http(true)
        .with_bucket_name("test")
        .with_region("us-east-1")
        .with_access_key_id("k")
        .with_secret_access_key("s")
        .with_conditional_put(S3ConditionalPut::ETagMatch)
        .build()
        .unwrap();
    (Arc::new(store), addr, dir)
}

fn update(etag: Option<String>) -> PutOptions {
    PutOptions { mode: PutMode::Update(UpdateVersion { e_tag: etag, version: None }), ..Default::default() }
}

/// 16 writers race to create a key, then 16 race to replace the version
/// they all read: exactly one of each wins, and the object is the winner's.
async fn one_winner_per_race(memory: bool) {
    let (s, _, _d) = server(memory).await;
    let p = Path::from("cells/x/own.json");
    let creates = (0..16).map(|i| {
        let (s, p) = (s.clone(), p.clone());
        tokio::spawn(async move {
            let opts = PutOptions { mode: PutMode::Create, ..Default::default() };
            s.put_opts(&p, PutPayload::from(format!("create-{i}")), opts).await.map(|r| (i, r.e_tag))
        })
    });
    let won: Vec<_> = futures_util::future::join_all(creates).await.into_iter().filter_map(|r| r.unwrap().ok()).collect();
    assert_eq!(won.len(), 1, "creates that won: {won:?}");
    let (winner, etag) = won[0].clone();
    assert_eq!(&s.get(&p).await.unwrap().bytes().await.unwrap()[..], format!("create-{winner}").as_bytes());

    let updates = (0..16).map(|i| {
        let (s, p, etag) = (s.clone(), p.clone(), etag.clone());
        tokio::spawn(async move { s.put_opts(&p, PutPayload::from(format!("update-{i}")), update(etag)).await.map(|_| i) })
    });
    let won: Vec<_> = futures_util::future::join_all(updates).await.into_iter().filter_map(|r| r.unwrap().ok()).collect();
    assert_eq!(won.len(), 1, "updates that won: {won:?}");
    assert_eq!(&s.get(&p).await.unwrap().bytes().await.unwrap()[..], format!("update-{}", won[0]).as_bytes());
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_conditional_writes_have_one_winner() {
    one_winner_per_race(false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_conditional_writes_have_one_winner_in_memory() {
    one_winner_per_race(true).await;
}


/// Send a raw request and hang up `delay_ms` after it is written.
async fn send_and_hang_up(addr: SocketAddr, head: String, body: &[u8], delay_ms: u64) {
    let mut c = tokio::net::TcpStream::connect(addr).await.unwrap();
    c.write_all(head.as_bytes()).await.unwrap();
    c.write_all(body).await.unwrap();
    c.flush().await.unwrap();
    tokio::time::sleep(Duration::from_millis(delay_ms)).await;
    drop(c);
}

/// The object at `p` is whole: absent, or a body whose length and ETag are
/// what the index reports; on disk, its file holds the header and exactly
/// that body.
async fn assert_whole(s: &Arc<dyn ObjectStore>, d: &std::path::Path, key: &str, memory: bool, what: &str) {
    let p = Path::from(key);
    let Ok(meta) = s.head(&p).await else { return };
    let got = s.get(&p).await.unwrap().bytes().await.unwrap();
    assert_eq!(got.len() as u64, meta.size, "{what}: GET length vs index size");
    let etag = meta.e_tag.clone().unwrap_or_default();
    if !etag.contains('-') {
        assert_eq!(etag, format!("\"{}\"", hex(&Md5::digest(&got))), "{what}: ETag vs body");
    }
    if !memory {
        let file = std::fs::read(d.join("test/objects").join(key)).unwrap();
        let n = u32::from_le_bytes(file[4..8].try_into().unwrap()) as usize;
        assert_eq!(&file[8 + n..], &got[..], "{what}: file vs GET");
    }
}

/// Requests whose client hangs up at various points after sending them
/// leave whole objects. Before, the server dropped a request whose file IO
/// was still running on the blocking pool: the file got the new body while
/// the index kept the old ETag and size.
async fn cancelled_requests_leave_whole_objects(memory: bool) {
    let (s, addr, d) = server(memory).await;
    let body = vec![b'x'; 16 << 20];
    for delay_ms in (5..300).step_by(37) {
        // PUT
        s.put(&Path::from("k"), PutPayload::from("v1")).await.unwrap();
        let head = format!("PUT /test/k HTTP/1.1\r\nhost: x\r\ncontent-length: {}\r\n\r\n", body.len());
        send_and_hang_up(addr, head, &body, delay_ms).await;
        // DELETE
        s.put(&Path::from("del"), PutPayload::from(vec![b'd'; 1 << 20])).await.unwrap();
        send_and_hang_up(addr, "DELETE /test/del HTTP/1.1\r\nhost: x\r\n\r\n".into(), b"", delay_ms / 10).await;
        // Copy
        s.put(&Path::from("src"), PutPayload::from(vec![b's'; 8 << 20])).await.unwrap();
        let head = "PUT /test/dst HTTP/1.1\r\nhost: x\r\nx-amz-copy-source: /test/src\r\ncontent-length: 0\r\n\r\n".to_string();
        send_and_hang_up(addr, head, b"", delay_ms / 10).await;
        tokio::time::sleep(Duration::from_millis(700)).await;
        for key in ["k", "del", "dst"] {
            assert_whole(&s, d.path(), key, memory, &format!("{key}, hang up after {delay_ms} ms")).await;
        }
    }
    // CompleteMultipart
    let mut up = s.put_multipart(&Path::from("mp-setup")).await.unwrap();
    up.put_part(PutPayload::from(vec![1u8; 5 << 20])).await.unwrap();
    up.complete().await.unwrap();
    for delay_ms in [1u64, 20, 80] {
        let client = reqwest_like_create(addr).await;
        let part = vec![7u8; 6 << 20];
        let head = format!("PUT /test/mp?partNumber=1&uploadId={client} HTTP/1.1\r\nhost: x\r\ncontent-length: {}\r\n\r\n", part.len());
        send_and_hang_up(addr, head, &part, 300).await;
        let done = "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber></Part></CompleteMultipartUpload>";
        let head = format!("POST /test/mp?uploadId={client} HTTP/1.1\r\nhost: x\r\ncontent-length: {}\r\n\r\n", done.len());
        send_and_hang_up(addr, head, done.as_bytes(), delay_ms).await;
        tokio::time::sleep(Duration::from_millis(700)).await;
        assert_whole(&s, d.path(), "mp", memory, &format!("multipart, hang up after {delay_ms} ms")).await;
    }
}

/// Start a multipart upload of `mp` with a raw request; its upload id.
async fn reqwest_like_create(addr: SocketAddr) -> String {
    use tokio::io::AsyncReadExt;
    let mut c = tokio::net::TcpStream::connect(addr).await.unwrap();
    c.write_all(b"POST /test/mp?uploads HTTP/1.1\r\nhost: x\r\ncontent-length: 0\r\nconnection: close\r\n\r\n").await.unwrap();
    let mut out = String::new();
    c.read_to_string(&mut out).await.unwrap();
    let start = out.find("<UploadId>").unwrap() + "<UploadId>".len();
    out[start..start + out[start..].find('<').unwrap()].to_string()
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn requests_whose_client_hangs_up_leave_whole_objects() {
    cancelled_requests_leave_whole_objects(false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn requests_whose_client_hangs_up_leave_whole_objects_in_memory() {
    cancelled_requests_leave_whole_objects(true).await;
}

fn client(addr: SocketAddr) -> Arc<dyn ObjectStore> {
    Arc::new(
        AmazonS3Builder::new()
            .with_endpoint(format!("http://{addr}"))
            .with_allow_http(true)
            .with_bucket_name("test")
            .with_region("us-east-1")
            .with_access_key_id("k")
            .with_secret_access_key("s")
            .build()
            .unwrap(),
    )
}

/// A file-backed server started on a directory that already holds objects
/// serves them (the index is loaded on first use, off the async workers).
#[tokio::test(flavor = "multi_thread")]
async fn a_restarted_server_serves_the_objects_on_disk() {
    let (s, _, d) = server(false).await;
    s.put(&Path::from("a/b"), PutPayload::from("kept")).await.unwrap();
    let again = local_s3::LocalS3::new(d.path()).unwrap();
    let s2 = client(again.spawn("127.0.0.1:0".parse().unwrap()).await.unwrap());
    assert_eq!(&s2.get(&Path::from("a/b")).await.unwrap().bytes().await.unwrap()[..], b"kept");
}

/// Objects written in the older two-file layout (`<name>` and
/// `<name>.meta`) are served, and the first write replaces them with the
/// one-file layout.
#[tokio::test(flavor = "multi_thread")]
async fn objects_in_the_older_layout_are_served_and_replaced() {
    let dir = tempfile::tempdir().unwrap();
    let objects = dir.path().join("test/objects");
    std::fs::create_dir_all(&objects).unwrap();
    std::fs::create_dir_all(dir.path().join("test/uploads")).unwrap();
    let etag = format!("\"{}\"", hex(&Md5::digest(b"old body")));
    std::fs::write(objects.join("cells%2Fa.json"), b"old body").unwrap();
    let meta = serde_json::json!({ "etag": etag, "size": 8, "last_modified": 1, "content_type": null });
    std::fs::write(objects.join("cells%2Fa.json.meta"), meta.to_string()).unwrap();
    let s3 = local_s3::LocalS3::new(dir.path()).unwrap();
    let s = client(s3.spawn("127.0.0.1:0".parse().unwrap()).await.unwrap());
    let p = Path::from("cells/a.json");
    assert_eq!(&s.get(&p).await.unwrap().bytes().await.unwrap()[..], b"old body");
    // A conditional update against the old layout's ETag applies.
    let opts = PutOptions { mode: PutMode::Update(UpdateVersion { e_tag: Some(etag), version: None }), ..Default::default() };
    s.put_opts(&p, PutPayload::from("new body"), opts).await.unwrap();
    assert_eq!(&s.get(&p).await.unwrap().bytes().await.unwrap()[..], b"new body");
    assert!(!objects.join("cells%2Fa.json").exists() && !objects.join("cells%2Fa.json.meta").exists(), "older files left behind");
    let names: Vec<_> = std::fs::read_dir(&objects).unwrap().flatten().map(|e| e.file_name()).collect();
    assert_eq!(names, vec![std::ffi::OsString::from("cells%2Fa%2Ejson")]);
}

/// Keys that differ by a `.meta` suffix are separate objects, and survive a
/// restart as such (the older layout would have read one as the other's
/// metadata).
#[tokio::test(flavor = "multi_thread")]
async fn a_key_ending_in_meta_is_its_own_object() {
    let (s, _, d) = server(false).await;
    s.put(&Path::from("x"), PutPayload::from("body of x")).await.unwrap();
    s.put(&Path::from("x.meta"), PutPayload::from("body of x.meta")).await.unwrap();
    let s2 = client(local_s3::LocalS3::new(d.path()).unwrap().spawn("127.0.0.1:0".parse().unwrap()).await.unwrap());
    for s in [&s, &s2] {
        assert_eq!(&s.get(&Path::from("x")).await.unwrap().bytes().await.unwrap()[..], b"body of x");
        assert_eq!(&s.get(&Path::from("x.meta")).await.unwrap().bytes().await.unwrap()[..], b"body of x.meta");
    }
}

/// A copy from a bucket that does not exist is refused, and does not make
/// that bucket appear; an upload id that is not one of ours names no
/// directory.
#[tokio::test(flavor = "multi_thread")]
async fn bad_copy_sources_and_upload_ids_are_refused() {
    use tokio::io::AsyncReadExt;
    let (_, addr, d) = server(false).await;
    let raw = |req: String| async move {
        let mut c = tokio::net::TcpStream::connect(addr).await.unwrap();
        c.write_all(req.as_bytes()).await.unwrap();
        let mut out = String::new();
        c.read_to_string(&mut out).await.unwrap();
        out
    };
    let out = raw("PUT /test/dst HTTP/1.1\r\nhost: x\r\nx-amz-copy-source: /nope/src\r\ncontent-length: 0\r\nconnection: close\r\n\r\n".into()).await;
    assert!(out.starts_with("HTTP/1.1 404") && out.contains("NoSuchBucket"), "{out}");
    let out = raw("GET /nope?list-type=2 HTTP/1.1\r\nhost: x\r\nconnection: close\r\n\r\n".into()).await;
    assert!(out.starts_with("HTTP/1.1 404"), "{out}");
    std::fs::create_dir_all(d.path().join("test/secret")).unwrap();
    let out = raw("DELETE /test/k?uploadId=..%2Fsecret HTTP/1.1\r\nhost: x\r\nconnection: close\r\n\r\n".into()).await;
    assert!(out.starts_with("HTTP/1.1 404") && out.contains("NoSuchUpload"), "{out}");
    assert!(d.path().join("test/secret").exists(), "a crafted upload id removed a directory");
}

/// A write that crashed before its rename leaves a temporary file; a
/// server started on the directory removes it and serves the committed
/// object.
#[tokio::test(flavor = "multi_thread")]
async fn a_crashed_write_leaves_nothing_behind() {
    let (s, _, d) = server(false).await;
    s.put(&Path::from("k"), PutPayload::from("committed")).await.unwrap();
    let stray = d.path().join("test/objects/k.tmp-0123");
    std::fs::write(&stray, b"half a write").unwrap();
    let s2 = client(local_s3::LocalS3::new(d.path()).unwrap().spawn("127.0.0.1:0".parse().unwrap()).await.unwrap());
    assert_eq!(&s2.get(&Path::from("k")).await.unwrap().bytes().await.unwrap()[..], b"committed");
    assert!(!stray.exists(), "the temporary file of a crashed write is still there");
}

/// Concurrent first writes to a large bucket all succeed: loading the
/// bucket's index removes nothing, so no write in flight loses its
/// temporary file. (Crashed writes are swept once, when the server starts.)
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn concurrent_first_writes_to_a_large_bucket_all_succeed() {
    for _ in 0..2 {
        let (s, _, d) = server(false).await;
        s.put(&Path::from("seed"), PutPayload::from("seed")).await.unwrap();
        let objects = d.path().join("test/objects");
        for i in 0..20_000 {
            std::fs::copy(objects.join("seed"), objects.join(format!("k{i:06}"))).unwrap();
        }
        let s2 = client(local_s3::LocalS3::new(d.path()).unwrap().spawn("127.0.0.1:0".parse().unwrap()).await.unwrap());
        let writes = (0..64).map(|i| {
            let s2 = s2.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(i % 8 * 3)).await;
                s2.put(&Path::from(format!("new{i}")), PutPayload::from("x")).await.map(|_| ()).map_err(|e| e.to_string())
            })
        });
        let failed: Vec<_> = futures_util::future::join_all(writes).await.into_iter().filter_map(|r| r.unwrap().err()).collect();
        assert!(failed.is_empty(), "writes failed while the bucket was loading: {failed:?}");
    }
}

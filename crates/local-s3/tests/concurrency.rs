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

/// A large PUT whose client disconnects at various points after sending the
/// body. Whatever happened, the object afterwards is whole: the body a GET
/// returns has the length and ETag the index reports (and, on disk, the
/// file holds exactly that body), so a conditional write against an ETag
/// can never apply over different bytes. Before, the server dropped the
/// request with the file write still running on the blocking pool: the file
/// got the new body while the index kept the old ETag and size.
async fn cancelled_puts_leave_whole_objects(memory: bool) {
    let (s, addr, d) = server(memory).await;
    let p = Path::from("k");
    let body = vec![b'x'; 24 << 20];
    let file = d.path().join("test/objects/k");
    for delay_ms in (10..400).step_by(15) {
        s.put(&p, PutPayload::from("v1")).await.unwrap();
        let mut c = tokio::net::TcpStream::connect(addr).await.unwrap();
        let head = format!("PUT /test/k HTTP/1.1\r\nhost: x\r\ncontent-length: {}\r\n\r\n", body.len());
        c.write_all(head.as_bytes()).await.unwrap();
        c.write_all(&body).await.unwrap();
        c.flush().await.unwrap();
        tokio::time::sleep(Duration::from_millis(delay_ms)).await;
        drop(c);
        tokio::time::sleep(Duration::from_millis(1200)).await;
        let meta = s.head(&p).await.unwrap();
        let got = s.get(&p).await.unwrap().bytes().await.unwrap();
        assert_eq!(got.len() as u64, meta.size, "close after {delay_ms} ms: GET length vs index size");
        let etag = format!("\"{}\"", hex(&Md5::digest(&got)));
        assert_eq!(meta.e_tag.as_deref(), Some(etag.as_str()), "close after {delay_ms} ms: ETag vs body");
        if !memory {
            assert_eq!(std::fs::metadata(&file).unwrap().len(), meta.size, "close after {delay_ms} ms: file vs index");
        }
    }
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_put_whose_client_disconnects_leaves_a_whole_object() {
    cancelled_puts_leave_whole_objects(false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_put_whose_client_disconnects_leaves_a_whole_object_in_memory() {
    cancelled_puts_leave_whole_objects(true).await;
}

/// A file-backed server started on a directory that already holds objects
/// serves them (the index is loaded on first use, off the async workers).
#[tokio::test(flavor = "multi_thread")]
async fn a_restarted_server_serves_the_objects_on_disk() {
    let (s, _, d) = server(false).await;
    s.put(&Path::from("a/b"), PutPayload::from("kept")).await.unwrap();
    let again = local_s3::LocalS3::new(d.path()).unwrap();
    let addr = again.spawn("127.0.0.1:0".parse().unwrap()).await.unwrap();
    let s2 = AmazonS3Builder::new()
        .with_endpoint(format!("http://{addr}"))
        .with_allow_http(true)
        .with_bucket_name("test")
        .with_region("us-east-1")
        .with_access_key_id("k")
        .with_secret_access_key("s")
        .build()
        .unwrap();
    assert_eq!(&s2.get(&Path::from("a/b")).await.unwrap().bytes().await.unwrap()[..], b"kept");
}

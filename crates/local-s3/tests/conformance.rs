//! Drives local-s3 through the real `object_store` S3 client, the same client
//! rcell and celld-ltx use, including the four conditional writes that celld's
//! storage probe requires (create, reject-create, update, reject-stale).
use futures_util::TryStreamExt;
use object_store::aws::AmazonS3Builder;
use object_store::path::Path;
use object_store::{GetOptions, GetRange, ObjectStore, PutMode, PutOptions, PutPayload, UpdateVersion};
use std::sync::Arc;

async fn store() -> (Arc<dyn ObjectStore>, tempfile::TempDir) {
    store_with(false).await
}

async fn store_with(memory: bool) -> (Arc<dyn ObjectStore>, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let s3 = local_s3::LocalS3::new(dir.path()).unwrap();
    let s3 = if memory { s3.in_memory() } else { s3 };
    s3.create_bucket("test").unwrap();
    let addr = s3.spawn("127.0.0.1:0".parse().unwrap()).await.unwrap();
    let store = AmazonS3Builder::new()
        .with_endpoint(format!("http://{addr}"))
        .with_allow_http(true)
        .with_bucket_name("test")
        .with_region("us-east-1")
        .with_access_key_id("k")
        .with_secret_access_key("s")
        .with_conditional_put(object_store::aws::S3ConditionalPut::ETagMatch)
        .build()
        .unwrap();
    (Arc::new(store), dir)
}

#[tokio::test]
async fn conditional_writes() {
    conditional_writes_on(store().await.0).await;
}

#[tokio::test]
async fn conditional_writes_in_memory() {
    let (s, d) = store_with(true).await;
    conditional_writes_on(s).await;
    // Nothing reached the disk but the bucket's (empty) directories.
    let files: Vec<_> = walk(d.path()).into_iter().filter(|p| p.is_file()).collect();
    assert!(files.is_empty(), "{files:?}");
}

#[tokio::test]
async fn ranges_lists_deletes_multipart_in_memory() {
    ranges_lists_deletes_multipart_on(store_with(true).await.0).await;
}

fn walk(dir: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut out = Vec::new();
    for e in std::fs::read_dir(dir).unwrap().flatten() {
        let p = e.path();
        if p.is_dir() {
            out.extend(walk(&p));
        }
        out.push(p);
    }
    out
}

async fn conditional_writes_on(s: Arc<dyn ObjectStore>) {
    let p = Path::from("cells/a/own.json");
    let create = PutOptions { mode: PutMode::Create, ..Default::default() };
    let r1 = s.put_opts(&p, PutPayload::from("v1"), create.clone()).await.unwrap();
    // reject-create
    let e = s.put_opts(&p, PutPayload::from("v1b"), create).await.unwrap_err();
    assert!(matches!(e, object_store::Error::AlreadyExists { .. }), "{e:?}");
    // update with the current etag
    let upd = |etag: Option<String>| PutOptions {
        mode: PutMode::Update(UpdateVersion { e_tag: etag, version: None }),
        ..Default::default()
    };
    let r2 = s.put_opts(&p, PutPayload::from("v2"), upd(r1.e_tag.clone())).await.unwrap();
    assert_ne!(r1.e_tag, r2.e_tag);
    // reject-stale
    let e = s.put_opts(&p, PutPayload::from("v3"), upd(r1.e_tag)).await.unwrap_err();
    assert!(matches!(e, object_store::Error::Precondition { .. }), "{e:?}");
    let got = s.get(&p).await.unwrap().bytes().await.unwrap();
    assert_eq!(&got[..], b"v2");
}

#[tokio::test]
async fn ranges_lists_deletes_multipart() {
    let (s, _d) = store().await;
    ranges_lists_deletes_multipart_on(s).await;
}

async fn ranges_lists_deletes_multipart_on(s: Arc<dyn ObjectStore>) {
    s.put(&Path::from("r/obj"), PutPayload::from("0123456789")).await.unwrap();
    let got = s
        .get_opts(&Path::from("r/obj"), GetOptions { range: Some(GetRange::Bounded(2..5)), ..Default::default() })
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(&got[..], b"234");
    let got = s.get_range(&Path::from("r/obj"), 7..10).await.unwrap();
    assert_eq!(&got[..], b"789");

    for k in ["l/a", "l/b/1", "l/b/2", "l/c", "m/x"] {
        s.put(&Path::from(k), PutPayload::from("x")).await.unwrap();
    }
    let all: Vec<_> = s.list(Some(&Path::from("l"))).try_collect().await.unwrap();
    assert_eq!(all.len(), 4);
    let d = s.list_with_delimiter(Some(&Path::from("l"))).await.unwrap();
    assert_eq!(d.objects.len(), 2);
    assert_eq!(d.common_prefixes, vec![Path::from("l/b")]);

    // Pagination across >1000 keys.
    for i in 0..1100 {
        s.put(&Path::from(format!("p/{i:05}")), PutPayload::from("x")).await.unwrap();
    }
    let paged: Vec<_> = s.list(Some(&Path::from("p"))).try_collect().await.unwrap();
    assert_eq!(paged.len(), 1100);

    s.delete(&Path::from("l/a")).await.unwrap();
    assert!(matches!(s.head(&Path::from("l/a")).await, Err(object_store::Error::NotFound { .. })));
    let paths = futures_util::stream::iter(vec![Ok(Path::from("l/c")), Ok(Path::from("m/x"))]).boxed();
    let _: Vec<_> = s.delete_stream(paths).try_collect().await.unwrap();
    assert!(s.head(&Path::from("m/x")).await.is_err());

    // Multipart.
    let mut up = s.put_multipart(&Path::from("big")).await.unwrap();
    let chunk = vec![7u8; 5 * 1024 * 1024];
    up.put_part(PutPayload::from(chunk.clone())).await.unwrap();
    up.put_part(PutPayload::from("tail")).await.unwrap();
    up.complete().await.unwrap();
    let meta = s.head(&Path::from("big")).await.unwrap();
    assert_eq!(meta.size as usize, chunk.len() + 4);
}

use futures_util::StreamExt;

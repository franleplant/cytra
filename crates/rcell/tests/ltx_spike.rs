//! Validates the replication contract rcell builds on: each epoch prefix is
//! self-contained after its first sync, so restore needs only the newest one.
use celld_ltx::{object_store::ObjectStore, Db, ObjectStoreClient, ObjectStoreConfig, Replica, TXID};
use object_store::aws::AmazonS3Builder;
use std::sync::Arc;

fn client(store: Arc<dyn ObjectStore>, prefix: &str) -> ObjectStoreClient {
    ObjectStoreClient::with_store(
        ObjectStoreConfig { bucket: "b".into(), path: prefix.into(), ..Default::default() },
        store,
    )
}

#[tokio::test]
async fn epoch_prefixes_are_self_contained() {
    let dir = tempfile::tempdir().unwrap();
    let s3 = local_s3::LocalS3::new(dir.path().join("s3")).unwrap();
    s3.create_bucket("b").unwrap();
    let addr = s3.spawn("127.0.0.1:0".parse().unwrap()).await.unwrap();
    let store: Arc<dyn ObjectStore> = Arc::new(
        AmazonS3Builder::new()
            .with_endpoint(format!("http://{addr}"))
            .with_allow_http(true)
            .with_bucket_name("b")
            .with_region("us-east-1")
            .with_access_key_id("k")
            .with_secret_access_key("s")
            .build()
            .unwrap(),
    );

    // Epoch 1: write, capture, upload.
    let p1 = dir.path().join("e1.db");
    let db = Db::open(&p1).unwrap();
    let app = rusqlite::Connection::open(&p1).unwrap();
    app.execute_batch("CREATE TABLE t(x); INSERT INTO t VALUES (1),(2);").unwrap();
    let mut rep = Replica::new(db, client(store.clone(), "cells/x/ltx/e1"));
    rep.seed_pos(Default::default());
    rep.db_mut().unwrap().sync().unwrap();
    rep.sync().await.unwrap();
    app.execute("INSERT INTO t VALUES (3)", []).unwrap();
    rep.db_mut().unwrap().sync().unwrap();
    rep.sync().await.unwrap();
    drop(app);
    let pos1 = rep.pos();
    println!("e1 pos {pos1:?}");

    // Epoch 2: restore from e1, then replicate into e2.
    let p2 = dir.path().join("e2.db");
    celld_ltx::restore(&client(store.clone(), "cells/x/ltx/e1"), &p2, TXID(0)).await.unwrap();
    let db2 = Db::open(&p2).unwrap();
    let app2 = rusqlite::Connection::open(&p2).unwrap();
    let n: i64 = app2.query_row("SELECT count(*) FROM t", [], |r| r.get(0)).unwrap();
    assert_eq!(n, 3);
    app2.execute("INSERT INTO t VALUES (4)", []).unwrap();
    let mut rep2 = Replica::new(db2, client(store.clone(), "cells/x/ltx/e2"));
    rep2.db_mut().unwrap().sync().unwrap();
    rep2.sync().await.unwrap();
    println!("e2 pos {:?}", rep2.pos());

    // Restore from e2 ALONE must see all four rows.
    let p3 = dir.path().join("e3.db");
    celld_ltx::restore(&client(store.clone(), "cells/x/ltx/e2"), &p3, TXID(0)).await.unwrap();
    let c3 = rusqlite::Connection::open(&p3).unwrap();
    let n: i64 = c3.query_row("SELECT count(*) FROM t", [], |r| r.get(0)).unwrap();
    assert_eq!(n, 4, "e2 must be self-contained");
}

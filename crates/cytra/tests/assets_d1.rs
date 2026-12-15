//! End-to-end tests for static assets and D1, with the `examples/assets-d1`
//! application built as a real wasm component on in-process fleets.

mod common;

use common::{eventually, example_dir, keys, send, TestFleet};
use cytra::config::AppConfig;
use cytra::types::{D1Op, Reply, Scope, SqlVal};
use cytra::Running;
use std::time::Duration;

const APP: &str = "assets-d1";

/// Deploy the example with `assets` fields overridden; returns the version.
async fn deploy(fleet: &TestFleet, assets: serde_json::Value) -> u64 {
    let file = example_dir(APP).join("cytra.json");
    let mut cfg: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(&file).unwrap()).unwrap();
    for (k, v) in assets.as_object().unwrap() {
        cfg["assets"][k] = v.clone();
    }
    let cfg: AppConfig = serde_json::from_value(cfg).unwrap();
    cytra::deploy::publish_app(&fleet.bucket, &fleet.engine, cfg, &file, &common::example_wasm(APP))
        .await
        .unwrap()
        .version
}

fn file(rel: &str) -> String {
    std::fs::read_to_string(example_dir(APP).join("public").join(rel)).unwrap()
}

const NAVIGATE: (&str, &str) = ("sec-fetch-mode", "navigate");

#[tokio::test(flavor = "multi_thread")]
async fn assets_served_before_the_worker() {
    let fleet = TestFleet::start().await;
    deploy(&fleet, serde_json::json!({})).await;
    let n = fleet.node("a", |_| {}).await;

    // The deployment record carries the manifest; bodies are content addressed.
    let (dep, _) = fleet
        .bucket
        .get_json::<cytra::node::Deployment>("deploy/current.json")
        .await
        .unwrap()
        .unwrap();
    let manifest = dep.assets.expect("manifest in deploy/current.json");
    let css = &manifest.files["/style.css"];
    assert_eq!(css.size, file("style.css").len() as u64);
    assert_eq!(css.content_type.as_deref(), Some("text/css; charset=utf-8"));
    assert_eq!(css.etag, format!("\"{}\"", css.sha256));
    assert!(!manifest.files.contains_key("/../cytra.json"));
    let blobs = keys(&fleet.bucket, "deploy-assets/").await;
    assert_eq!(blobs.len(), manifest.files.len(), "one body per distinct file");
    assert!(blobs.contains(&cytra::assets::blob_key(&css.sha256)));

    // Served by the node, not the worker.
    let r = send("GET", &n, "/style.css", &[], "").await;
    assert_eq!(r.status, 200);
    assert_eq!(r.body, file("style.css"));
    assert_eq!(r.header("content-type"), Some("text/css; charset=utf-8"));
    assert_eq!(r.header("etag"), Some(css.etag.as_str()));
    assert_eq!(r.header("cache-control"), Some("public, max-age=0, must-revalidate"));
    assert_eq!(r.header("x-served-by"), None);
    let r = send("GET", &n, "/data.json", &[], "").await;
    assert_eq!((r.status, r.header("content-type")), (200, Some("application/json")));

    // Conditional requests.
    let r = send("GET", &n, "/style.css", &[("if-none-match", &css.etag)], "").await;
    assert_eq!((r.status, r.body.as_str()), (304, ""));
    assert_eq!(r.header("etag"), Some(css.etag.as_str()));
    let weak = format!("\"nope\", W/{}", css.etag);
    assert_eq!(send("GET", &n, "/style.css", &[("if-none-match", &weak)], "").await.status, 304);
    assert_eq!(send("GET", &n, "/style.css", &[("if-none-match", "\"other\"")], "").await.status, 200);

    // HEAD keeps the real length and sends no body.
    let r = send("HEAD", &n, "/style.css", &[], "").await;
    assert_eq!(r.status, 200);
    assert_eq!(r.header("content-length"), Some(css.size.to_string().as_str()));
    assert!(r.body.is_empty());

    // html_handling: auto-trailing-slash.
    let r = send("GET", &n, "/", &[], "").await;
    assert_eq!((r.status, r.body.as_str()), (200, file("index.html").as_str()));
    assert_eq!(r.header("content-type"), Some("text/html; charset=utf-8"));
    assert_eq!(send("GET", &n, "/about", &[], "").await.body, file("about.html"));
    for (from, to) in [
        ("/about.html", "/about"),
        ("/index.html", "/"),
        ("/docs", "/docs/"),
        ("/docs/index.html?x=1", "/docs/?x=1"),
    ] {
        let r = send("GET", &n, from, &[], "").await;
        assert_eq!((r.status, r.header("location")), (307, Some(to)), "{from}");
    }
    assert_eq!(send("GET", &n, "/docs/", &[], "").await.body, file("docs/index.html"));

    // not_found_handling: single-page-application, for navigations only;
    // any other miss and any non-GET goes to the worker.
    let r = send("GET", &n, "/app/route", &[NAVIGATE], "").await;
    assert_eq!((r.status, r.body.as_str()), (200, file("index.html").as_str()));
    let r = send("GET", &n, "/app/missing.js", &[], "").await;
    assert_eq!((r.status, r.body.as_str()), (200, "worker: /app/missing.js"));
    assert_eq!(r.header("x-served-by"), Some("worker"));
    let r = send("POST", &n, "/style.css", &[], "").await;
    assert_eq!(r.body, "worker: /style.css");
    // A URL in the query string leaves the route to the worker (it was
    // once read as an absolute URL for path `/`, serving index.html).
    let r = send("GET", &n, "/auth/callback?redirect_uri=https://example.com/", &[], "").await;
    assert_eq!((r.status, r.body.as_str()), (200, "worker: /auth/callback"));

    // The worker reaches the assets through the binding.
    let r = send("GET", &n, "/api/asset?path=/style.css", &[], "").await;
    assert_eq!((r.status, r.body.as_str()), (200, file("style.css").as_str()));
    assert_eq!(r.header("x-via"), Some("binding"));
    assert_eq!(r.header("content-type"), Some("text/css; charset=utf-8"));
    let r = send("GET", &n, "/api/asset?path=/style.css", &[("if-none-match", &css.etag)], "").await;
    assert_eq!(r.status, 304);
    // Through the binding, not_found_handling always applies.
    let r = send("GET", &n, "/api/asset?path=/no/such/page", &[], "").await;
    assert_eq!((r.status, r.body.as_str()), (200, file("index.html").as_str()));
    let r = send("GET", &n, "/api/asset?path=https://example.com/about", &[], "").await;
    assert_eq!(r.body, file("about.html"));

    // Bodies come from the node's bounded memory cache after the first read.
    let (entries, bytes, hits, _) = n.node.asset_cache.stats();
    assert!(entries >= 3 && bytes > 0 && hits > 0, "cache {entries} entries {bytes} bytes {hits} hits");

    // A redeploy of the same files uploads nothing new.
    let v = deploy(&fleet, serde_json::json!({})).await;
    assert_eq!(keys(&fleet.bucket, "deploy-assets/").await, blobs);
    fleet.wait_version(&n, v).await;
    assert_eq!(send("GET", &n, "/style.css", &[], "").await.status, 200);
    n.node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn not_found_page_html_none_and_run_worker_first() {
    let fleet = TestFleet::start().await;
    deploy(&fleet, serde_json::json!({ "not_found_handling": "404-page", "html_handling": "none" })).await;
    let n = fleet.node("a", |_| {}).await;

    // The nearest 404.html, with status 404.
    let r = send("GET", &n, "/docs/missing", &[NAVIGATE], "").await;
    assert_eq!((r.status, r.body.as_str()), (404, file("docs/404.html").as_str()));
    let r = send("GET", &n, "/nope/deeper", &[NAVIGATE], "").await;
    assert_eq!((r.status, r.body.as_str()), (404, file("404.html").as_str()));
    let r = send("GET", &n, "/api/asset?path=/zzz", &[], "").await;
    assert_eq!((r.status, r.body.as_str()), (404, file("404.html").as_str()));
    // A miss that is not a navigation still reaches the worker.
    assert_eq!(send("GET", &n, "/nope", &[], "").await.body, "worker: /nope");

    // html_handling: none serves exact paths only, without redirects.
    let r = send("GET", &n, "/about.html", &[], "").await;
    assert_eq!((r.status, r.body.as_str()), (200, file("about.html").as_str()));
    assert_eq!(send("GET", &n, "/about", &[], "").await.body, "worker: /about");
    assert_eq!(send("GET", &n, "/about", &[NAVIGATE], "").await.status, 404);

    // run_worker_first: the worker sees every request, and still reaches
    // the assets through the binding.
    let v = deploy(&fleet, serde_json::json!({ "run_worker_first": true })).await;
    fleet.wait_version(&n, v).await;
    let r = send("GET", &n, "/style.css", &[], "").await;
    assert_eq!((r.status, r.body.as_str()), (200, "worker: /style.css"));
    assert_eq!(r.header("x-served-by"), Some("worker"));
    let r = send("GET", &n, "/api/asset?path=/style.css", &[], "").await;
    assert_eq!((r.status, r.body.as_str()), (200, file("style.css").as_str()));
    n.node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn headers_and_redirects_files() {
    let fleet = TestFleet::start().await;
    deploy(&fleet, serde_json::json!({})).await;
    let n = fleet.node("a", |_| {}).await;

    // Both files are parsed into the deployment record and never served.
    let (dep, _) = fleet
        .bucket
        .get_json::<cytra::node::Deployment>("deploy/current.json")
        .await
        .unwrap()
        .unwrap();
    let manifest = dep.assets.unwrap();
    assert_eq!(manifest.redirects.len(), 6);
    assert_eq!(manifest.redirects[3].from.source(), "/blog/*");
    assert_eq!(manifest.headers.len(), 5);
    assert!(!manifest.files.contains_key("/_headers") && !manifest.files.contains_key("/_redirects"));
    assert_eq!(send("GET", &n, "/_redirects", &[], "").await.body, "worker: /_redirects");

    // Redirects, first match wins, before any file lookup.
    for (from, status, to) in [
        ("/home", 301, "/"),
        ("/old-about", 308, "/about"),
        ("/blog/featured", 303, "/about"),
        ("/blog/2024/notes", 302, "/docs/2024/notes"),
        ("/source", 307, "https://example.com/cytra"),
    ] {
        let r = send("GET", &n, from, &[], "").await;
        assert_eq!((r.status, r.header("location")), (status, Some(to)), "{from}");
        assert_eq!(r.header("x-content-type-options"), None, "{from}: headers apply to assets only");
    }
    // The request's query string is carried over, as on Cloudflare.
    for (from, to) in [("/home?ref=mail", "/?ref=mail"), ("/source?a=1&b", "https://example.com/cytra?a=1&b")] {
        let r = send("GET", &n, from, &[], "").await;
        assert_eq!(r.header("location"), Some(to), "{from}");
    }
    // Captures are encoded again: a decoded `?`, `#` or CR LF stays in the
    // path (CR LF in a Location or header used to fail the response).
    for (from, to) in [("/blog/a%3Fb%23c", "/docs/a%3Fb%23c"), ("/blog/a%0D%0Ab", "/docs/a%0D%0Ab")] {
        let r = send("GET", &n, from, &[], "").await;
        assert_eq!((r.status, r.header("location")), (302, Some(to)), "{from}");
    }
    let r = send("GET", &n, "/docs/a%0D%0Ab", &[NAVIGATE], "").await;
    assert_eq!((r.status, r.header("x-doc-page")), (200, Some("a%0D%0Ab")));
    // A 200 rule serves another asset under the requested URL.
    let r = send("GET", &n, "/people/ana", &[], "").await;
    assert_eq!((r.status, r.body.as_str()), (200, file("about.html").as_str()));
    assert_eq!(r.header("content-type"), Some("text/html; charset=utf-8"));
    // A non-GET still goes to the worker.
    assert_eq!(send("POST", &n, "/home", &[], "").await.body, "worker: /home");

    // Header rules: every match applies, in order.
    let r = send("GET", &n, "/app.js", &[], "").await;
    assert_eq!(r.status, 200);
    assert_eq!(r.header("cache-control"), Some("public, max-age=31536000, immutable"));
    assert_eq!(r.header("x-content-type-options"), Some("nosniff"));
    let etag = r.header("etag").unwrap().to_string();
    let r = send("GET", &n, "/app.js", &[("if-none-match", &etag)], "").await;
    assert_eq!(r.status, 304);
    assert_eq!(r.header("cache-control"), Some("public, max-age=31536000, immutable"));
    let r = send("GET", &n, "/style.css", &[], "").await;
    assert_eq!(r.header("cache-control"), Some("public, max-age=0, must-revalidate"));
    assert_eq!(r.header("x-content-type-options"), Some("nosniff"));
    assert_eq!(r.header("x-section"), None);
    let r = send("GET", &n, "/docs/", &[], "").await;
    assert_eq!(r.body, file("docs/index.html"));
    assert_eq!((r.header("x-section"), r.header("x-robots-tag")), (Some("docs"), Some("noindex")));
    assert_eq!(r.header("x-doc-page"), None);
    // `/docs/404` serves docs/404.html; the later rule removes a header and
    // substitutes its placeholder.
    let r = send("GET", &n, "/docs/404", &[], "").await;
    assert_eq!((r.status, r.body.as_str()), (200, file("docs/404.html").as_str()));
    assert_eq!((r.header("x-section"), r.header("x-robots-tag")), (Some("docs"), None));
    assert_eq!(r.header("x-doc-page"), Some("404"));
    // A rule on an absolute URL matches the request's host.
    let r = send("GET", &n, "/style.css", &[("host", "acme.cytra.test:8080")], "").await;
    assert_eq!(r.header("x-tenant"), Some("acme"));
    assert_eq!(send("GET", &n, "/style.css", &[], "").await.header("x-tenant"), None);
    // Rules match the requested path: a not-found fallback gets them too.
    let r = send("GET", &n, "/docs/nowhere/deep", &[NAVIGATE], "").await;
    assert_eq!((r.status, r.body.as_str()), (200, file("index.html").as_str()));
    assert_eq!(r.header("x-section"), Some("docs"));

    // The ASSETS binding applies both files too.
    let r = send("GET", &n, "/api/asset?path=/app.js", &[], "").await;
    assert_eq!((r.status, r.header("x-via")), (200, Some("binding")));
    assert_eq!(r.header("cache-control"), Some("public, max-age=31536000, immutable"));
    let r = send("GET", &n, "/api/asset?path=/blog/a", &[], "").await;
    assert_eq!((r.status, r.header("location")), (302, Some("/docs/a")));
    let r = send("GET", &n, "/api/asset?path=/people/bo", &[], "").await;
    assert_eq!((r.status, r.body.as_str()), (200, file("about.html").as_str()));
    let r = send("GET", &n, "/api/asset?path=https://globex.cytra.test/style.css", &[], "").await;
    assert_eq!(r.header("x-tenant"), Some("globex"));

    // With run_worker_first the public listener leaves everything to the
    // worker; the binding still redirects.
    let v = deploy(&fleet, serde_json::json!({ "run_worker_first": true })).await;
    fleet.wait_version(&n, v).await;
    assert_eq!(send("GET", &n, "/home", &[], "").await.body, "worker: /home");
    let r = send("GET", &n, "/api/asset?path=/home", &[], "").await;
    assert_eq!((r.status, r.header("location")), (301, Some("/")));
    n.node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn invalid_rule_files_stop_the_deployment() {
    let fleet = TestFleet::start().await;
    let v1 = deploy(&fleet, serde_json::json!({})).await;
    let wasm = common::example_wasm(APP);
    let cfg: AppConfig =
        serde_json::from_str(&std::fs::read_to_string(example_dir(APP).join("cytra.json")).unwrap()).unwrap();
    for (name, text, want) in [
        ("_redirects", "/ok / 301\n/bad /x 404\n", "_redirects line 2"),
        ("_redirects", "/a https://example.com 200\n", "local destination"),
        ("_redirects", "/a/*/* /b\n", "one splat"),
        ("_headers", "  X-Orphan: 1\n", "_headers line 1"),
        ("_headers", "/*\n  Content-Length: 1\n", "cannot change content-length"),
        ("_headers", "/*\n  No Colon\n", "_headers line 2"),
    ] {
        let dir = std::env::temp_dir().join(format!("cytra-bad-rules-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(dir.join("public")).unwrap();
        std::fs::write(dir.join("public/index.html"), "hi").unwrap();
        std::fs::write(dir.join("public").join(name), text).unwrap();
        let err = cytra::deploy::publish_app(&fleet.bucket, &fleet.engine, cfg.clone(), &dir.join("cytra.json"), &wasm)
            .await
            .unwrap_err();
        let err = format!("{err:#}");
        assert!(err.contains(want), "{name} {text:?}: {err}");
    }
    // Nothing was published.
    let (dep, _) = fleet
        .bucket
        .get_json::<cytra::node::Deployment>("deploy/current.json")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(dep.version, v1);
}

async fn d1(fleet: &TestFleet, sql: &str) -> Vec<cytra::types::D1Result> {
    match cytra::d1::admin_dispatch(&fleet.bucket, "main", D1Op::Exec { sql: sql.into() }).await.unwrap() {
        Reply::D1Results { results } => results,
        other => panic!("unexpected {other:?}"),
    }
}

async fn ltx_objects(fleet: &TestFleet) -> usize {
    keys(&fleet.bucket, "cells/d1/main/ltx/").await.len()
}

#[tokio::test(flavor = "multi_thread")]
async fn d1_from_two_nodes_with_one_owner() {
    let fleet = TestFleet::start().await;
    deploy(&fleet, serde_json::json!({})).await;
    let a = fleet.node("a", |_| {}).await;
    let b = fleet.node("b", |_| {}).await;
    let migrations = example_dir(APP).join("migrations");

    // Migrations apply once, whichever node or path applies them.
    let applied = cytra::d1::apply_migrations_local(&a.node, "main", &migrations).await.unwrap();
    assert_eq!(applied, ["0001_init.sql", "0002_tags.sql"]);
    assert!(cytra::d1::apply_migrations_local(&b.node, "main", &migrations).await.unwrap().is_empty());
    let via_cli = cytra::d1::apply_migrations(&migrations, |op| cytra::d1::admin_dispatch(&fleet.bucket, "main", op))
        .await
        .unwrap();
    assert!(via_cli.is_empty());
    let r = d1(&fleet, "SELECT name FROM d1_migrations ORDER BY id; SELECT count(*) FROM notes WHERE tag = 'seed'").await;
    assert_eq!(r[0].rows, vec![vec![SqlVal::Text("0001_init.sql".into())], vec![SqlVal::Text("0002_tags.sql".into())]]);
    assert_eq!(r[1].rows, vec![vec![SqlVal::Integer(1)]]);

    // CRUD, alternating the ingress node.
    let r = send("POST", &a, "/api/notes", &[], "first").await;
    assert_eq!(r.status, 200, "{}", r.body);
    let meta = r.json();
    assert_eq!((meta["changes"].as_i64(), meta["last_row_id"].as_i64()), (Some(1), Some(2)));
    assert_eq!(meta["changed_db"], true);
    let r = send("GET", &b, "/api/notes/2", &[], "").await;
    assert_eq!(r.json(), serde_json::json!({ "id": 2, "body": "first", "tag": null }));
    let r = send("PUT", &b, "/api/notes/2", &[], "edited").await;
    assert_eq!(r.json()["changes"], 1);
    assert_eq!(send("GET", &a, "/api/notes/2", &[], "").await.json()["body"], "edited");
    assert_eq!(send("POST", &a, "/api/notes", &[], "edited").await.status, 409, "UNIQUE holds");

    // A batch is one transaction: a failing statement rolls it all back.
    let r = send("POST", &a, "/api/batch", &[], r#"["x","y"]"#).await;
    assert_eq!((r.status, r.json()["statements"].as_i64()), (200, Some(2)));
    let r = send("POST", &b, "/api/batch", &[], r#"["z","x"]"#).await;
    assert_eq!(r.status, 409);
    assert!(r.body.contains("UNIQUE"), "{}", r.body);
    let r = send("POST", &a, "/api/query", &[], "SELECT count(*) AS n FROM notes WHERE body = 'z'").await;
    assert_eq!(r.json()["results"][0]["n"], 0, "the batch rolled back");

    // Both nodes see the same rows: one owner serves them.
    let from_a = send("GET", &a, "/api/notes", &[], "").await.json();
    let from_b = send("GET", &b, "/api/notes", &[], "").await.json();
    assert_eq!(from_a["results"], from_b["results"]);
    let bodies: Vec<&str> = from_a["results"].as_array().unwrap().iter().map(|r| r["body"].as_str().unwrap()).collect();
    assert_eq!(bodies, ["welcome", "edited", "x", "y"]);
    let scope = Scope::D1 { database: "main".into() };
    let (on_a, on_b) = (a.node.resident().contains(&scope), b.node.resident().contains(&scope));
    assert!(on_a ^ on_b, "resident on a={on_a} b={on_b}");
    assert_eq!(fleet.owner(&scope).await.unwrap().node, if on_a { "a" } else { "b" });

    // Reads never upload; writes do, schema changes included.
    let before = ltx_objects(&fleet).await;
    for n in [&a, &b, &a] {
        send("GET", n, "/api/notes", &[], "").await;
    }
    let r = send("POST", &b, "/api/query", &[], "SELECT 1 AS i, 1.5 AS r, 'a' AS t, NULL AS n, x'0102' AS b").await;
    assert_eq!(r.json()["results"][0], serde_json::json!({ "i": 1, "r": 1.5, "t": "a", "n": null, "b": [1, 2] }));
    assert_eq!(r.json()["meta"]["changed_db"], false);
    assert_eq!(ltx_objects(&fleet).await, before, "read-only queries uploaded");
    let r = send("POST", &a, "/api/exec", &[], "CREATE INDEX notes_tag ON notes(tag)").await;
    assert_eq!((r.status, r.json()["count"].as_i64()), (200, Some(1)));
    let after_ddl = ltx_objects(&fleet).await;
    assert!(after_ddl > before, "a schema change must be made durable");
    let r = send("POST", &a, "/api/exec", &[], "CREATE TABLE extra(v); INSERT INTO extra VALUES (1); INSERT INTO extra VALUES (2);").await;
    assert_eq!(r.json()["count"], 3);
    let r = send("DELETE", &b, "/api/notes/2", &[], "").await;
    assert_eq!(r.json()["changes"], 1);
    assert_eq!(send("GET", &a, "/api/notes/2", &[], "").await.status, 404);

    // Application SQL cannot take over the transaction or the journal.
    for bad in ["BEGIN", "PRAGMA journal_mode = DELETE", "ATTACH 'x.db' AS x"] {
        let r = send("POST", &a, "/api/query", &[], bad).await;
        assert_eq!(r.status, 400, "{bad}: {}", r.body);
        assert!(r.body.contains("not authorized"), "{bad}: {}", r.body);
    }
    let r = send("POST", &a, "/api/query", &[], "SELECT 1; SELECT 2").await;
    assert!(r.body.contains("only one statement"), "{}", r.body);

    // D1 from an actor, next to the actor's own storage.
    let r = send("POST", &a, "/api/tally/t1", &[], "").await;
    assert_eq!(r.json(), serde_json::json!({ "hits": 1, "actor_notes": 1 }));
    let r = send("POST", &b, "/api/tally/t1", &[], "").await;
    assert_eq!(r.json(), serde_json::json!({ "hits": 2, "actor_notes": 2 }));

    // The operator path (`cytra d1 execute`) sees the same database.
    let r = d1(&fleet, "SELECT count(*) AS n FROM notes").await;
    assert_eq!(r[0].rows, vec![vec![SqlVal::Integer(5)]]);
    assert!(cytra::d1::render(&r).starts_with("n\n5\n"));

    // Every acknowledged write survives the loss of the owner.
    let (owner, other): (&Running, &Running) = if on_a { (&a, &b) } else { (&b, &a) };
    owner.node.fence("test crash");
    let r = send("GET", other, "/api/notes", &[], "").await;
    assert_eq!(r.status, 200, "{}", r.body);
    let bodies: Vec<String> = r.json()["results"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["body"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(bodies, ["welcome", "x", "y", "t1 #1", "t1 #2"]);
    eventually("takeover", Duration::from_secs(5), async || {
        other.node.resident().contains(&scope)
    })
    .await;
    other.node.shutdown().await;
}

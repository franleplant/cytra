//! `cytra cells [CLASS]`: which cells it lists, from the library and from
//! the binary.

mod common;

use common::Fleet;
use cytra::types::{OwnRecord, Scope};

async fn own(fleet: &Fleet, scope: &Scope, node: &str) {
    let rec = OwnRecord { node: node.into(), session: "s".into(), epoch: 3, ..Default::default() };
    fleet.bucket.put_json(&format!("cells/{}/own.json", scope.key()), &rec).await.unwrap();
    // A replication file beside it, which a listing must skip.
    fleet.bucket.put(&format!("cells/{}/ltx/e3/0000/x.ltx", scope.key()), "x").await.unwrap();
}

fn names(cells: &[(Scope, Option<OwnRecord>)]) -> Vec<String> {
    let mut v: Vec<String> = cells.iter().map(|(s, _)| s.display()).collect();
    v.sort();
    v
}

/// A fleet with cells of two classes, one name a prefix of the other, a name
/// that needs encoding, and cells that have no class.
async fn fleet() -> Fleet {
    let fleet = Fleet::start().await;
    own(&fleet, &Scope::actor("Section", "fl"), "a").await;
    own(&fleet, &Scope::actor("Section", "row 1/é"), "b").await;
    own(&fleet, &Scope::actor("Sec", "x"), "c").await;
    own(&fleet, &Scope::Workflow { name: "checkout".into(), id: "fl-o1".into() }, "a").await;
    own(&fleet, &Scope::D1 { database: "tickets".into() }, "b").await;
    fleet
}

#[tokio::test(flavor = "multi_thread")]
async fn cells_lists_one_class_only() {
    let fleet = fleet().await;
    let section = cytra::cells::list(&fleet.bucket, Some("Section")).await.unwrap();
    assert_eq!(names(&section), ["Section:fl", "Section:row 1/é"]);
    assert_eq!(section.iter().find(|(s, _)| s.display() == "Section:fl").unwrap().1.as_ref().unwrap().node, "a");
    assert_eq!(names(&cytra::cells::list(&fleet.bucket, Some("Sec")).await.unwrap()), ["Sec:x"]);
    assert!(cytra::cells::list(&fleet.bucket, Some("Se")).await.unwrap().is_empty());
    assert_eq!(
        names(&cytra::cells::list(&fleet.bucket, None).await.unwrap()),
        ["Sec:x", "Section:fl", "Section:row 1/é", "d1:tickets", "workflow:checkout/fl-o1"]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn cells_command_end_to_end() {
    let fleet = fleet().await;
    let run = |args: &[&str]| {
        let out = std::process::Command::new(env!("CARGO_BIN_EXE_cytra"))
            .arg("cells")
            .args(args)
            .env("CYTRA_BUCKET", "s3://fleet")
            .env("CYTRA_ENDPOINT", format!("http://{}", fleet.s3))
            .env("CYTRA_REGION", "us-east-1")
            .env("AWS_ACCESS_KEY_ID", "k")
            .env("AWS_SECRET_ACCESS_KEY", "s")
            .output()
            .expect("cytra cells");
        assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
        let mut lines: Vec<String> = String::from_utf8(out.stdout).unwrap().lines().map(String::from).collect();
        lines.sort();
        lines
    };
    let section = run(&["Section"]);
    assert_eq!(section, ["Section:fl\ta (epoch 3)", "Section:row 1/é\tb (epoch 3)"]);
    assert_eq!(run(&["Sec"]), ["Sec:x\tc (epoch 3)"]);
    assert_eq!(run(&[]).len(), 5);
}

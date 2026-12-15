//! Listing cells and their owners from the bucket (`cytra cells`).

use crate::bucket::Bucket;
use crate::types::{enc, OwnRecord, Scope};
use anyhow::Result;

/// Every cell under `cells/` with its ownership record, or with `class`
/// only that actor class's cells: the listing is then of
/// `cells/actor/<class>/`, so it reads nothing of other classes, of KV, D1,
/// queue or workflow cells, and a class that is a prefix of another (`Sec`,
/// `Section`) matches only itself.
pub async fn list(bucket: &Bucket, class: Option<&str>) -> Result<Vec<(Scope, Option<OwnRecord>)>> {
    // With a class, one level of cell directories and their ownership
    // records: none of their replication files are listed.
    let keys: Vec<String> = match class {
        Some(c) => bucket
            .list_dirs(&format!("cells/actor/{}/", enc(c)))
            .await?
            .into_iter()
            .map(|d| format!("{}/own.json", d.trim_end_matches('/')))
            .collect(),
        None => bucket.list("cells/").await?.into_iter().map(|(k, _)| k).collect(),
    };
    let mut out = Vec::new();
    for key in keys {
        let Some(scope_key) = key.strip_prefix("cells/").and_then(|k| k.strip_suffix("/own.json")) else { continue };
        let Some(scope) = Scope::from_key(scope_key) else { continue };
        if let (Some(want), Scope::Actor { class, .. }) = (class, &scope) {
            if class != want {
                continue;
            }
        }
        let rec = bucket.get_json::<OwnRecord>(&key).await?.map(|(r, _)| r);
        out.push((scope, rec));
    }
    Ok(out)
}

/// How `cytra cells` prints an owner.
pub fn owner_text(rec: &Option<OwnRecord>) -> String {
    match rec {
        Some(r) if r.node.is_empty() => format!("released (epoch {})", r.epoch),
        Some(r) => format!("{} (epoch {})", r.node, r.epoch),
        None => "-".into(),
    }
}

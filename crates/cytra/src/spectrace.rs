//! Spec traces from a running fleet, for `everystate conform`.
//!
//! With `NodeConfig::trace_dir` set (tests, the local fleet script), every
//! protocol step a node takes is appended to `<dir>/<cell>.cp.jsonl` and
//! `<dir>/<cell>.fd.jsonl` in the vocabulary of specs/CellPersistence.tla
//! and specs/FleetDurability.tla.
//!
//! A trace must list steps in the order they took effect. Nodes of one
//! process share one sink per directory; in trace mode each traced store
//! request holds the sink's order lock until its step is written, so the
//! file order is the bucket's linearization order. (Trace mode serializes
//! the fleet's protocol requests; it is a test facility.)

use cytra_logic::trace::{self, Spec, Step};
use std::collections::HashMap;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};

const NONE: &str = "None";

pub struct Sink {
    dir: PathBuf,
    pub order: Arc<tokio::sync::Mutex<()>>,
    files: Mutex<HashMap<String, (std::fs::File, std::fs::File)>>,
}

/// The process-wide sink for `dir`.
pub fn sink(dir: &Path) -> Arc<Sink> {
    static SINKS: OnceLock<Mutex<HashMap<PathBuf, Arc<Sink>>>> = OnceLock::new();
    let mut m = SINKS.get_or_init(Default::default).lock().unwrap();
    m.entry(dir.to_path_buf())
        .or_insert_with(|| {
            let _ = std::fs::create_dir_all(dir);
            Arc::new(Sink {
                dir: dir.to_path_buf(),
                order: Arc::new(tokio::sync::Mutex::new(())),
                files: Mutex::new(HashMap::new()),
            })
        })
        .clone()
}

fn file_name(cell: &str) -> String {
    cell.chars().map(|c| if c.is_ascii_alphanumeric() || c == '-' { c } else { '_' }).collect()
}

impl Sink {
    pub fn write(&self, cell: &str, step: &Step) {
        let mut files = self.files.lock().unwrap();
        let entry = files.entry(cell.to_string()).or_insert_with(|| {
            let open = |ext: &str, spec: Spec| {
                let path = self.dir.join(format!("{}.{ext}.jsonl", file_name(cell)));
                let mut f = std::fs::File::create(path).expect("trace file");
                let mut init = trace::initial(spec, NONE, 0);
                let key = if spec == Spec::CellPersistence { "prefix" } else { "bucket" };
                init["state"].as_object_mut().unwrap().remove(key);
                let _ = writeln!(f, "{init}");
                f
            };
            (open("cp", Spec::CellPersistence), open("fd", Spec::FleetDurability))
        });
        if let Some(line) = step.line(Spec::CellPersistence, NONE) {
            let _ = writeln!(entry.0, "{line}");
        }
        if let Some(line) = step.line(Spec::FleetDurability, NONE) {
            let _ = writeln!(entry.1, "{line}");
        }
    }
}

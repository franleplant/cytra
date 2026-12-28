//! Protocol steps in the vocabulary of the TLA+ specifications, for
//! `everystate conform`.
//!
//! Each [`Step`] names a spec action and its node parameter, plus whatever
//! spec variables the reporter knows after the step. The simulator knows the
//! whole world; a node knows the ownership record it wrote or read and what
//! it acknowledged. Variables left out are unconstrained in the check.
//!
//! [`Step::line`] renders one JSON Lines observation for one spec. Steps a
//! spec does not model are skipped for it: they change none of its
//! variables (the projection is checked by the conformance runs, which fail
//! when a skipped step did change something the spec tracks).

use crate::{Epoch, Own, Txid};
use serde_json::{json, Map, Value};
use std::collections::BTreeSet;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Spec {
    CellPersistence,
    FleetDurability,
}

/// One epoch prefix as CellPersistence models it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Prefix {
    pub l0lo: Txid,
    pub l0hi: Txid,
    pub snaps: BTreeSet<Txid>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Action {
    Acquire,
    /// An activation continues an unsettled record this incarnation
    /// acquired earlier (an attempt whose recovery could not finish).
    Resume,
    Restore,
    Upload,
    ProveOpen,
    Write,
    Prove,
    CompactUpload,
    CompactCheck,
    CompactPrune,
    Hydrate,
    GCList,
    GCCheck,
    GCDelete,
    Release,
    Stop,
    Crash,
    // FleetDurability only.
    Seal { follower: String },
    Recover,
    Settle,
    StreamFrame { follower: String },
    FleetAck,
    Reconfigure,
    Restart,
    /// The disk of a node that is down is replaced by an empty one.
    LoseDisk,
}

impl Action {
    fn name(&self) -> &'static str {
        match self {
            Action::Acquire => "Acquire",
            Action::Resume => "Resume",
            Action::Restore => "Restore",
            Action::Upload => "Upload",
            Action::ProveOpen => "ProveOpen",
            Action::Write => "Write",
            Action::Prove => "Prove",
            Action::CompactUpload => "CompactUpload",
            Action::CompactCheck => "CompactCheck",
            Action::CompactPrune => "CompactPrune",
            Action::Hydrate => "Hydrate",
            Action::GCList => "GCList",
            Action::GCCheck => "GCCheck",
            Action::GCDelete => "GCDelete",
            Action::Release => "Release",
            Action::Stop => "Stop",
            Action::Crash => "Crash",
            Action::Seal { .. } => "Seal",
            Action::Recover => "RecoverUpload",
            Action::Settle => "Settle",
            Action::StreamFrame { .. } => "StreamFrame",
            Action::FleetAck => "FleetAck",
            Action::Reconfigure => "Reconfigure",
            Action::Restart => "Restart",
            Action::LoseDisk => "LoseDisk",
        }
    }

    fn in_spec(&self, spec: Spec) -> bool {
        use Action::*;
        match spec {
            Spec::CellPersistence => {
                !matches!(self, Seal { .. } | Recover | Settle | StreamFrame { .. } | FleetAck | Reconfigure | Restart | LoseDisk)
            }
            Spec::FleetDurability => !matches!(
                self,
                CompactUpload | CompactCheck | CompactPrune | Hydrate | GCList | GCCheck | GCDelete | Stop
            ),
        }
    }
}

/// A step and what is known after it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Step {
    pub action: Action,
    pub node: String,
    /// own.json after the step, when the reporter read or wrote it.
    pub own: Option<Own>,
    /// Writes this step acknowledged: txids `from..=to` of `epoch`.
    pub ack: Option<(Epoch, Txid, Txid)>,
    /// Every acknowledged write id <<epoch, txid>>, when known.
    pub acked: Option<BTreeSet<(Epoch, Txid)>>,
    /// The whole bucket's epoch prefixes (simulator only).
    pub prefixes: Option<Vec<(Epoch, Prefix)>>,
    /// Durable prefix length per epoch (FleetDurability's `bucket`;
    /// simulator only).
    pub bucket: Option<Vec<(Epoch, Txid)>>,
    /// The step changed nothing a spec tracks (an idempotent re-upload of a
    /// frame that already landed): rendered as a state snapshot without an
    /// action, for `everystate conform -stutter`.
    pub stutter: bool,
}

impl Step {
    pub fn new(action: Action, node: &str) -> Self {
        Step {
            action,
            node: node.to_string(),
            own: None,
            ack: None,
            acked: None,
            prefixes: None,
            bucket: None,
            stutter: false,
        }
    }

    pub fn own(mut self, own: &Own) -> Self {
        self.own = Some(own.clone());
        self
    }

    pub fn ack(mut self, epoch: Epoch, from: Txid, to: Txid) -> Self {
        self.ack = Some((epoch, from, to));
        self
    }

    /// One JSON Lines observation for `spec`, or `None` when the spec does
    /// not model this step.
    pub fn line(&self, spec: Spec, none: &str) -> Option<Value> {
        if !self.action.in_spec(spec) {
            return None;
        }
        let mut params = vec![Value::String(self.node.clone())];
        if let Action::StreamFrame { follower } | Action::Seal { follower } = &self.action {
            params.push(Value::String(follower.clone()));
        }
        let mut state = Map::new();
        if let Some(o) = &self.own {
            let owner = if o.released() { none.to_string() } else { o.node.clone() };
            let mut rec = json!({ "owner": owner, "epoch": o.epoch });
            if spec == Spec::FleetDurability {
                rec["fol"] = json!(o.fol);
                rec["recs"] = Value::Array(o.recs.iter().map(|r| json!({ "epoch": r.epoch, "fol": r.fol })).collect());
            }
            state.insert("own".into(), rec);
        }
        if let Some(a) = &self.acked {
            state.insert("acked".into(), Value::Array(a.iter().map(|(e, t)| json!([e, t])).collect()));
        }
        match spec {
            Spec::CellPersistence => {
                if let Some(ps) = &self.prefixes {
                    let mut m = Map::new();
                    for (e, p) in ps {
                        m.insert(e.to_string(), json!({ "l0lo": p.l0lo, "l0hi": p.l0hi, "snaps": p.snaps }));
                    }
                    state.insert("prefix".into(), Value::Object(m));
                }
            }
            Spec::FleetDurability => {
                if let Some(b) = &self.bucket {
                    let mut m = Map::new();
                    for (e, t) in b {
                        m.insert(e.to_string(), json!(t));
                    }
                    state.insert("bucket".into(), Value::Object(m));
                }
            }
        }
        if self.stutter {
            return Some(json!({ "state": state }));
        }
        let mut line = json!({ "action": self.action.name(), "params": params });
        if !state.is_empty() {
            line["state"] = Value::Object(state);
        }
        Some(line)
    }
}

/// The first observation of a trace: the spec's initial state.
pub fn initial(spec: Spec, none: &str, epochs: u64) -> Value {
    let mut state = Map::new();
    let own = match spec {
        Spec::CellPersistence => json!({ "owner": none, "epoch": 0 }),
        Spec::FleetDurability => json!({ "owner": none, "epoch": 0, "fol": [], "recs": [] }),
    };
    state.insert("own".into(), own);
    state.insert("acked".into(), json!([]));
    match spec {
        Spec::CellPersistence => {
            let mut m = Map::new();
            for e in 1..=epochs {
                m.insert(e.to_string(), json!({ "l0lo": 0, "l0hi": 0, "snaps": [] }));
            }
            state.insert("prefix".into(), Value::Object(m));
        }
        Spec::FleetDurability => {
            let mut m = Map::new();
            for e in 1..=epochs {
                m.insert(e.to_string(), json!(0));
            }
            state.insert("bucket".into(), Value::Object(m));
        }
    }
    json!({ "state": state })
}

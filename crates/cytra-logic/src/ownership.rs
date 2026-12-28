//! Acquiring a cell: what to write into own.json, and what the new owner
//! owes before it may serve.
//!
//! Spec: `Acquire` and `Settle` in specs/CellPersistence.tla and
//! specs/FleetDurability.tla.

use crate::fleet::Peer;
use crate::{Epoch, Me, Mutations, Own, Owed};

/// What a node does with the ownership record it just read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Acquire {
    /// Another node owns the cell and its lease is live: forward to it.
    Remote,
    /// No record exists, but LTX objects do: the record was lost (a lifecycle
    /// rule, an operator). Starting at epoch 1 would serve an empty database,
    /// so refuse.
    RecordLost,
    /// Create the record (no record and no data).
    Create(Own),
    /// Compare-and-swap the record to this value.
    Swap(Own),
}

/// Decide the acquire step.
///
/// Every acquire advances the epoch, so an epoch never has two writers (the
/// CAS makes the advance exclusive). An activation does not acquire when the
/// record is already its own and unsettled (an earlier attempt of the same
/// incarnation acquired it): [`crate::protocol::activate`] resumes it
/// instead (`Resume`), since nothing is written in an unsettled epoch. The new record carries every
/// recovery the previous record still owed, plus the previous epoch itself
/// when it named followers: until those fragments are in the bucket, a later
/// takeover must still find them (the recovery gate). Followers for the new
/// epoch are named only after recovery, by [`settle`].
pub fn acquire(current: Option<&Own>, me: &Me, owner_live: bool, any_data: bool, m: Mutations) -> Acquire {
    let Some(cur) = current else {
        return if any_data {
            Acquire::RecordLost
        } else {
            Acquire::Create(Own {
                node: me.node.clone(),
                session: me.session.clone(),
                epoch: 1,
                ..Default::default()
            })
        };
    };
    let ours = cur.node == me.node && cur.session == me.session;
    if !cur.released() && !ours && owner_live {
        return Acquire::Remote;
    }
    Acquire::Swap(Own {
        node: me.node.clone(),
        session: me.session.clone(),
        epoch: cur.epoch + 1,
        recs: owed_after(cur, m),
        ..Default::default()
    })
}

/// The recoveries a takeover of `cur` owes.
pub fn owed_after(cur: &Own, m: Mutations) -> Vec<Owed> {
    let prev = (!cur.fol.is_empty()).then(|| Owed {
        epoch: cur.epoch,
        fol: cur.fol.clone(),
        disks: cur.disks.clone(),
    });
    let mut recs: Vec<Owed> = if m.drop_owed { vec![] } else { cur.recs.clone() };
    recs.extend(prev);
    recs.sort();
    recs.dedup();
    recs
}

/// After every owed recovery is in the bucket: clear `recs` and name this
/// epoch's followers. Written by CAS on the record this node acquired.
pub fn settle(acquired: &Own, followers: &[Peer], m: Mutations) -> Own {
    Own {
        recs: vec![],
        ..with_followers(acquired, followers, m)
    }
}

/// `own` naming these followers, each with its disk.
pub fn with_followers(own: &Own, followers: &[Peer], m: Mutations) -> Own {
    let disk = |p: &Peer| Some((p.node.clone(), p.disk.clone()?));
    Own {
        fol: followers.iter().map(|p| p.node.clone()).collect(),
        disks: if m.forget_disks { Default::default() } else { followers.iter().filter_map(disk).collect() },
        ..own.clone()
    }
}

/// Idle eviction writes this (by CAS): no owner, same epoch, no followers.
/// The release happens only once every frame is in the bucket, so nothing is
/// owed.
pub fn released(acquired: &Own) -> Own {
    Own {
        node: String::new(),
        session: String::new(),
        epoch: acquired.epoch,
        ..Default::default()
    }
}

/// The epoch a fresh acquire of `cur` would take.
pub fn next_epoch(cur: Option<&Own>) -> Epoch {
    cur.map_or(1, |c| c.epoch + 1)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn me(n: &str) -> Me {
        Me {
            node: n.into(),
            session: format!("{n}-s"),
        }
    }

    fn disk(n: &str) -> crate::Disks {
        [(n.to_string(), format!("{n}-disk"))].into()
    }

    fn owed(epoch: Epoch, n: &str) -> Owed {
        Owed { epoch, fol: vec![n.into()], disks: disk(n) }
    }

    #[test]
    fn followers_are_named_with_their_disks() {
        let peers = [Peer { node: "b".into(), disk: Some("b1".into()) }, Peer { node: "c".into(), disk: None }];
        let own = settle(&Own { epoch: 3, recs: vec![owed(2, "a")], ..Default::default() }, &peers, Mutations::default());
        assert!(own.recs.is_empty());
        assert_eq!(own.fol, ["b", "c"]);
        assert_eq!([own.follower("b"), own.follower("c")], peers);
    }

    #[test]
    fn create_refuses_lost_record() {
        assert_eq!(acquire(None, &me("a"), false, true, Mutations::default()), Acquire::RecordLost);
        assert!(matches!(acquire(None, &me("a"), false, false, Mutations::default()), Acquire::Create(o) if o.epoch == 1));
    }

    #[test]
    fn live_owner_is_remote_dead_owner_is_taken_over() {
        let cur = Own {
            node: "b".into(),
            session: "b-s".into(),
            epoch: 4,
            fol: vec!["c".into()],
            disks: disk("c"),
            recs: vec![owed(2, "a")],
        };
        assert_eq!(acquire(Some(&cur), &me("a"), true, true, Mutations::default()), Acquire::Remote);
        let Acquire::Swap(new) = acquire(Some(&cur), &me("a"), false, true, Mutations::default()) else { panic!() };
        assert_eq!(new.epoch, 5);
        assert!(new.fol.is_empty());
        assert!(new.disks.is_empty());
        assert_eq!(new.recs, vec![owed(2, "a"), owed(4, "c")], "each owed epoch keeps the disks it was named with");
    }

    #[test]
    fn acquiring_an_own_record_still_advances_the_epoch() {
        // acquire() always advances; resuming an unsettled own record is
        // activate()'s decision, before it asks.
        let cur = Own {
            node: "a".into(),
            session: "a-s".into(),
            epoch: 1,
            ..Default::default()
        };
        // Our own record (a fenced cell of ours): still a new epoch.
        assert!(matches!(acquire(Some(&cur), &me("a"), true, true, Mutations::default()), Acquire::Swap(o) if o.epoch == 2));
    }

    #[test]
    fn records_without_fleet_fields_still_parse() {
        let o: Own = serde_json::from_str(r#"{"node":"a","session":"s","epoch":3}"#).unwrap();
        assert_eq!(o.epoch, 3);
        assert!(o.fol.is_empty() && o.recs.is_empty());
        // Written before followers had disk identities.
        let o: Own = serde_json::from_str(r#"{"node":"a","epoch":3,"fol":["b"],"recs":[{"epoch":2,"fol":["c"]}]}"#).unwrap();
        assert_eq!(o.follower("b").disk, None);
        assert!(o.recs[0].disks.is_empty());
    }
}

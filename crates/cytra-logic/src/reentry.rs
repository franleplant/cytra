//! Re-entrant calls: actor A calls B, and B calls back into A while A's
//! event is still running.
//!
//! Cloudflare's input gate lets other events into an object while it awaits
//! an outbound request; the output gate holds that request until the
//! object's earlier writes are durable. cytra follows both:
//!
//! - every outbound call from an actor event is an output point: the writes
//!   made so far commit and are made durable before the call leaves;
//! - a call that arrives for an actor whose event is waiting on such a call,
//!   from inside that same call chain, runs right away as its own event (its
//!   own transaction), on a second instance of the actor;
//! - when the outer event resumes, it continues in a new transaction.
//!
//! What differs from Cloudflare: the second instance does not share the
//! first one's in-memory fields (component instances cannot be re-entered),
//! only the database. Calls from outside the chain wait for the running
//! event, as before.

/// How deep a chain may re-enter the same actor.
pub const MAX_REENTRY_DEPTH: usize = 4;
/// Longest call chain, re-entrant or not.
pub const MAX_CHAIN: usize = 32;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Admit {
    /// Queue behind the actor's current event (if any).
    Normal,
    /// Run now, inside the waiting event's call, on a re-entrant instance.
    Reentrant { depth: usize },
    /// The chain is too long or re-enters too deeply: fail the call.
    Refuse(String),
}

/// Decide how a call to `target` with the caller's `chain` (outermost
/// first) is admitted.
pub fn admit(chain: &[String], target: &str) -> Admit {
    if chain.len() >= MAX_CHAIN {
        return Admit::Refuse(format!("call chain longer than {MAX_CHAIN}"));
    }
    let depth = chain.iter().filter(|c| c.as_str() == target).count();
    match depth {
        0 => Admit::Normal,
        d if d > MAX_REENTRY_DEPTH => Admit::Refuse(format!(
            "re-entrant call into {target} nested more than {MAX_REENTRY_DEPTH} deep"
        )),
        d => Admit::Reentrant { depth: d },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn admission() {
        let c = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        assert_eq!(admit(&c(&["a", "b"]), "c"), Admit::Normal);
        assert_eq!(admit(&c(&["a", "b"]), "a"), Admit::Reentrant { depth: 1 });
        assert!(matches!(admit(&c(&["a", "a", "a", "a", "a"]), "a"), Admit::Refuse(_)));
        assert!(matches!(admit(&vec!["x".to_string(); MAX_CHAIN], "y"), Admit::Refuse(_)));
    }
}

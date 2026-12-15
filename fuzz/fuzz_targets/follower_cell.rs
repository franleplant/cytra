//! A follower's seal rules under arbitrary appends and seals: nothing is
//! accepted at or below a seal, a sealed fragment never changes, and an
//! accepted fragment is contiguous from its base.
#![no_main]
use arbitrary::Arbitrary;
use libfuzzer_sys::fuzz_target;
use cytra_logic::fleet::{FollowerCell, Refusal};
use std::collections::BTreeMap;

#[derive(Arbitrary, Debug)]
enum Op {
    Append { epoch: u8, owner: u8, base: u8, txid: u8 },
    Seal { epoch: u8 },
    Forget { through: u8 },
}

fuzz_target!(|ops: Vec<Op>| {
    let mut f = FollowerCell::default();
    let mut sealed_answer: BTreeMap<u64, Option<cytra_logic::fleet::Fragment>> = BTreeMap::new();
    for op in ops {
        match op {
            Op::Append { epoch, owner, base, txid } => {
                let (e, b, t) = (epoch as u64 % 6, base as u64 % 8, txid as u64 % 16);
                let o = (owner % 2) as u64;
                // A fragment of another owner restarts: compare with nothing.
                let before = f.fragments.get(&e).copied().filter(|_| f.owners.get(&e) == Some(&o));
                match f.accept(e, o, b, t) {
                    Ok(a) => {
                        assert!(e > f.sealed_to, "accepted at or below the seal");
                        let frag = f.fragments[&e];
                        assert_eq!(frag.end, a.end);
                        if a.appended {
                            assert_eq!(frag.end, t);
                            assert_eq!(frag.end, before.map_or(frag.base, |p| p.end) + 1, "not contiguous");
                        } else {
                            assert_eq!(Some(frag), before.or(Some(frag)));
                        }
                    }
                    Err(Refusal::Sealed { sealed_to }) => assert!(e <= sealed_to),
                    Err(Refusal::Gap { end }) => assert!(t > end + 1),
                }
            }
            Op::Seal { epoch } => {
                let e = epoch as u64 % 6;
                let got = f.seal(e);
                // Every later seal of the same epoch answers the same.
                let first = *sealed_answer.entry(e).or_insert(got);
                assert_eq!(first, got, "a sealed fragment changed");
            }
            Op::Forget { through } => {
                // The bucket covers these epochs: their fragments are gone,
                // and a later seal of them legitimately reports nothing.
                let t = through as u64 % 6;
                f.forget_through(t);
                sealed_answer.retain(|e, _| *e > t);
            }
        }
    }
});

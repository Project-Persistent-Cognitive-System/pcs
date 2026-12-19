//! Defeasible attributions, never registry entries or information-flow grants.

use std::sync::Arc;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{Agency, HORIZON_MS};
use crate::{
    clock::UnixMs,
    schema::EntityId,
    security::{ArenaKey, ConfidentialityScope},
};

/// Host-selected native external utterance. No display text, aliases or account numbers.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Witness {
    pub arena: ArenaKey,
    pub actor: EntityId,
    pub event: Uuid,
    pub at: UnixMs,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IdentityEvidence {
    pub pair: [Witness; 2],
    pub same: bool,
}

impl Witness {
    fn belongs_to(&self, other: &Self) -> bool {
        self.arena == other.arena && self.actor == other.actor
    }

    fn recent(&self, now: UnixMs) -> bool {
        (0..HORIZON_MS).contains(&now.0.saturating_sub(self.at.0))
    }
}

impl IdentityEvidence {
    fn fresh(&self, now: UnixMs) -> bool {
        self.pair.iter().all(|w| w.recent(now))
    }

    fn concerns(&self, a: &Witness, b: &Witness) -> bool {
        let [x, y] = &self.pair;
        (x.belongs_to(a) && y.belongs_to(b)) || (x.belongs_to(b) && y.belongs_to(a))
    }
}

impl Agency {
    /// Only the private observer can compare separate places. No transitive
    /// closure, automatic binding or credit for re-reading a shared source.
    pub fn consider_identity(
        &mut self,
        evidence: &IdentityEvidence,
        clearance: &ConfidentialityScope,
        now: UnixMs,
    ) -> bool {
        let [a, b] = &evidence.pair;
        if *clearance != ConfidentialityScope::PrincipalPrivate
            || a.arena == b.arena
            || a.actor == b.actor
            || a.event == b.event
            || !evidence.fresh(now)
            || self.identities.iter().any(|old| {
                // An explicit correction can contradict a previous observation
                // about the same other speaker. Reinterpreting exactly the
                // same two events is never another independent observation.
                let overlap = old
                    .pair
                    .iter()
                    .filter(|w| w.event == a.event || w.event == b.event)
                    .count();
                old.fresh(now)
                    && old.concerns(a, b)
                    && (overlap == 2 || (old.same == evidence.same && overlap > 0))
            })
        {
            return false;
        }
        let ledger = Arc::make_mut(&mut self.identities);
        ledger.retain(|e| e.fresh(now));
        while ledger.len() >= 128 {
            ledger.pop_front();
        }
        ledger.push_back(evidence.clone());
        true
    }

    /// Both parties must already be in the visible native view. Only return a
    /// qualitative, revisable judgement. A repeated statement is not a vote.
    pub fn identity_signals(
        &self,
        a: &Witness,
        b: &Witness,
        clearance: &ConfidentialityScope,
        now: UnixMs,
    ) -> (bool, bool) {
        if *clearance != ConfidentialityScope::PrincipalPrivate {
            return (false, false);
        }
        let mut signs = (false, false);
        for e in self
            .identities
            .iter()
            .filter(|e| e.fresh(now) && e.concerns(a, b))
        {
            if e.same {
                signs.0 = true;
            } else {
                signs.1 = true;
            }
        }
        signs
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn witness(name: &str) -> Witness {
        Witness {
            arena: name.into(),
            actor: name.into(),
            event: Uuid::now_v7(),
            at: UnixMs(1),
        }
    }

    #[test]
    fn source_bound_private_evidence_survives_checkpoint_without_strengthening(
    ) -> Result<(), serde_json::Error> {
        let private = ConfidentialityScope::PrincipalPrivate;
        let public = ConfidentialityScope::Public;
        let mut state = Agency::default();
        let now = UnixMs(7);
        let (a, b, c) = (witness("a"), witness("b"), witness("c"));
        let e = IdentityEvidence {
            pair: [a.clone(), b.clone()],
            same: true,
        };
        assert!(!state.consider_identity(&e, &public, now));
        assert!(state.consider_identity(&e, &private, now));
        let mut state: Agency = serde_json::from_slice(&serde_json::to_vec(&state)?)?;
        assert!(!state.consider_identity(&e, &private, now));
        assert!(!state.consider_identity(
            &IdentityEvidence {
                pair: [witness("b"), a.clone()],
                same: true
            },
            &private,
            now
        ));
        assert_eq!(state.identity_signals(&b, &a, &private, now), (true, false));
        assert!(!state.consider_identity(
            &IdentityEvidence {
                pair: [b.clone(), a.clone()],
                same: false
            },
            &private,
            now
        ));
        assert_eq!(state.identity_signals(&a, &b, &public, now), (false, false));
        assert!(state.consider_identity(
            &IdentityEvidence {
                pair: [b.clone(), c.clone()],
                same: true
            },
            &private,
            now
        ));
        assert_eq!(
            state.identity_signals(&a, &c, &private, now),
            (false, false)
        );
        assert!(state.consider_identity(
            &IdentityEvidence {
                pair: [witness("a"), b.clone()],
                same: false
            },
            &private,
            now
        ));
        assert_eq!(state.identity_signals(&a, &b, &private, now), (true, true));
        assert_eq!(
            state.identity_signals(&a, &b, &private, UnixMs(HORIZON_MS + 1)),
            (false, false)
        );
        Ok(())
    }
}

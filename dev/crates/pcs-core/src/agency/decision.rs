//! Observations of arbitration and state transitions, never inputs to arbitration.
use super::{Cue, Deliberation};
use crate::{schema::TemporalGoal, security::ArenaKey};
use serde::Serialize;
use uuid::Uuid;

/// This type alone may enter telemetry. All fields except the arena are finite
/// categories, counters or host-minted identities. Never accept free text here.
#[derive(Clone, Debug, Serialize)]
pub struct Decision {
    pub arena_key: ArenaKey,
    pub trigger_seq: u64,
    pub wave_id: Option<Uuid>,
    pub source: Source,
    pub disposition: Disposition,
    pub concern_id: Option<Uuid>,
    pub concern_revision: Option<u64>,
    pub goal_id: Option<Uuid>,
    pub goal_revision: Option<u64>,
    pub proposed: bool,
    pub action_count: usize,
    pub reflection_recorded: bool,
    pub capacity_limited: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub other_goal: Option<OtherGoal>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub competition: Option<Competition>,
}

/// An ordinary planning wave may revisit one goal while modifying a different
/// one. Do not replace the identity of the cue with the secondary effect.
#[derive(Clone, Debug, Serialize)]
pub struct OtherGoal {
    pub id: Uuid,
    pub revision: u64,
    pub disposition: Disposition,
}

/// Net values use the arbiter's own units. Waiting at zero is always feasible.
#[derive(Clone, Copy, Debug, Serialize)]
pub struct Competition {
    pub value: f64,
    pub alternative: f64,
    pub candidates: usize,
    pub effort: f64,
    pub switching: f64,
}

#[derive(Clone, Copy, Debug, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Source {
    Observation,
    Drive,
    Concern,
    Goal,
}

#[derive(Clone, Copy, Debug, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Disposition {
    Offered,
    Recorded,
    Declined,
    Adopted,
    Merged,
    Revisited,
    Released,
    Unapplied,
    NoDecision,
    Stale,
}

/// Only in the current private snapshot. Never feed this back into a prompt,
/// a durable checkpoint, a plugin projection or an event.
#[derive(Clone, Debug, Serialize)]
pub struct DecisionNote {
    #[serde(skip)]
    pub(super) at: crate::clock::UnixMs,
    pub wave_id: Uuid,
    pub arena_key: ArenaKey,
    pub topic: String,
    pub note: String,
}

impl Decision {
    pub fn new(arena: &ArenaKey, seq: u64, cue: Option<Cue>, goals: &[TemporalGoal]) -> Self {
        let mut record = Self {
            arena_key: arena.clone(),
            trigger_seq: seq,
            wave_id: None,
            source: Source::Observation,
            disposition: Disposition::Offered,
            concern_id: None,
            concern_revision: None,
            goal_id: None,
            goal_revision: None,
            proposed: false,
            action_count: 0,
            reflection_recorded: false,
            capacity_limited: false,
            other_goal: None,
            competition: None,
        };
        match cue {
            Some(Cue::Concern(id, revision)) => {
                record.source = Source::Concern;
                record.concern_id = Some(id);
                record.concern_revision = Some(revision);
            }
            Some(Cue::Goal(id, revision)) => {
                record.source = Source::Goal;
                record.goal_id = Some(id);
                record.goal_revision = Some(revision);
                record.concern_id = goals
                    .iter()
                    .find(|g| {
                        g.progress.id == id
                            && g.progress.revision == revision
                            && g.progress.arena.as_ref() == Some(arena)
                    })
                    .and_then(|g| g.progress.purpose.as_ref())
                    .map(|p| p.concern);
            }
            Some(Cue::Drive(_)) => record.source = Source::Drive,
            None => {}
        }
        record
    }

    pub fn broadcast(&mut self, wave: Uuid, actions: usize, thought: Option<&Deliberation>) {
        self.wave_id = Some(wave);
        self.action_count = actions;
        self.proposed = thought.is_some_and(|d| d.reflection.pursue.is_some());
        self.disposition = if thought.is_some() {
            Disposition::Unapplied
        } else if self.source == Source::Goal {
            Disposition::Revisited
        } else {
            Disposition::NoDecision
        };
    }

    pub(super) fn goal(&mut self, goal: &TemporalGoal, effect: Disposition) {
        if self.source == Source::Goal && self.goal_id != Some(goal.progress.id) {
            self.disposition = Disposition::Revisited;
            self.other_goal = Some(OtherGoal {
                id: goal.progress.id,
                revision: goal.progress.revision,
                disposition: effect,
            });
            return;
        }
        self.disposition = effect;
        self.goal_id = Some(goal.progress.id);
        self.goal_revision = Some(goal.progress.revision);
    }
}

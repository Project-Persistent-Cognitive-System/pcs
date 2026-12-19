//! Bounded, scoped working memory for a subject's current concerns.
//!
//! A proposal is an interpretation. Only the signer can attach an observation
//! identity. Remembering the interpretation again is not another observation.
use std::{collections::VecDeque, sync::Arc};

use serde::{Deserialize, Serialize};
use uuid::Uuid;

mod decision;
mod identity;
pub use decision::{Competition, Decision, DecisionNote, Disposition, Source};
pub use identity::{IdentityEvidence, Witness};

use crate::{
    clock::UnixMs,
    schema::{GoalChange, GoalEvidence, GoalProgress, GoalStatus, TemporalGoal},
    security::{ArenaKey, SecurityLabel},
};

const TOPICS: usize = 32;
const SAMPLES: usize = 32;
const ACTIVE: usize = 8;
const DAY: i64 = 86_400_000;
pub const HORIZON_MS: i64 = 30 * DAY;
const HALF_LIFE_MS: i64 = 7 * DAY;

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Need {
    Energy,
    Certainty,
    Competence,
    Affiliation,
}

impl Need {
    pub fn index(self) -> usize {
        match self {
            Self::Energy => 0,
            Self::Certainty => 1,
            Self::Competence => 2,
            Self::Affiliation => 3,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Inclination {
    Approach,
    Avoid,
    #[default]
    Open,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Reflection {
    pub topic: String,
    pub note: String,
    pub need: Need,
    #[serde(default)]
    pub lean: Inclination,
    #[serde(default)]
    pub pursue: Option<String>,
    #[serde(default)]
    pub until: Option<String>,
    #[serde(default)]
    pub revisit_seconds: Option<u32>,
    #[serde(default)]
    pub release: Option<Release>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Release {
    pub goal: Uuid,
    pub revision: u64,
}

fn phrase(s: &str, bound: usize) -> Option<String> {
    let compact = s.split_whitespace().collect::<Vec<_>>().join(" ");
    (!compact.is_empty() && compact.chars().count() <= bound && !compact.contains(char::is_control))
        .then_some(compact)
}

impl Reflection {
    /// Reject the optional update independently of any valid, signed actions.
    pub fn checked(mut self) -> Option<Self> {
        self.topic = phrase(&self.topic, 48)?.to_lowercase();
        self.note = phrase(&self.note, 240)?;
        match (self.pursue.as_mut(), self.until.as_mut()) {
            (Some(aim), Some(until)) if self.release.is_none() => {
                *aim = phrase(aim, 160)?;
                *until = phrase(until, 160)?;
                if self
                    .revisit_seconds
                    .is_some_and(|s| !(1..=2_592_000).contains(&s))
                {
                    return None;
                }
            }
            (None, None) if self.revisit_seconds.is_none() => {}
            _ => return None,
        }
        Some(self)
    }
}

/// Issuer-provided binding. Not deserializable from planner or plugin output.
#[derive(Clone, Debug)]
pub struct Deliberation {
    pub reflection: Reflection,
    pub observation: Option<Uuid>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Purpose {
    pub concern: Uuid,
    pub topic: String,
    pub until: String,
    pub adopted_wave: Uuid,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Sample {
    pub id: Uuid,
    pub at: UnixMs,
    pub inclination: Inclination,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ResultSample {
    pub id: Uuid,
    pub goal: Uuid,
    pub at: UnixMs,
    pub achieved: bool,
}

/// One symmetric prior, distinct observations and decay constants.
pub(crate) fn estimate(
    samples: impl Iterator<Item = (UnixMs, bool)>,
    now: UnixMs,
    horizon: i64,
    half_life: i64,
) -> f64 {
    let mut sum = 0.;
    let mut mass = 2.;
    for (at, positive) in samples {
        let age = now.0.saturating_sub(at.0).max(0);
        if age >= horizon {
            continue;
        }
        let weight = (-(age as f64) / half_life as f64).exp2();
        sum += if positive { weight } else { -weight };
        mass += weight;
    }
    sum / mass
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Concern {
    pub id: Uuid,
    pub arena: ArenaKey,
    pub label: SecurityLabel,
    pub topic: String,
    pub note: String,
    pub need: Need,
    pub wave: Uuid,
    pub contact: Option<Arc<str>>,
    pub updated: UnixMs,
    pub revision: u64,
    pub reviewed: u64,
    pub samples: VecDeque<Sample>,
    #[serde(default)]
    pub results: VecDeque<ResultSample>,
}

impl Concern {
    /// Shrink sparse and stale evidence toward indifference. A clock rollback
    /// cannot make a sample more influential than it was at acquisition.
    pub fn preference(&self, now: UnixMs) -> f64 {
        estimate(
            self.samples.iter().filter_map(|s| match s.inclination {
                Inclination::Approach => Some((s.at, true)),
                Inclination::Avoid => Some((s.at, false)),
                Inclination::Open => None,
            }),
            now,
            HORIZON_MS,
            HALF_LIFE_MS,
        )
    }

    /// Unobserved outcomes are neutral. Accomplishing an unwelcome
    /// obligation never turns it into a source of pleasure.
    pub fn prospects(&self, now: UnixMs) -> f64 {
        0.5 * (1.
            + estimate(
                self.results.iter().map(|s| (s.at, s.achieved)),
                now,
                HORIZON_MS,
                HALF_LIFE_MS,
            ))
    }

    fn record(&mut self, sample: Sample) {
        if self.samples.len() >= SAMPLES {
            self.samples.pop_front();
        }
        self.samples.push_back(sample);
    }

    pub fn visible(&self, arena: &ArenaKey, label: &SecurityLabel, now: UnixMs) -> bool {
        self.arena == *arena
            && self.label == *label
            && now.0.saturating_sub(self.updated.0) < HORIZON_MS
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct Agency {
    #[serde(skip)]
    recent_decisions: Arc<VecDeque<DecisionNote>>,
    identities: Arc<VecDeque<IdentityEvidence>>,
    pub practice: Arc<crate::practice::Practice>,
    pub concerns: VecDeque<Arc<Concern>>,
    /// Replaying old work after a restart cannot mint fresh evidence.
    observations: Vec<Sources>,
    reviews: VecDeque<Review>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Cue {
    Drive(u8),
    Goal(Uuid, u64),
    Concern(Uuid, u64),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Sources {
    arena: ArenaKey,
    label: SecurityLabel,
    ids: Arc<VecDeque<Uuid>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Review {
    arena: ArenaKey,
    label: SecurityLabel,
    cue: Cue,
    attempts: u8,
    settled: bool,
}

pub struct Encounter<'a> {
    pub arena: &'a ArenaKey,
    pub label: &'a SecurityLabel,
    pub wave: Uuid,
    pub now: UnixMs,
    /// Only an actual, pending drive or evidence-backed opportunity may
    /// originate a new intention without an external observation.
    pub may_initiate: bool,
    /// Whether this deliberation also issued a concrete step.
    pub acted: bool,
    pub sender: Option<&'a str>,
}

impl Agency {
    pub fn recent_decisions(&self, now: UnixMs) -> impl Iterator<Item = &DecisionNote> {
        self.recent_decisions
            .iter()
            .filter(move |note| now.0.saturating_sub(note.at.0) < HORIZON_MS)
    }

    /// Reservation is separate from settlement. A silent gate or failed plan
    /// gets one bounded retry. Only an actual broadcast records consideration.
    pub fn eligible(&self, arena: &ArenaKey, label: &SecurityLabel, cue: Cue) -> bool {
        !self.reviews.iter().any(|r| {
            &r.arena == arena
                && &r.label == label
                && (r.cue == cue
                    || matches!((r.cue, cue), (Cue::Drive(old), Cue::Drive(new)) if old>=new))
                && (r.settled || r.attempts >= 2)
        })
    }

    pub fn reserve(&mut self, arena: &ArenaKey, label: &SecurityLabel, cue: Cue) {
        if let Some(r) = self
            .reviews
            .iter_mut()
            .find(|r| &r.arena == arena && &r.label == label && r.cue == cue)
        {
            r.attempts = r.attempts.saturating_add(1);
            return;
        }
        self.reviews.retain(|r| {
            &r.arena != arena
                || &r.label != label
                || !match (r.cue, cue) {
                    (Cue::Drive(_), Cue::Drive(_)) => true,
                    (Cue::Goal(a, _), Cue::Goal(b, _))
                    | (Cue::Concern(a, _), Cue::Concern(b, _)) => a == b,
                    _ => false,
                }
        });
        if self
            .reviews
            .iter()
            .filter(|r| &r.arena == arena && &r.label == label)
            .count()
            > TOPICS * 2
        {
            if let Some(i) = self.reviews.iter().position(|r| {
                &r.arena == arena && &r.label == label && !matches!(r.cue, Cue::Drive(_))
            }) {
                self.reviews.remove(i);
            }
        }
        self.reviews.push_back(Review {
            arena: arena.clone(),
            label: label.clone(),
            cue,
            attempts: 1,
            settled: false,
        });
    }

    pub fn has_drive(&self, arena: &ArenaKey, label: &SecurityLabel) -> bool {
        self.reviews
            .iter()
            .any(|r| &r.arena == arena && &r.label == label && matches!(r.cue, Cue::Drive(_)))
    }

    pub fn reset_drive(&mut self, arena: &ArenaKey, label: &SecurityLabel) {
        self.reviews
            .retain(|r| &r.arena != arena || &r.label != label || !matches!(r.cue, Cue::Drive(_)));
    }

    pub fn settle(&mut self, arena: &ArenaKey, label: &SecurityLabel, cue: Cue) -> bool {
        let Some(r) = self
            .reviews
            .iter_mut()
            .find(|r| &r.arena == arena && &r.label == label && r.cue == cue && !r.settled)
        else {
            return false;
        };
        if let Cue::Concern(id, revision) = cue {
            let Some(c) = self.concerns.iter_mut().find(|c| {
                c.id == id && c.revision == revision && &c.arena == arena && &c.label == label
            }) else {
                return false;
            };
            Arc::make_mut(c).reviewed = revision;
        }
        r.settled = true;
        true
    }

    /// Adjudicate a single optional reflection against the *current* snapshot.
    /// The caller is the mind writer. No task, credential, or factual proof
    /// can be constructed from a reflection.
    pub fn consider(
        &mut self,
        event: Encounter<'_>,
        decision: &Deliberation,
        goals: &mut Vec<TemporalGoal>,
    ) -> bool {
        self.adjudicate(event, decision, goals, None)
    }

    /// The receipt is write-only with respect to the decision. Install the
    /// note only for validated, applied reflections, never for a stale wave.
    pub fn adjudicate(
        &mut self,
        event: Encounter<'_>,
        decision: &Deliberation,
        goals: &mut Vec<TemporalGoal>,
        mut receipt: Option<&mut Decision>,
    ) -> bool {
        let r = &decision.reflection;
        let Encounter {
            arena,
            label,
            wave,
            now,
            may_initiate,
            acted,
            sender,
        } = event;
        let observation = decision.observation;
        if wave.is_nil()
            || observation.is_some_and(|id| {
                id.is_nil()
                    || self.observations.iter().any(|src| {
                        &src.arena == arena && &src.label == label && src.ids.contains(&id)
                    })
                    || self.concerns.iter().any(|c| {
                        &c.arena == arena
                            && &c.label == label
                            && c.samples.iter().any(|s| s.id == id)
                    })
            })
        {
            return false;
        }
        let position = self
            .concerns
            .iter()
            .position(|c| &c.arena == arena && &c.label == label && c.topic == r.topic);
        if position.is_none() && observation.is_none() && !may_initiate {
            return false;
        }
        if let Some(i) = position {
            let c = &self.concerns[i];
            if c.wave == wave || c.updated > now {
                return false;
            }
        }
        if let Some(release) = &r.release {
            let Some(goal) = goals.iter_mut().find(|g| {
                let p = &g.progress;
                p.id == release.goal
                    && p.revision == release.revision
                    && p.revision < u64::MAX
                    && p.arena.as_ref() == Some(arena)
                    && &g.origin_label == label
                    && !p.status.terminal()
                    && p.purpose.as_ref().is_some_and(|a| a.topic == r.topic)
            }) else {
                return false;
            };
            let p = &mut goal.progress;
            p.status = GoalStatus::Revoked;
            p.revision += 1;
            p.retry_after = None;
            p.previous = None;
            p.evidence = None;
            if let Some(trace) = receipt.as_deref_mut() {
                trace.goal(goal, Disposition::Released);
            }
        }
        if let Some(id) = observation {
            if let Some(src) = self
                .observations
                .iter_mut()
                .find(|src| &src.arena == arena && &src.label == label)
            {
                let ids = Arc::make_mut(&mut src.ids);
                if ids.len() >= TOPICS * SAMPLES {
                    ids.pop_front();
                }
                ids.push_back(id);
            } else {
                self.observations.push(Sources {
                    arena: arena.clone(),
                    label: label.clone(),
                    ids: Arc::new(VecDeque::from([id])),
                });
            }
        }
        let mut record = position
            .and_then(|i| self.concerns.remove(i))
            .unwrap_or_else(|| {
                Arc::new(Concern {
                    id: Uuid::now_v7(),
                    arena: arena.clone(),
                    label: label.clone(),
                    topic: r.topic.clone(),
                    note: String::new(),
                    need: r.need,
                    wave,
                    contact: None,
                    updated: now,
                    revision: 0,
                    reviewed: 0,
                    samples: VecDeque::new(),
                    results: VecDeque::new(),
                })
            });
        let concern = Arc::make_mut(&mut record);
        concern.wave = wave;
        // A later judgment about the same observation is not a replacement
        // observation. Preserve its interpretation for future comparison.
        // Purely endogenous topics have no independent account to preserve.
        if observation.is_some() || concern.samples.is_empty() {
            concern.note.clone_from(&r.note);
        }
        if let Some(id) = observation {
            concern.contact = sender
                .filter(|s| r.need == Need::Affiliation && !s.is_empty() && s.len() <= 256)
                .map(Arc::from);
            concern.need = r.need;
            concern.updated = now;
            concern.revision = concern.revision.saturating_add(1);
            concern.record(Sample {
                id,
                at: now,
                inclination: r.lean,
            });
        }
        if r.release.is_some() {
            concern.reviewed = concern.revision;
        }
        if let Some(trace) = receipt.as_deref_mut() {
            trace.reflection_recorded = true;
            if matches!(trace.source, Source::Observation | Source::Drive)
                || trace.concern_id == Some(concern.id)
            {
                trace.concern_id = Some(concern.id);
                trace.concern_revision = Some(concern.revision);
            }
            if r.pursue.is_none() && r.release.is_none() {
                trace.disposition = match trace.source {
                    Source::Concern if may_initiate => Disposition::Declined,
                    Source::Goal => Disposition::Revisited,
                    _ => Disposition::Recorded,
                };
            }
        }
        if let (Some(aim), Some(until)) = (&r.pursue, &r.until) {
            let active = goals.iter().filter(|g| {
                !g.progress.status.terminal()
                    && g.progress.arena.as_ref() == Some(arena)
                    && &g.origin_label == label
            });
            let duplicate = active.clone().find(|g| {
                g.description == *aim
                    || g.progress
                        .purpose
                        .as_ref()
                        .is_some_and(|p| p.topic == r.topic)
            });
            if let Some(existing) = duplicate {
                if let Some(trace) = receipt.as_deref_mut() {
                    trace.goal(existing, Disposition::Merged);
                }
            } else if (may_initiate || observation.is_some())
                && active.filter(|g| g.progress.purpose.is_some()).count() < ACTIVE
            {
                let retry_after = r
                    .revisit_seconds
                    .map(|s| UnixMs(now.0.saturating_add(i64::from(s) * 1000)));
                let mut goal = TemporalGoal {
                    progress: GoalProgress {
                        arena: Some(arena.clone()),
                        purpose: Some(Purpose {
                            concern: concern.id,
                            topic: r.topic.clone(),
                            until: until.clone(),
                            adopted_wave: wave,
                        }),
                        status: if retry_after.is_some() {
                            GoalStatus::Waiting
                        } else {
                            GoalStatus::Active
                        },
                        // A self-chosen aim with no further evidence eventually
                        // frees its slot. External commitments keep their own terms.
                        expires: Some(UnixMs(
                            retry_after.unwrap_or(now).0.saturating_add(HORIZON_MS),
                        )),
                        retry_after,
                        ..Default::default()
                    },
                    description: aim.clone(),
                    origin_label: label.clone(),
                    target_entity_id: None,
                    due_unix_ms: None,
                };
                goal.initialize(now);
                // A chosen step already used this decision opportunity. This is
                // neither completion nor credit. An explicit later review, new
                // evidence or another deliberation can reopen the intention.
                if acted && retry_after.is_none() {
                    goal.progress.considered = goal.progress.revision;
                }
                let scoped = |g: &&TemporalGoal| {
                    g.progress.purpose.is_some()
                        && g.progress.arena.as_ref() == Some(arena)
                        && &g.origin_label == label
                };
                if goals.iter().filter(scoped).count() >= TOPICS {
                    if let Some(i) = goals
                        .iter()
                        .position(|g| scoped(&g) && g.progress.status.terminal())
                    {
                        goals.remove(i);
                    }
                }
                if let Some(trace) = receipt {
                    trace.goal(&goal, Disposition::Adopted);
                }
                goals.push(goal);
                concern.reviewed = concern.revision;
            } else if let Some(trace) = receipt {
                trace.capacity_limited = may_initiate || observation.is_some();
            }
        }
        let notes = Arc::make_mut(&mut self.recent_decisions);
        if notes.len() >= TOPICS {
            notes.pop_front();
        }
        notes.push_back(DecisionNote {
            at: now,
            wave_id: wave,
            arena_key: arena.clone(),
            topic: r.topic.clone(),
            note: r.note.clone(),
        });
        self.concerns.push_back(record);
        if self
            .concerns
            .iter()
            .filter(|c| &c.arena == arena && &c.label == label)
            .count()
            > TOPICS
        {
            if let Some(i) = self.concerns.iter().position(|c| {
                &c.arena == arena
                    && &c.label == label
                    && !goals.iter().any(|g| {
                        !g.progress.status.terminal()
                            && g.progress
                                .purpose
                                .as_ref()
                                .is_some_and(|p| p.concern == c.id)
                    })
            }) {
                self.concerns.remove(i);
            }
        }
        true
    }

    /// Scope is checked again here so an old proof cannot be used to
    /// withdraw an unrelated result, even when two goals share a topic.
    pub(crate) fn results_for(
        &mut self,
        purpose: &Purpose,
        e: &GoalEvidence,
    ) -> Option<&mut Arc<Concern>> {
        self.concerns
            .iter_mut()
            .find(|c| c.id == purpose.concern && c.arena == e.arena && c.label == e.label)
    }
}

impl Concern {
    /// Only the goal transaction can accept or withdraw a result.
    pub(crate) fn outcome(record: &mut Arc<Self>, e: &GoalEvidence) {
        let achieved = match e.result {
            GoalChange::Fulfilled => true,
            GoalChange::Setback => false,
            GoalChange::Retract(id) => {
                Arc::make_mut(record)
                    .results
                    .retain(|s| s.goal != e.goal || s.id != id);
                return;
            }
            _ => return,
        };
        let c = Arc::make_mut(record);
        if c.results.len() >= SAMPLES {
            c.results.pop_front();
        }
        c.results.push_back(ResultSample {
            id: e.id,
            at: e.at,
            goal: e.goal,
            achieved,
        });
    }
}

#[cfg(test)]
mod tests;

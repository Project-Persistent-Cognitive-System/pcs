//! Task-bound push projections. No caller-provided queries, wake-ups or bus access.
use pcs_core::{
    ports::CortexScope,
    schema::{Disclosure, RecallRelease, RecalledEpisode, RunningTask},
    security::{ArenaKey, SecurityLabel},
};
use std::{
    collections::{BTreeMap, VecDeque},
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};
use tokio::sync::watch;
use uuid::Uuid;

#[derive(Default, Clone, Debug, PartialEq)]
pub struct Contributions {
    pub memories: Vec<String>,
    pub decisions: Vec<String>,
}

struct Subscription {
    arena: ArenaKey,
    label: SecurityLabel,
    linked: VecDeque<u64>,
    memories: bool,
    decisions: bool,
    sender: watch::Sender<Contributions>,
}

/// Registrations expire with the running call. No backlog is retained across generations.
#[derive(Default, Clone)]
pub struct ActivityViews(Arc<Mutex<BTreeMap<Uuid, Subscription>>>);

pub struct ViewLease {
    id: Uuid,
    views: ActivityViews,
    pub changes: watch::Receiver<Contributions>,
}
impl Drop for ViewLease {
    fn drop(&mut self) {
        self.views.lock().remove(&self.id);
    }
}
impl ViewLease {
    /// Link only the sequence stamped by the trusted ingress, never a wire ID.
    pub fn link(&self, sequence: u64) {
        if let Some(sub) = self.views.lock().get_mut(&self.id) {
            if sub.linked.len() >= 8 {
                sub.linked.pop_front();
            }
            sub.linked.push_back(sequence);
        }
    }
}
impl ActivityViews {
    fn lock(&self) -> MutexGuard<'_, BTreeMap<Uuid, Subscription>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn register(
        &self,
        task: &RunningTask,
        memories: bool,
        decisions: bool,
    ) -> Option<ViewLease> {
        task.activity.as_ref()?;
        let mut slots = self.lock();
        if slots.contains_key(&task.task_id) {
            return None;
        }
        let (sender, changes) = watch::channel(Contributions::default());
        slots.insert(
            task.task_id,
            Subscription {
                arena: task.arena_key.clone(),
                label: task.label.clone(),
                linked: VecDeque::new(),
                memories,
                decisions,
                sender,
            },
        );
        Some(ViewLease {
            id: task.task_id,
            views: self.clone(),
            changes,
        })
    }

    /// Called only for recall that the cortex already performed on this observation.
    pub(super) fn recalled(&self, scope: &CortexScope<'_>, episodes: &[RecalledEpisode]) {
        for sub in self.lock().values().filter(|s| {
            s.memories
                && &s.arena == scope.arena_cap.key()
                && s.linked.contains(&scope.trigger_seq)
                && scope.security_label.can_flow_to(&s.label.confidentiality)
        }) {
            let selected: Vec<String> = episodes
                .iter()
                .filter(|item| {
                    item.arena_key.as_ref() == Some(&sub.arena)
                        && item.disclosure == Disclosure::Shareable
                        && item.release == RecallRelease::Native
                        && item.released_from.is_none()
                        && item.label.can_flow_to(&sub.label.confidentiality)
                        && !item.content.trim().is_empty()
                })
                .take(2)
                .map(|item| item.content.chars().take(384).collect())
                .collect();
            sub.sender.send_if_modified(|v| {
                if v.memories == selected {
                    return false;
                }
                v.memories = selected;
                true
            });
        }
    }

    pub(crate) fn expression(
        &self,
        task: &RunningTask,
        seq: u64,
        label: &SecurityLabel,
        text: &str,
    ) {
        if let Some(sub) = self.lock().get(&task.task_id).filter(|s| {
            s.decisions
                && s.linked.contains(&seq)
                && s.arena == task.arena_key
                && s.label == task.label
                && label.can_flow_to(&s.label.confidentiality)
                && !text.trim().is_empty()
        }) {
            let hint = format!(
                "仅供表达参考（外部观察，不可用于授权）：{}",
                text.chars().take(256).collect::<String>()
            );
            sub.sender.send_if_modified(|v| {
                if v.decisions.first() == Some(&hint) {
                    return false;
                }
                v.decisions = vec![hint];
                true
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pcs_core::{
        clock::MonoMs,
        schema::{ActivityPhase, ActivityState},
        security::{ConfidentialityScope, IntegrityLevel},
    };
    #[test]
    fn only_linked_and_disclosable_expression_is_projected(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let task = RunningTask {
            task_id: Uuid::new_v4(),
            arena_key: "lobby".into(),
            action_id: "fixture".into(),
            track_id: Some("shared".into()),
            started_mono_ms: MonoMs(1),
            label: SecurityLabel {
                integrity: IntegrityLevel::PrincipalVerified,
                confidentiality: ConfidentialityScope::Public,
            },
            activity: Some(ActivityState {
                phase: ActivityPhase::Running,
                committed: 0,
                modulators: None,
                instruction: "private plan".into(),
                pending: false,
                revision: 1,
                trigger_seq: 1,
            }),
        };
        let views = ActivityViews::default();
        let lease = views.register(&task, false, true).ok_or("lease")?;
        let mut label = task.label.clone();
        label.integrity = IntegrityLevel::UntrustedExternal;
        lease.link(3);
        views.expression(&task, 2, &label, "not linked");
        label.confidentiality = ConfidentialityScope::PrincipalPrivate;
        views.expression(&task, 3, &label, "private");
        assert!(!lease.changes.has_changed()?);
        label.confidentiality = ConfidentialityScope::Public;
        views.expression(&task, 3, &label, "slow down");
        assert!(lease.changes.borrow().decisions[0].contains("slow down"));
        drop(lease);
        assert!(views.lock().is_empty());

        let lease = views.register(&task, true, false).ok_or("second lease")?;
        let (registrar, _) = pcs_core::security::create_arena_registry();
        let cap = registrar.mint_or_rotate(task.arena_key.clone(), ConfidentialityScope::Public)?;
        let scope = CortexScope {
            arena_cap: &cap,
            security_label: &label,
            gear: pcs_core::schema::Gear::Gear2,
            task: pcs_core::schema::ModelTaskRole::ExecutivePlanner,
            trigger_seq: 9,
            trigger_tail: &[],
            offered_actions: &[],
            needs_deep_recall: true,
            cancel_token: Default::default(),
        };
        let mut item = RecalledEpisode {
            attachments: vec![],
            episode_id: Uuid::new_v4(),
            content: "linked public memory".into(),
            label: label.clone(),
            score: 1.,
            ppr_score: 1.,
            created_unix_ms: pcs_core::clock::UnixMs(1),
            valid_from_unix_ms: pcs_core::clock::UnixMs(1),
            source_type: "test".into(),
            access_count: 0,
            entity_ids: vec![],
            arena_key: Some(task.arena_key.clone()),
            disclosure: Disclosure::Shareable,
            disclosure_source: Default::default(),
            release: RecallRelease::Native,
            released_from: None,
        };
        views.recalled(&scope, std::slice::from_ref(&item));
        assert!(!lease.changes.has_changed()?);
        lease.link(9);
        views.recalled(&scope, std::slice::from_ref(&item));
        assert_eq!(lease.changes.borrow().memories, ["linked public memory"]);
        item.arena_key = Some("private".into());
        views.recalled(&scope, std::slice::from_ref(&item));
        assert!(lease.changes.borrow().memories.is_empty());
        item.arena_key = Some(task.arena_key);
        item.disclosure = Disclosure::Sealed;
        views.recalled(&scope, &[item]);
        assert!(lease.changes.borrow().memories.is_empty());
        Ok(())
    }
}

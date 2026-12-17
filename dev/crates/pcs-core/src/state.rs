use std::{cell::Cell, collections::BTreeMap, marker::PhantomData, sync::Arc};

use arc_swap::ArcSwap;
use tokio::sync::watch;

use crate::{
    schema::{ArenaContextSnapshot, ExecutionState, MindState, RuntimeSnapshot},
    security::ArenaKey,
};

pub struct StateReader<T> {
    snapshot: Arc<ArcSwap<T>>,
    version: watch::Receiver<u64>,
}

impl<T> Clone for StateReader<T> {
    fn clone(&self) -> Self {
        Self {
            snapshot: Arc::clone(&self.snapshot),
            version: self.version.clone(),
        }
    }
}

impl<T> StateReader<T> {
    pub fn load(&self) -> Arc<T> {
        self.snapshot.load_full()
    }

    pub fn subscribe(&self) -> watch::Receiver<u64> {
        self.version.clone()
    }
}

/// Single-owner publication handle. Move it to the one task that writes the slot.
///
/// ```compile_fail
/// use pcs_core::state::StateWriter;
/// fn require_sync<T: Sync>() {}
/// require_sync::<StateWriter<u64>>();
/// ```
///
/// ```compile_fail
/// use pcs_core::state::StateWriter;
/// fn require_clone<T: Clone>() {}
/// require_clone::<StateWriter<u64>>();
/// ```
pub struct StateWriter<T> {
    snapshot: Arc<ArcSwap<T>>,
    version: watch::Sender<u64>,
    current_version: u64,
    not_sync: PhantomData<Cell<()>>,
}

impl<T> StateWriter<T> {
    pub fn current(&self) -> Arc<T> {
        self.snapshot.load_full()
    }

    pub fn publish(&mut self, next: T) -> u64 {
        self.snapshot.store(Arc::new(next));
        self.current_version = self.current_version.saturating_add(1);
        self.version.send_replace(self.current_version);
        self.current_version
    }
}

pub fn create_state_slot<T>(initial: T) -> (StateReader<T>, StateWriter<T>) {
    let snapshot = Arc::new(ArcSwap::from_pointee(initial));
    let (sender, receiver) = watch::channel(0);
    (
        StateReader {
            snapshot: Arc::clone(&snapshot),
            version: receiver,
        },
        StateWriter {
            snapshot,
            version: sender,
            current_version: 0,
            not_sync: PhantomData,
        },
    )
}

#[derive(Clone)]
pub struct WorldState {
    pub config: StateReader<RuntimeSnapshot>,
    pub mind: StateReader<MindState>,
    pub contexts: StateReader<BTreeMap<ArenaKey, Arc<ArenaContextSnapshot>>>,
    pub execution: StateReader<ExecutionState>,
}

impl ExecutionState {
    /// A running intention is private to its exact arena and effective label.
    /// Keep a single immutable pre-plan view until the signer revalidates the task.
    pub fn activities<'a>(
        &'a self,
        arena: &'a ArenaKey,
        label: &'a crate::security::SecurityLabel,
    ) -> impl Iterator<
        Item = (
            &'a crate::schema::ActionId,
            &'a crate::schema::ActivityState,
        ),
    > + 'a {
        self.running_tasks
            .values()
            .filter(move |task| &task.arena_key == arena && &task.label == label)
            .filter_map(|task| {
                task.activity
                    .as_ref()
                    .map(|activity| (&task.action_id, activity))
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn state_notification_observes_the_published_snapshot(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (reader, mut writer) = create_state_slot(0);
        let mut version = reader.subscribe();
        let before = reader.load();
        let publish = tokio::spawn(async move { writer.publish(41) });
        version.changed().await?;
        assert_eq!(*version.borrow_and_update(), 1);
        assert_eq!(*reader.load(), 41);
        assert_eq!(*before, 0);
        assert_eq!(publish.await?, 1);
        Ok(())
    }
}

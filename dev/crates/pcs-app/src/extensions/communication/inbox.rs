//! One ordered queue per endpoint. Store only stable source fingerprints, never
//! text, wire identifiers or capabilities. The worker does not own the control
//! pipe or the media queue, and never holds a registry lock across disk I/O.
use super::*;
use pcs_adapters::plugin_store::PluginStore;
use pcs_core::plugin::PluginStorage;
use pcs_modules::cortices::projection::ViewLease;
use std::sync::Weak;

const RETAIN: usize = 256;
const FAULT: &str = "endpoint_inbox";

pub(in crate::extensions) struct Delivery {
    pub(super) cap: ArenaCap,
    pub(super) percept: Percept,
    pub(super) source: Source,
}

pub(super) enum Source {
    Message(pcs_core::schema::ObservationKind),
    Incoming(String, String),
    Transcript(Receipt),
}

// Observe has an RPC id, not a stable upstream utterance id. Scope it to
// this one live task. There is no replay of voice sessions across restarts.
pub(super) struct Receipt {
    pub task: Uuid,
    pub id: u64,
    pub uncertainty: bool,
    pub view: Weak<ViewLease>,
    pub out: Sender,
    pub stop: CancellationToken,
    pub seq: Option<u64>,
}

impl Drop for Receipt {
    fn drop(&mut self) {
        // Cancellation or dropping a queued transcript must also complete the RPC.
        if self
            .out
            .try_send(Body::Reply(wire::Reply {
                id: self.id,
                ok: self.seq.is_some(),
                value_json: json!(self.seq).to_string().into_bytes().into(),
                error: String::new(),
            }))
            .is_err()
        {
            self.stop.cancel();
        }
    }
}

pub(super) fn event_id(key: &ArenaKey, source: &str, event: &str) -> Uuid {
    let digest = digest(&["event.v1", key.as_ref(), source, event]);
    let mut bytes = [0; 16];
    bytes.copy_from_slice(&digest.as_ref()[..16]);
    uuid::Builder::from_custom_bytes(bytes).into_uuid()
}

struct Shard {
    store: PluginStore,
    revision: u64,
    recent: VecDeque<Uuid>,
}

impl Shard {
    async fn load(store: PluginStore) -> WireResult<Self> {
        let snapshot = store.load().await.map_err(|_| FAULT)?;
        let recent: VecDeque<Uuid> = match snapshot.value {
            None if snapshot.revision == 0 => VecDeque::new(),
            Some(value) => serde_json::from_value(value).map_err(|_| FAULT)?,
            _ => return Err(FAULT),
        };
        check(
            recent.len() <= RETAIN && recent.iter().all(|id| id.get_version_num() == 8),
            FAULT,
        )?;
        Ok(Self {
            store,
            revision: snapshot.revision,
            recent,
        })
    }

    async fn save(&mut self, recent: VecDeque<Uuid>) -> WireResult<()> {
        let saved = self
            .store
            .compare_exchange(self.revision, Some(json!(recent)))
            .await
            .map_err(|_| FAULT)?;
        self.recent = recent;
        self.revision = saved.revision;
        Ok(())
    }

    async fn admit(&mut self, id: Uuid, route: impl FnOnce(bool) -> bool) -> WireResult<()> {
        if self.recent.contains(&id) {
            route(false);
            return Ok(());
        }
        // At most once inside the retained window. A crash between reservation
        // and route may lose an input; do not repeat a possibly executed action.
        let old = self.recent.clone();
        let mut next = old.clone();
        if next.len() == RETAIN {
            next.pop_front();
        }
        next.push_back(id);
        self.save(next).await?;
        if !route(true) {
            self.save(old).await?;
        }
        Ok(())
    }
}

pub(in crate::extensions) struct Inbox {
    database: PathBuf,
    namespace: String,
    stop: CancellationToken,
    shards: BTreeMap<u8, Shard>,
}

impl Inbox {
    pub(in crate::extensions) fn new(
        database: &Path,
        b: &Binding,
        stop: CancellationToken,
    ) -> Self {
        Self {
            database: database.to_owned(),
            namespace: hash(&[&b.id, &b.instance]),
            stop,
            shards: BTreeMap::new(),
        }
    }

    async fn shard(&mut self, id: Uuid) -> WireResult<&mut Shard> {
        use std::collections::btree_map::Entry;
        // 16 lazy 256-ID buckets bound both storage and each SQLite CAS write.
        // Reserved ext prefix + only two dots cannot name a plugin snapshot.
        let slot = id.as_bytes()[0] >> 4;
        Ok(match self.shards.entry(slot) {
            Entry::Occupied(existing) => existing.into_mut(),
            Entry::Vacant(vacant) => {
                let name = format!("ext.inbox{slot:x}.{}", &self.namespace[..32]);
                let store = PluginStore::open(&self.database, &name, 1, self.stop.clone())
                    .await
                    .map_err(|_| FAULT)?;
                vacant.insert(Shard::load(store).await?)
            }
        })
    }

    pub(in crate::extensions) async fn run(
        &mut self,
        registration: &Registration,
        mut rx: mpsc::Receiver<Delivery>,
    ) -> WireResult<()> {
        while let Some(item) = rx.recv().await {
            if matches!(item.source, Source::Transcript(_)) {
                registration.publish(item, true);
            } else {
                let id = item.percept.percept_id;
                self.shard(id)
                    .await?
                    .admit(id, |fresh| registration.publish(item, fresh))
                    .await?;
            }
        }
        Err("closed")
    }

    pub(in crate::extensions) async fn drain(&self) -> WireResult<()> {
        for shard in self.shards.values() {
            shard.store.drain().await.map_err(|_| FAULT)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    type Test = Result<(), Box<dyn std::error::Error>>;

    #[test]
    fn kinds_and_arenas_are_independent_but_generation_is_not_part_of_the_id() {
        let scope = ArenaKey::from("scope");
        let id = event_id(&scope, "message", "45");
        assert_eq!(id, event_id(&scope, "message", "45"));
        assert_ne!(id, event_id(&scope, "incoming", "45"));
        assert_ne!(id, event_id(&ArenaKey::from("other"), "message", "45"));
        assert_ne!(id, event_id(&scope, "message4", "5"));
    }

    #[tokio::test]
    async fn failed_route_restores_evicted_id_and_stale_writer_never_routes() -> Test {
        let root = tempfile::tempdir()?;
        let store = PluginStore::open(
            &root.path().join("memory"),
            "ext.inbox0.fixture",
            1,
            CancellationToken::new(),
        )
        .await?;
        let scope = ArenaKey::from("scope");
        let event = |n: usize| event_id(&scope, "message", &n.to_string());
        let mut shard = Shard::load(store.clone()).await?;
        shard.save((0..RETAIN).map(event).collect()).await?;
        let mut stale = Shard::load(store.clone()).await?;
        let id = event(RETAIN);
        shard
            .admit(id, |fresh| {
                assert!(fresh);
                false
            })
            .await?;
        let mut reopened = Shard::load(store.clone()).await?;
        assert_eq!(reopened.recent, stale.recent);
        reopened
            .admit(id, |fresh| {
                assert!(fresh);
                true
            })
            .await?;
        let mut routed = false;
        assert!(stale
            .admit(id, |fresh| {
                routed = fresh;
                true
            })
            .await
            .is_err());
        assert!(!routed);
        let mut latest = Shard::load(store).await?;
        assert_eq!(latest.recent.len(), RETAIN);
        assert_eq!(latest.recent.front(), Some(&event(1)));
        let revision = latest.revision;
        latest
            .admit(id, |fresh| {
                assert!(!fresh);
                false
            })
            .await?;
        assert_eq!(latest.revision, revision);
        Ok(())
    }

    #[tokio::test]
    async fn invalid_ledger_must_not_be_treated_as_first_use() -> Test {
        let root = tempfile::tempdir()?;
        let store = PluginStore::open(
            &root.path().join("memory"),
            "ext.inbox0.fixture",
            1,
            CancellationToken::new(),
        )
        .await?;
        store
            .compare_exchange(0, Some(json!([Uuid::nil()])))
            .await?;
        assert!(Shard::load(store.clone()).await.is_err());
        store.compare_exchange(1, None).await?;
        assert!(Shard::load(store).await.is_err());
        Ok(())
    }
}

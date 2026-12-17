//! Resolve and supervise opt-in source plugins. Only the composition root sees host privileges.
use pcs_adapters::{cli_adapter::ARENAS, plugin_store::PluginStore};
use pcs_core::{
    bus::PerceptRouter,
    clock::TimeSource,
    error::PcsError,
    future::BoxFuture,
    plugin::{
        valid_plugin_id, Plugin, PluginContext, PluginIngress, PluginManifest, PluginSensor,
        PluginStorage, PLUGIN_API_VERSION,
    },
    ports::{AdapterHostContext, CapabilityPlugin, MediaIngress, ToolHandler},
    schema::{ArenaTrackView, MediaUpload, Percept, PerceptOriginClass},
    security::{ArenaCap, ArenaKey, IntegrityLevel, SecurityLabel},
};
use pcs_infra::media::MediaStore;
use serde::Deserialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    io::{ErrorKind, Read},
    path::Path,
    sync::Arc,
    time::Duration,
};
use tokio::time::timeout;
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use uuid::Uuid;

const LIMIT: Duration = Duration::from_secs(5);
const CONFIG_LIMIT: u64 = 64 * 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    version: u32,
    enabled: Vec<Grant>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Grant {
    id: String,
    #[serde(default)]
    inputs: Vec<String>,
}

struct Registered {
    manifest: PluginManifest,
    plugin: Arc<dyn Plugin>,
}

fn registry(plugins: Vec<Arc<dyn Plugin>>) -> Result<BTreeMap<&'static str, Registered>, PcsError> {
    let mut registry = BTreeMap::new();
    for plugin in plugins {
        let manifest = plugin.manifest();
        let id = manifest.id;
        if !valid_plugin_id(id)
            || id.starts_with("ext.")
            || matches!(id, "ext" | "speak" | "introspect")
            || manifest.version.is_empty()
            || manifest.version.len() > 64
            || !manifest.version.bytes().all(|c| c.is_ascii_graphic())
            || manifest.api_version != PLUGIN_API_VERSION
            || manifest.state_schema == Some(0)
        {
            return Err(PcsError::Config(
                "invalid plugin manifest or unsupported plugin API".into(),
            ));
        }
        if registry
            .insert(id, Registered { manifest, plugin })
            .is_some()
        {
            return Err(PcsError::Config(format!("duplicate plugin: {id}")));
        }
    }
    Ok(registry)
}

pub(super) fn list(plugins: Vec<Arc<dyn Plugin>>) -> Result<(), PcsError> {
    for (id, registration) in registry(plugins)? {
        let m = registration.manifest;
        println!(
            "{id} {} api={} state_schema={:?}",
            m.version, m.api_version, m.state_schema
        );
    }
    Ok(())
}

#[derive(Default)]
pub(super) struct Plan(Vec<(Registered, Vec<ArenaKey>)>);

impl Plan {
    pub(super) async fn read(
        directory: &Path,
        plugins: Vec<Arc<dyn Plugin>>,
    ) -> Result<Self, PcsError> {
        let mut registry = registry(plugins)?;
        let path = directory.join("plugins.json");
        let settings =
            tokio::task::spawn_blocking(move || -> Result<Option<Settings>, PcsError> {
                let bad = || PcsError::Config("invalid or unreadable plugins.json".into());
                let meta = match std::fs::symlink_metadata(&path) {
                    Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
                    other => other.map_err(|_| bad())?,
                };
                if !meta.is_file() || meta.len() > CONFIG_LIMIT {
                    return Err(bad());
                }
                let mut bytes = Vec::new();
                std::fs::File::open(path)
                    .and_then(|file| file.take(CONFIG_LIMIT + 1).read_to_end(&mut bytes))
                    .map_err(|_| bad())?;
                if bytes.len() as u64 > CONFIG_LIMIT {
                    return Err(bad());
                }
                serde_json::from_slice(&bytes).map(Some).map_err(|_| bad())
            })
            .await
            .map_err(|_| PcsError::Config("reading plugins.json failed".into()))??;
        let Some(settings) = settings else {
            return Ok(Self::default());
        };
        if settings.version != PLUGIN_API_VERSION {
            return Err(PcsError::Config("unsupported plugins.json version".into()));
        }
        let mut plan = Vec::new();
        for grant in settings.enabled {
            let plugin = registry
                .remove(grant.id.as_str())
                .ok_or_else(|| PcsError::Config("unknown or duplicate enabled plugin".into()))?;
            let mut inputs = Vec::new();
            for name in grant.inputs {
                let key = ArenaKey::from(name.as_str());
                if !ARENAS.contains(&name.as_str()) || inputs.contains(&key) {
                    return Err(PcsError::Config(
                        "invalid or duplicate plugin input grant".into(),
                    ));
                }
                inputs.push(key);
            }
            plan.push((plugin, inputs));
        }
        Ok(Self(plan))
    }
}

struct Active {
    plugin: Registered,
    store: Option<Arc<PluginStore>>,
    revoke: CancellationToken,
}

impl Drop for Active {
    fn drop(&mut self) {
        self.revoke.cancel();
    }
}

#[derive(Default)]
pub(super) struct Host {
    active: Vec<Active>,
    sensors: Vec<(Arc<dyn PluginSensor>, Vec<ArenaKey>)>,
    writes: TaskTracker,
}

fn failure(id: &str, reason: &str) -> PcsError {
    PcsError::Config(format!("plugin {id}: {reason}"))
}

// A panicking async hook is reported as a failed hook. Never detach a timed-out hook.
async fn hook<T: Send + 'static>(
    id: &str,
    stage: &str,
    work: impl std::future::Future<Output = Result<T, PcsError>> + Send + 'static,
) -> Result<T, PcsError> {
    let mut task = tokio::spawn(work);
    match timeout(LIMIT, &mut task).await {
        Ok(Ok(Ok(v))) => Ok(v),
        Ok(_) => Err(failure(id, stage)),
        Err(_) => {
            task.abort();
            let _ = task.await;
            Err(failure(id, "lifecycle timeout"))
        }
    }
}

impl Host {
    pub(super) async fn activate(
        &mut self,
        plan: Plan,
        path: &Path,
        clock: &Arc<dyn TimeSource>,
        offline: bool,
        tools: &mut BTreeMap<String, Arc<dyn ToolHandler>>,
        arenas: &mut [ArenaTrackView],
    ) -> Result<Vec<Arc<dyn CapabilityPlugin>>, PcsError> {
        let mut tracks = BTreeSet::new();
        let mut capabilities = Vec::new();
        for (registered, inputs) in plan.0 {
            let id = registered.manifest.id;
            let revoke = CancellationToken::new();
            let store = match registered.manifest.state_schema {
                Some(schema) => Some(Arc::new(
                    PluginStore::open(path, id, schema, revoke.clone()).await?,
                )),
                None => None,
            };
            let context = PluginContext {
                inputs: inputs.clone(),
                clock: clock.clone(),
                storage: store.clone().map(|s| s as Arc<dyn PluginStorage>),
                offline,
            };
            let plugin = registered.plugin.clone();
            self.active.push(Active {
                plugin: registered,
                store,
                revoke,
            });
            let exports = hook(
                id,
                "startup failed",
                async move { plugin.start(context).await },
            )
            .await?;
            if exports.sensor.is_some() == inputs.is_empty() {
                return Err(failure(id, "input grants must match a sensor"));
            }
            if exports.sensor.is_none()
                && exports.tools.is_empty()
                && exports.capabilities.is_empty()
            {
                return Err(failure(id, "no exports"));
            }
            if let Some(sensor) = exports.sensor {
                self.sensors.push((sensor, inputs));
            }
            let owned = |name: &str| {
                valid_plugin_id(name)
                    && (name == id || name.strip_prefix(id).is_some_and(|s| s.starts_with('.')))
            };
            for tool in exports.tools {
                let desc = tool.descriptor();
                if !owned(&desc.tool_id) || tools.contains_key(&desc.tool_id) {
                    return Err(failure(id, "invalid or duplicate tool"));
                }
                tools.insert(desc.tool_id, tool);
            }
            for capability in exports.capabilities {
                if !owned(capability.plugin_id()) {
                    return Err(failure(id, "invalid capability namespace"));
                }
                capabilities.push(capability);
            }
            for track in exports.tracks {
                if !owned(track.as_ref())
                    || arenas.iter().any(|a| a.tracks.contains(&track))
                    || !tracks.insert(track)
                {
                    return Err(failure(id, "invalid or duplicate track"));
                }
            }
            tracing::info!(plugin = id, "plugin initialized");
        }
        if !tracks.is_empty() {
            for arena in arenas {
                arena.tracks = arena.tracks.iter().chain(&tracks).cloned().collect();
            }
        }
        Ok(capabilities)
    }

    pub(super) fn input_factory(
        &self,
        host: &AdapterHostContext,
        media: &MediaStore,
        clock: &Arc<dyn TimeSource>,
    ) -> InputFactory {
        InputFactory {
            host: host.clone(),
            media: media.clone(),
            clock: clock.clone(),
            writes: self.writes.clone(),
        }
    }

    pub(super) fn sensors(
        &mut self,
        host: &AdapterHostContext,
        media: &MediaStore,
        clock: &Arc<dyn TimeSource>,
        shutdown: &CancellationToken,
    ) -> Result<Vec<BoxFuture<'static, Result<(), PcsError>>>, PcsError> {
        let mut runs: Vec<BoxFuture<'static, Result<(), PcsError>>> = Vec::new();
        let factory = self.input_factory(host, media, clock);
        for (sensor, keys) in self.sensors.drain(..) {
            let token = shutdown.child_token();
            let ingress = factory.open(keys, token.clone())?;
            runs.push(Box::pin(async move {
                // A child can never cancel the app's shutdown signal.
                let _revoke = token.clone().drop_guard();
                let work = sensor.run(ingress, token.child_token());
                tokio::pin!(work);
                let result = tokio::select! {
                    biased;
                    _ = token.cancelled() => timeout(LIMIT, work).await
                        .map_err(|_| PcsError::Cancelled("plugin sensor shutdown timed out".into()))?,
                    result = &mut work => result,
                };
                if !token.is_cancelled() || result.is_err() {
                    return Err(PcsError::Cancelled("plugin sensor failed or exited early".into()));
                }
                Ok(())
            }));
        }
        Ok(runs)
    }

    pub(super) async fn drain_inputs(&self) {
        self.writes.close();
        self.writes.wait().await;
    }

    pub(super) async fn shutdown(&mut self) -> Result<(), PcsError> {
        let mut failure = None;
        while let Some(active) = self.active.pop() {
            let plugin = active.plugin.plugin.clone();
            let id = active.plugin.manifest.id;
            if let Err(error) = hook(id, "stop failed", async move { plugin.stop().await }).await {
                failure.get_or_insert(error);
            }
            active.revoke.cancel();
            if let Some(store) = &active.store {
                if let Err(error) = store.drain().await {
                    failure.get_or_insert(error);
                }
            }
        }
        failure.map_or(Ok(()), Err)
    }
}

#[derive(Clone)]
pub(super) struct InputFactory {
    host: AdapterHostContext,
    clock: Arc<dyn TimeSource>,
    media: MediaStore,
    writes: TaskTracker,
}

impl InputFactory {
    pub(super) fn open(
        &self,
        keys: impl IntoIterator<Item = ArenaKey>,
        shutdown: CancellationToken,
    ) -> Result<Arc<dyn PluginIngress>, PcsError> {
        let mut caps = BTreeMap::new();
        for key in keys {
            let cap = self
                .host
                .arena_registrar
                .get_active_cap(&key)
                .ok_or_else(|| PcsError::Config("inactive plugin input".into()))?;
            caps.insert(key, cap);
        }
        Ok(Arc::new(Ingress {
            caps,
            router: self.host.percept_router.clone(),
            clock: self.clock.clone(),
            media: self.media.clone(),
            shutdown,
            writes: self.writes.clone(),
        }))
    }
}

struct Ingress {
    caps: BTreeMap<ArenaKey, ArenaCap>,
    router: PerceptRouter,
    clock: Arc<dyn TimeSource>,
    media: MediaStore,
    shutdown: CancellationToken,
    writes: TaskTracker,
}

impl PluginIngress for Ingress {
    fn submit(
        &self,
        arena: ArenaKey,
        content: String,
        attachments: Vec<MediaUpload>,
    ) -> BoxFuture<'_, Result<u64, PcsError>> {
        Box::pin(async move {
            let cap = self
                .caps
                .get(&arena)
                .ok_or_else(|| PcsError::Config("input arena not granted".into()))?
                .clone();
            if self.shutdown.is_cancelled() {
                return Err(PcsError::Cancelled("plugin input closed".into()));
            }
            if content.len() > 64 * 1024 || (content.trim().is_empty() && attachments.is_empty()) {
                return Err(PcsError::Config("empty or oversized plugin input".into()));
            }
            let percept = Percept {
                attachments: Vec::new(),
                percept_id: Uuid::now_v7(),
                sender_anchor: None,
                origin_class: PerceptOriginClass::External,
                label: SecurityLabel {
                    integrity: IntegrityLevel::UntrustedExternal,
                    confidentiality: cap.clearance().clone(),
                },
                content,
                mono_ts: self.clock.mono_now(),
                unix_ts: self.clock.unix_now(),
            };
            // Normal event delivery has no extra task, polling loop or model call.
            if attachments.is_empty() {
                return self.router.route(&cap, percept).map(|p| p.arena_seq);
            }
            let media = self.media.clone();
            let router = self.router.clone();
            let shutdown = self.shutdown.clone();
            // A media save must finish routing or discard even if the caller drops.
            self.writes
                .spawn(async move {
                    let refs = media.save(attachments).await?;
                    let result = if shutdown.is_cancelled() {
                        Err(PcsError::Cancelled("plugin input closed".into()))
                    } else {
                        router
                            .route(
                                &cap,
                                Percept {
                                    attachments: refs.clone(),
                                    ..percept
                                },
                            )
                            .map(|p| p.arena_seq)
                    };
                    if result.is_err() {
                        media.discard(&refs).await;
                    }
                    result
                })
                .await
                .map_err(|_| PcsError::Cancelled("plugin input worker failed".into()))?
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn stalled_hook_is_dropped_at_deadline() {
        let token = CancellationToken::new();
        let guard = token.clone().drop_guard();
        let result = hook("probe", "startup", async move {
            let _guard = guard;
            std::future::pending::<Result<(), PcsError>>().await
        })
        .await;
        assert!(result.is_err() && token.is_cancelled());
    }

    #[tokio::test]
    async fn strict_activation_file_and_absence_are_fail_closed(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let file = dir.path().join("plugins.json");
        assert!(Plan::read(dir.path(), vec![]).await?.0.is_empty());
        assert!(!file.exists());
        for invalid in [
            r#"{"version":2,"enabled":[]}"#,
            r#"{"version":1,"enabled":[],"path":"bad"}"#,
            r#"{"version":1,"enabled":[{"id":"missing"}]}"#,
            "{",
            &" ".repeat(CONFIG_LIMIT as usize + 1),
        ] {
            tokio::fs::write(&file, invalid).await?;
            assert!(Plan::read(dir.path(), vec![]).await.is_err());
        }
        Ok(())
    }
}

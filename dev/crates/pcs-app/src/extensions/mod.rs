//! A local desired-state controller. The only executable authority is the operator's
//! hash-pinned config. No listener, model call or global bus subscription is created.
mod bridge;
pub(crate) mod communication;
mod package;
mod policy;
mod process;
mod routes;
mod services;
pub(crate) mod settings;

use super::plugins::InputFactory;
use package::{Binding, Bindings};
use pcs_core::error::PcsError;
use pcs_core::state::WorldState;
use pcs_modules::actuation::DynamicCatalogHandle;
use pcs_modules::cortices::projection::ActivityViews;
use serde_json::{json, Value};
use std::{collections::BTreeMap, path::PathBuf, sync::Arc, time::Duration};
use tokio::{sync::oneshot, task::JoinHandle};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

type Fault = &'static str;
type Result<T> = std::result::Result<T, Fault>;
type Capabilities = Vec<Arc<process::Remote>>;
fn check(ok: bool, reason: Fault) -> Result<()> {
    if ok {
        Ok(())
    } else {
        Err(reason)
    }
}

pub(super) async fn preflight(root: PathBuf) -> std::result::Result<(), PcsError> {
    tokio::task::spawn_blocking(move || {
        for binding in package::read(&root)?.unwrap_or_default().values() {
            let (manifest, _) = binding.load(&root)?;
            settings::activation(&root, binding, &manifest)?;
        }
        Ok::<_, Fault>(())
    })
    .await
    .unwrap_or(Err("worker"))
    .map_err(|e| PcsError::Config(format!("external plugin: {e}")))
}

#[derive(Clone)]
struct Environment {
    root: PathBuf,
    database: PathBuf,
    offline: bool,
    inputs: InputFactory,
    world: WorldState,
    views: ActivityViews,
    telemetry: pcs_core::bus::TelemetryBroadcast,
    comms: communication::Comms,
    budget: policy::Budget,
}

struct Ready {
    links: Vec<settings::Link>,
    capabilities: Capabilities,
    activate: oneshot::Sender<()>,
}
struct Instance {
    links: Vec<settings::Link>,
    binding: Binding,
    generation: Uuid,
    stop: CancellationToken,
    worker: Option<JoinHandle<Result<()>>>,
    handshake: oneshot::Receiver<Ready>,
    actions: Option<Capabilities>,
    error: Option<Fault>,
}

impl Instance {
    fn launch(env: Environment, binding: Binding, shutdown: &CancellationToken) -> Self {
        let generation = Uuid::new_v4();
        let stop = shutdown.child_token();
        let (tx, handshake) = oneshot::channel();
        let worker = tokio::spawn(process::serve(
            env,
            binding.clone(),
            generation,
            stop.clone(),
            tx,
        ));
        Self {
            links: Vec::new(),
            binding,
            generation,
            stop,
            worker: Some(worker),
            handshake,
            actions: None,
            error: None,
        }
    }
    fn status(&self) -> Value {
        let state = if self.error.is_some() {
            "failed"
        } else if self.actions.is_some() {
            "active"
        } else {
            "starting"
        };
        json!({"instance":self.binding.instance,"sha256":self.binding.sha256,
            "revision":self.binding.revision,
            "generation":self.actions.as_ref().map(|_|self.generation),"state":state,"error":self.error})
    }
    async fn reap(&mut self) {
        self.stop.cancel();
        if let Some(job) = self.worker.take() {
            let error = job
                .await
                .unwrap_or(Err("worker"))
                .err()
                .unwrap_or("disconnected");
            self.error.get_or_insert(error);
        }
    }
}

pub(super) struct Supervisor {
    env: Environment,
    catalog: DynamicCatalogHandle,
    shutdown: CancellationToken,
    instances: BTreeMap<String, Instance>,
    routes: routes::Routes,
    last_status: Option<Value>,
}
impl Supervisor {
    pub(super) fn new(
        root: PathBuf,
        database: PathBuf,
        offline: bool,
        inputs: InputFactory,
        catalog: DynamicCatalogHandle,
        projection: (
            WorldState,
            ActivityViews,
            pcs_core::bus::TelemetryBroadcast,
            communication::Comms,
        ),
        shutdown: CancellationToken,
    ) -> Self {
        Self {
            env: Environment {
                root,
                database,
                offline,
                inputs,
                world: projection.0,
                views: projection.1,
                telemetry: projection.2,
                comms: projection.3,
                budget: Default::default(),
            },
            catalog,
            shutdown,
            instances: BTreeMap::new(),
            routes: routes::Routes::default(),
            last_status: None,
        }
    }

    fn actions(&self) -> Capabilities {
        self.instances
            .values()
            .filter_map(|i| i.actions.as_ref())
            .flatten()
            .cloned()
            .collect()
    }

    async fn replace_actions(&mut self, all: Capabilities) -> std::result::Result<(), PcsError> {
        let (next, available) = self.routes.compose(all)?;
        self.catalog.replace(available).await?;
        self.routes = next;
        Ok(())
    }

    async fn reconcile(&mut self, mut plan: Bindings) -> std::result::Result<(), PcsError> {
        // Revoke before opening replacements, including on permission reductions.
        // Cancel all selected processes before waiting for any one of them.
        let mut directory = None;
        let mut withdrawing = false;
        let mut retired = Vec::new();
        for (key, mut instance) in std::mem::take(&mut self.instances) {
            let keep = plan.get(&key) == Some(&instance.binding)
                && !instance.links.iter().any(|link| {
                    link.changed(directory.get_or_insert_with(|| {
                        settings::catalog(&self.env.world.config.load().config)
                    }))
                });
            if !keep
                || instance
                    .worker
                    .as_ref()
                    .is_some_and(JoinHandle::is_finished)
            {
                instance.stop.cancel();
                withdrawing |= instance.actions.take().is_some_and(|a| !a.is_empty());
                retired.push((key, instance, keep));
            } else {
                plan.remove(&key);
                self.instances.insert(key, instance);
            }
        }
        let withdrawal = if withdrawing {
            self.replace_actions(self.actions()).await
        } else {
            Ok(())
        };
        for (key, mut old, keep) in retired {
            old.reap().await;
            if keep {
                // No automatic replay of an action that may already have taken effect.
                plan.remove(&key);
                tracing::warn!(instance=key,reason=?old.error,"external plugin stopped");
                self.instances.insert(key, old);
            }
        }
        withdrawal?;
        for (name, binding) in plan {
            self.instances.insert(
                name,
                Instance::launch(self.env.clone(), binding, &self.shutdown),
            );
        }
        // Activate only after the action writer has accepted the whole candidate.
        for key in self.instances.keys().cloned().collect::<Vec<_>>() {
            let Some(current) = self.instances.get_mut(&key) else {
                continue;
            };
            if current.error.is_some() || current.actions.is_some() {
                continue;
            }
            if let Ok(ready) = current.handshake.try_recv() {
                let mut all = self.actions();
                all.extend(ready.capabilities.iter().cloned());
                let result = if ready.capabilities.is_empty() {
                    Ok(())
                } else {
                    self.replace_actions(all).await
                };
                if let Some(i) = self.instances.get_mut(&key) {
                    if result.is_ok() {
                        i.links = ready.links;
                        i.actions = Some(ready.capabilities);
                        let _ = ready.activate.send(());
                        tracing::info!(instance=key,generation=%i.generation,"external plugin active");
                    } else {
                        i.stop.cancel();
                        i.error = Some("catalog");
                    }
                }
            }
        }
        Ok(())
    }

    async fn publish(&mut self, error: Option<Fault>) {
        let instances: Vec<_> = self.instances.values().map(Instance::status).collect();
        let status =
            json!({"version":2,"instances":instances,"error":error,"pid":std::process::id()});
        if self.last_status.as_ref() == Some(&status) {
            return;
        }
        let root = self.env.root.clone();
        let bytes = status.to_string();
        let wrote = tokio::task::spawn_blocking(move || -> std::io::Result<()> {
            use std::io::Write;
            let mut file = tempfile::NamedTempFile::new_in(&root)?;
            file.write_all(bytes.as_bytes())?;
            file.persist(root.join("extensions.status.json"))?;
            Ok(())
        })
        .await;
        if matches!(wrote, Ok(Ok(()))) {
            self.last_status = Some(status);
        } else {
            tracing::warn!("unable to publish plugin status");
        }
    }

    pub(super) async fn run(mut self) -> std::result::Result<(), PcsError> {
        let mut tick = tokio::time::interval(Duration::from_millis(400));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut last = None::<std::time::Instant>;
        loop {
            tokio::select! { biased;
                _=self.shutdown.cancelled()=>break,
                _=tick.tick()=>{}
            }
            // Replay advances virtual time. Never turn a simulated day into a disk scan.
            if last.is_some_and(|t| t.elapsed() < Duration::from_millis(200)) {
                continue;
            }
            last = Some(std::time::Instant::now());
            let root = self.env.root.clone();
            let read = tokio::task::spawn_blocking(move || package::read(&root))
                .await
                .unwrap_or(Err("worker"));
            if matches!(read, Ok(None)) && self.last_status.is_none() && self.instances.is_empty() {
                continue;
            }
            let error = read.as_ref().err().copied();
            self.reconcile(read.unwrap_or_default().unwrap_or_default())
                .await?;
            self.publish(error).await;
        }
        self.reconcile(Bindings::new()).await?;
        if self.last_status.is_some() {
            self.publish(Some("stopped")).await;
        }
        Ok(())
    }
}

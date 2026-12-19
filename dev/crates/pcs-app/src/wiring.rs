//! Compose the five crates and drain the causal pipeline in dependency order.

#[cfg(test)]
#[path = "../../../experiments/m0/replay.rs"]
mod m0_replay;

use std::{
    collections::BTreeSet,
    num::NonZeroUsize,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use pcs_adapters::{
    cli_adapter::CliWorldAdapter,
    control_plane::{
        ControlFailure, ControlHooks, ControlPlaneServer, ControlRequest, ControlSettings,
        LocalAuth,
    },
    tools::{notebook::NotebookTool, register_default_tools},
};
use pcs_core::{
    action_ctx::ActionServices,
    bus::{PerceptRouter, ReliableControlBus, TelemetryBroadcast, TrackInterruptRegistry},
    clock::{TimeSource, TokioWallClock},
    error::PcsError,
    future::BoxFuture,
    ports::{
        AdapterHostContext, CorticesPort, EmbeddingPort, GenerationOutput, GeneratorInput,
        GeneratorPort, JudgePort, SegmentStream, WorldAdapter,
    },
    schema::{
        ControlPlaneConfig, Disclosure, DisclosureSource, Entity, EntityFacet, ExecutionState,
        ModelKind, ModelRoutingConfig, ModelTaskRole, Percept, PerceptOriginClass,
        ProviderProtocol, ProviderSpec, QoSClass, RecallMode, RecallQuery, RuntimeSnapshot,
    },
    security::{
        create_arena_registry, ArenaKey, ArenaRegistrar, ArenaVerifier, ConfidentialityScope,
        IntegrityLevel, SecurityLabel,
    },
    state::{create_state_slot, StateReader, WorldState},
};
use pcs_infra::{
    config_watcher::{
        load_initial_snapshot, spawn_config_watcher, ConfigControlError, ConfigManager,
        ConfigReloadHandle, ConfigRequest,
    },
    discover_provider_models,
    mock_drivers::{DeterministicMockSuite, MockGenerator},
    model_router::{
        compile_routing_config, CompiledRoutingTable, ModelRouter, OfflineFallbacks, UsageSnapshot,
    },
    presets::{resolve_provider, ResolvedProvider},
    protocols::{probe_provider_connectivity, UsageReporter},
    qos_limiter::TieredQoSLimiter,
    telemetry::JsonlTelemetrySink,
};
use pcs_modules::{
    actuation::{ActuationCoordinator, TaskCancellationHandle},
    attention::AttentionGate,
    cortices::CorticalHub,
    executive::ExecutiveEngine,
    memory::{sqlite_actor::SqliteOptions, MemoryOrchestrator, MemoryRuntime, SqliteGraphLtm},
    mind::{MindModule, MindRuntime},
    monitor::MonitorModule,
};
use serde_json::{json, Value};
use tokio::{net::TcpListener, sync::mpsc, task::JoinHandle};
use tokio_util::{sync::CancellationToken, task::TaskTracker};

pub(crate) struct ProjectConfig {
    pub(crate) plugins: crate::plugins::Plan,
    manager: ConfigManager,
    pub(crate) snapshot: RuntimeSnapshot,
    sqlite_path: PathBuf,
    pub(crate) directory: PathBuf,
}

impl ProjectConfig {
    pub(crate) async fn load(path: &Path) -> Result<Self, PcsError> {
        let directory = tokio::fs::canonicalize(config_directory(path))
            .await
            .map_err(|error| config_error("configuration directory", error))?;
        let manager = ConfigManager::new(&directory);
        let snapshot = load_initial_snapshot(&manager).await?;
        let sqlite_path = directory
            .parent()
            .unwrap_or(&directory)
            .join(&snapshot.config.sqlite_path);
        Ok(Self {
            plugins: Default::default(),
            manager,
            snapshot,
            sqlite_path,
            directory,
        })
    }

    pub(crate) async fn load_or_initialize(path: &Path) -> Result<Self, PcsError> {
        let directory = config_directory(path).to_owned();
        tokio::task::spawn_blocking(move || initialize_config(&directory))
            .await
            .map_err(|error| config_error("initialize configuration", error))??;
        Self::load(path).await
    }
}

pub(crate) fn config_directory(path: &Path) -> &Path {
    if path
        .file_name()
        .is_some_and(|name| name.eq_ignore_ascii_case("runtime.toml"))
    {
        path.parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or(Path::new("."))
    } else {
        path
    }
}

fn initialize_config(directory: &Path) -> Result<(), PcsError> {
    use std::fs;
    match fs::symlink_metadata(directory.join("runtime.toml")) {
        Ok(_) => return Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(config_error("configuration marker", error)),
    }
    fs::create_dir_all(directory.join("personas"))
        .map_err(|error| config_error("create configuration", error))?;
    LocalAuth::open(directory)
        .and_then(|auth| auth.initialize())
        .map_err(|error| config_error("initialize control authentication", error))?;
    let documents = [
        ("models.toml", include_str!("../../../config/models.toml")),
        (
            "personas/default.toml",
            include_str!("../../../config/bootstrap/personas/default.toml"),
        ),
        (
            "personas/default_seeds.toml",
            include_str!("../../../config/bootstrap/personas/default_seeds.toml"),
        ),
        ("runtime.toml", include_str!("../../../config/runtime.toml")),
    ];
    for (name, text) in documents {
        create_local_file(&directory.join(name), text, false)
            .map_err(|error| config_error(name, error))?;
    }
    Ok(())
}

fn create_local_file(path: &Path, content: &str, private: bool) -> std::io::Result<bool> {
    use std::io::{ErrorKind, Write};
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    if private {
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
    }
    match options.open(path) {
        Ok(mut file) => {
            file.write_all(content.as_bytes())?;
            file.sync_all()?;
            Ok(true)
        }
        Err(error) if error.kind() == ErrorKind::AlreadyExists => Ok(false),
        Err(error) => Err(error),
    }
}

async fn control_settings(
    config: &ControlPlaneConfig,
    database: &Path,
    persist: bool,
) -> Result<ControlSettings, PcsError> {
    let settings = ControlSettings::from_config(config)?;
    if settings.has_bearer() || !persist {
        return Ok(settings);
    }
    let path = database.with_file_name("control_token");
    let (token, created) = tokio::task::spawn_blocking({
        let path = path.clone();
        move || load_or_create_token(&path)
    })
    .await
    .map_err(|error| config_error("control token task", error))?
    .map_err(|error| config_error("control token file", error))?;
    let settings = ControlSettings::new(
        config.bind_addr,
        Some(token),
        config.allow_unauthenticated_local_control,
    )?;
    if created {
        tracing::info!(path = %path.display(), "Created the local WebUI control token");
    }
    Ok(settings)
}

fn load_or_create_token(path: &Path) -> std::io::Result<(String, bool)> {
    use std::{
        fs,
        io::{Error, ErrorKind},
    };
    let token = format!(
        "{}{}",
        uuid::Uuid::new_v4().simple(),
        uuid::Uuid::new_v4().simple()
    );
    if create_local_file(path, &token, true)? {
        return Ok((token, true));
    }
    let metadata = fs::symlink_metadata(path)?;
    if !metadata.is_file() || metadata.len() > 1024 {
        return Err(Error::new(
            ErrorKind::InvalidData,
            "expected a small regular token file",
        ));
    }
    Ok((fs::read_to_string(path)?.trim().to_owned(), false))
}

struct Drivers {
    router: Option<Arc<ModelRouter>>,
    judge: Arc<dyn JudgePort>,
    generator: Arc<dyn GeneratorPort>,
    embedder: Arc<dyn EmbeddingPort>,
    embedding_id: String,
    embedding_dim: usize,
    offline_database: bool,
}

impl Drivers {
    fn from_snapshot(
        snapshot: Arc<RuntimeSnapshot>,
        config_reader: StateReader<RuntimeSnapshot>,
        offline: bool,
        bus: &ReliableControlBus,
        media: pcs_infra::media::MediaStore,
    ) -> Result<Self, PcsError> {
        let limiter = TieredQoSLimiter::from_config(&snapshot.config.qos)?;
        let default_dim = snapshot
            .config
            .effective_embedding_dimension()
            .ok_or_else(|| {
                PcsError::Config("memory embedding dimension must be configured".into())
            })?;
        let local = DeterministicMockSuite::with_limiter(default_dim, limiter.clone())?;
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(10))
            .build()
            .map_err(|error| config_error("HTTP client", error))?;
        let usage = UsageReporter::new(bus.clone());
        let router = Arc::new(
            ModelRouter::from_snapshot(
                client,
                snapshot,
                Some(config_reader),
                limiter,
                usage,
                offline,
                OfflineFallbacks {
                    judge: local.judge,
                    generator: Arc::new(OfflineGenerator(local.generator)),
                    embedder: local.embedder,
                },
            )?
            .with_media_resolver(Arc::new(media)),
        );
        let (embedding_id, embedding_dim, offline_database) = router.active_embedding_space();
        if offline_database {
            tracing::info!("using offline mock embeddings alongside configured database");
        }
        Ok(Self {
            router: Some(router.clone()),
            judge: router.clone(),
            generator: router.clone(),
            embedder: router,
            embedding_id,
            embedding_dim,
            offline_database,
        })
    }
}

/// Keep local replies usable when the conservative judge requests deliberation.
struct OfflineGenerator(Arc<MockGenerator>);

impl GeneratorPort for OfflineGenerator {
    fn generate<'a>(
        &'a self,
        input: &'a GeneratorInput<'a>,
        qos: QoSClass,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<GenerationOutput, PcsError>> {
        Box::pin(async move {
            if cancel.is_cancelled() {
                return Err(PcsError::Cancelled("local planning cancelled".into()));
            }
            let Some(schema) = input.response_schema else {
                return self.0.generate(input, qos, cancel).await;
            };
            let actions =
                &schema["properties"]["actions"]["items"]["properties"]["action_id"]["enum"];
            let plan = if let Some(actions) = actions.as_array() {
                let reply = actions
                    .iter()
                    .any(|action| action.as_str() == Some("speak"));
                json!({"actions": if reply { vec![json!({"action_id":"speak"})] } else { Vec::new() }})
            } else if schema["properties"].get("reflection").is_some() {
                json!({"reflection":"我需要再核对先前的承诺。"})
            } else if schema["title"].as_str() == Some("NoteArgs") {
                json!({"operation":"list"})
            } else if input.task == ModelTaskRole::MemoryCompactor {
                return Err(PcsError::Inference {
                    message:
                        "local mode preserves the original history without generated compaction"
                            .into(),
                    retriable: false,
                });
            } else {
                json!({})
            };
            Ok(GenerationOutput {
                text: plan.to_string(),
                usage_tokens: 0,
            })
        })
    }

    fn stream<'a>(
        &'a self,
        input: &'a GeneratorInput<'a>,
        qos: QoSClass,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<SegmentStream, PcsError>> {
        self.0.stream(input, qos, cancel)
    }
}

enum Input {
    Terminal,
    #[cfg(test)]
    Scripted {
        lines: mpsc::Receiver<String>,
        delivered: mpsc::UnboundedSender<String>,
    },
}

impl Input {
    fn adapter(&self, verifier: ArenaVerifier, clock: Arc<dyn TimeSource>) -> CliWorldAdapter {
        match self {
            Self::Terminal => CliWorldAdapter::new(verifier, clock),
            #[cfg(test)]
            Self::Scripted { delivered, .. } => {
                let output = delivered.clone();
                CliWorldAdapter::with_output(verifier, clock, move |_, segment| {
                    output
                        .send(segment.text.clone())
                        .map_err(std::io::Error::other)
                })
            }
        }
    }

    async fn run(
        self,
        adapter: Arc<CliWorldAdapter>,
        host: AdapterHostContext,
        shutdown: CancellationToken,
    ) -> Result<(), PcsError> {
        match self {
            Self::Terminal => adapter.run(host, shutdown).await,
            #[cfg(test)]
            Self::Scripted { lines, .. } => adapter.run_lines(host, lines, shutdown).await,
        }
    }
}

type ExitSender = mpsc::UnboundedSender<&'static str>;

struct Worker {
    name: &'static str,
    handle: JoinHandle<Result<(), PcsError>>,
}

impl Worker {
    fn start(
        name: &'static str,
        exits: &ExitSender,
        work: impl std::future::Future<Output = Result<(), PcsError>> + Send + 'static,
    ) -> Self {
        struct Exiting(&'static str, ExitSender);
        impl Drop for Exiting {
            fn drop(&mut self) {
                let _ = self.1.send(self.0);
            }
        }
        let exit = Exiting(name, exits.clone());
        let handle = tokio::spawn(async move {
            let _exit = exit;
            work.await
        });
        Self { name, handle }
    }

    async fn drain(self, first_error: &mut Option<PcsError>) {
        let result = self
            .handle
            .await
            .map_err(|error| config_error(self.name, error))
            .and_then(|result| result);
        if let Err(error) = result {
            tracing::error!(service = self.name, %error, "service failed");
            first_error.get_or_insert(error);
        }
    }
}

pub(crate) struct AppRuntime {
    plugins: crate::plugins::Host,
    control: ReliableControlBus,
    database: Arc<SqliteGraphLtm>,
    notebook: Arc<NotebookTool>,
    profile_writes: TaskTracker,
    exits: mpsc::UnboundedReceiver<&'static str>,
    ingress: (CancellationToken, Vec<Worker>),
    actuation: (CancellationToken, Worker),
    monitor: (CancellationToken, Worker),
    memory: Worker,
    mind: Worker,
    services: (CancellationToken, Vec<Worker>),
    #[cfg(test)]
    world: WorldState,
    #[cfg(test)]
    database_path: PathBuf,
    #[cfg(test)]
    replay_host: AdapterHostContext,
}

impl AppRuntime {
    pub(crate) async fn next_exit(&mut self) -> Option<&'static str> {
        self.exits.recv().await
    }

    pub(crate) async fn shutdown(mut self) -> Result<(), PcsError> {
        let mut failure = None;
        self.ingress.0.cancel();
        for worker in self.ingress.1 {
            worker.drain(&mut failure).await;
        }

        self.plugins.drain_inputs().await;
        self.actuation.0.cancel();
        self.actuation.1.drain(&mut failure).await;
        self.control.unsubscribe("actuation");
        if let Err(error) = self.plugins.shutdown().await {
            failure.get_or_insert(error);
        }

        self.monitor.0.cancel();
        self.monitor.1.drain(&mut failure).await;
        self.control.unsubscribe("monitor");

        // Closing just the inbox preserves admitted outcomes and retention jobs.
        self.control.unsubscribe("memory");
        self.memory.drain(&mut failure).await;
        self.control.unsubscribe("mind");
        self.mind.drain(&mut failure).await;
        if let Err(error) = self.notebook.drain().await {
            failure.get_or_insert(error);
        }
        self.services.0.cancel();
        for worker in self.services.1 {
            worker.drain(&mut failure).await;
        }
        // An accepted edit finishes publishing its committed profile even if HTTP disconnected.
        self.profile_writes.close();
        self.profile_writes.wait().await;
        match Arc::try_unwrap(self.database) {
            Ok(database) => database.close().await,
            Err(_) => {
                failure.get_or_insert_with(|| {
                    PcsError::Storage("SQLite still held after service drain".into())
                });
            }
        }
        self.control.close();
        failure.map_or(Ok(()), Err)
    }
}

pub(crate) async fn wire_and_spawn_all(
    project: ProjectConfig,
    offline: bool,
    persist_control_token: bool,
    debug_port: Option<u16>,
) -> Result<(AppRuntime, Option<std::fs::File>), PcsError> {
    let config = project.snapshot.config.control_plane.clone();
    if debug_port.is_some() && !config.enabled {
        return Err(PcsError::Config(
            "local debug requires the control plane".into(),
        ));
    }
    let (binding, lock) = if config.enabled {
        let directory = project.directory.clone();
        let (settings, lock) = tokio::task::spawn_blocking(move || {
            if debug_port.is_some() {
                verify_temporary_path(&directory)?;
            }
            let local = LocalAuth::open(&directory)
                .map_err(|error| config_error("control authentication directory", error))?;
            let lock = local.lock_instance().map_err(|error| {
                config_error(
                    "control instance already running or lock unavailable",
                    error,
                )
            })?;
            let settings = if let Some(port) = debug_port {
                Some(ControlSettings::local_debug(&config, port)?)
            } else {
                ControlSettings::with_local_auth(&config, &local)?
            };
            Ok::<_, PcsError>((settings, lock))
        })
        .await
        .map_err(|error| config_error("control authentication setup", error))??;
        let binding = if let Some(settings) = settings {
            let listener = TcpListener::bind(settings.bind_addr())
                .await
                .map_err(|error| config_error("control listener", error))?;
            Some((settings, listener))
        } else {
            None
        };
        (binding, Some(lock))
    } else {
        (None, None)
    };
    let app = start_runtime(
        project,
        offline,
        Input::Terminal,
        None,
        binding,
        persist_control_token,
    )
    .await?;
    Ok((app, lock))
}

fn verify_temporary_path(path: &Path) -> Result<(), PcsError> {
    use std::{fs, io::ErrorKind, path::Component};
    let inaccessible = || {
        PcsError::Config(
            "local debug requires instance config and database inside the OS temp directory".into(),
        )
    };
    let temp = fs::canonicalize(std::env::temp_dir()).map_err(|_| inaccessible())?;
    if path == temp
        || !path.starts_with(&temp)
        || path
            .components()
            .any(|part| matches!(part, Component::ParentDir))
    {
        return Err(inaccessible());
    }
    for ancestor in path.ancestors().take_while(|ancestor| *ancestor != temp) {
        match fs::symlink_metadata(ancestor) {
            Ok(_) => {
                let resolved = fs::canonicalize(ancestor).map_err(|_| inaccessible())?;
                if resolved == temp || !resolved.starts_with(&temp) {
                    return Err(inaccessible());
                }
            }
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(_) => return Err(inaccessible()),
        }
    }
    Ok(())
}

async fn start_runtime(
    project: ProjectConfig,
    offline: bool,
    input: Input,
    drivers: Option<Drivers>,
    control_binding: Option<(ControlSettings, TcpListener)>,
    persist_control_token: bool,
) -> Result<AppRuntime, PcsError> {
    start_runtime_on_clock(
        project,
        offline,
        input,
        drivers,
        control_binding,
        persist_control_token,
        Arc::new(TokioWallClock::new()),
    )
    .await
}

async fn start_runtime_on_clock(
    project: ProjectConfig,
    offline: bool,
    input: Input,
    drivers: Option<Drivers>,
    control_binding: Option<(ControlSettings, TcpListener)>,
    persist_control_token: bool,
    clock: Arc<dyn TimeSource>,
) -> Result<AppRuntime, PcsError> {
    let telemetry = TelemetryBroadcast::on_clock(clock.clone());
    let control = ReliableControlBus::new(telemetry.clone());
    let control_config = project.snapshot.config.control_plane.clone();
    let initial_seeds = project.snapshot.seeds.clone();
    let sqlite_path = project.sqlite_path;
    let media_store = pcs_infra::media::MediaStore::for_database(&sqlite_path);
    let manager = project.manager;
    let (configuration, config_writer) = create_state_slot(project.snapshot);
    let drivers = match drivers {
        Some(drivers) => drivers,
        None => Drivers::from_snapshot(
            configuration.load(),
            configuration.clone(),
            offline,
            &control,
            media_store.clone(),
        )?,
    };
    let path = if drivers.offline_database {
        let mut name = sqlite_path
            .file_name()
            .ok_or_else(|| PcsError::Config("SQLite path has no file name".into()))?
            .to_os_string();
        name.push(format!(".offline-{}", drivers.embedding_dim));
        sqlite_path.with_file_name(name)
    } else {
        sqlite_path
    };
    let debug_trace = control_binding
        .as_ref()
        .is_some_and(|(settings, _)| settings.is_local_debug());
    if debug_trace {
        verify_temporary_path(&path)?;
    }
    let database = Arc::new(
        SqliteGraphLtm::open(
            SqliteOptions {
                path: path.clone(),
                embedding_model_id: drivers.embedding_id.clone(),
                embedding_dim: drivers.embedding_dim,
                read_connections: 2,
            },
            initial_seeds,
            drivers.embedder.clone(),
            clock.clone(),
        )
        .await?,
    );
    let entities = database.initial_entities().await?;
    let notebook = Arc::new(NotebookTool::open(&path, clock.clone()).await?);
    let prior = configuration.load().persona.dynamics_prior.clone();
    let now = clock.mono_now();
    let initial_mind = match database.load_mind_checkpoint().await? {
        Some(checkpoint) => {
            MindModule::restore_from_checkpoint(&checkpoint, clock.unix_now(), now, &prior)
        }
        None => MindModule::initial_state(&prior, now),
    };
    let (mind_reader, mind_writer) = create_state_slot(initial_mind);
    let (contexts, memory_writer) = create_state_slot(database.restored_contexts().await?);
    let (execution, execution_writer) = create_state_slot(ExecutionState::default());
    let world = WorldState {
        config: configuration.clone(),
        mind: mind_reader.clone(),
        contexts: contexts.clone(),
        execution,
    };
    let (registrar, verifier) = create_arena_registry();
    let checkpoint_db = Arc::downgrade(&database);
    let mut mind = MindModule::new(mind_reader, mind_writer, prior)
        .with_execution(world.execution.clone())
        .with_checkpoint_sink(move |checkpoint| {
            let db = checkpoint_db.upgrade();
            Box::pin(async move {
                db.ok_or_else(|| PcsError::Storage("checkpoint database is closed".into()))?
                    .save_mind_checkpoint(checkpoint)
                    .await
            })
        });
    let mind_ingress = mind.ingress();
    let memory = Arc::new(MemoryOrchestrator::new(
        contexts,
        memory_writer,
        database.clone(),
        entities,
    ));
    // The read-only control service outlives memory during shutdown. Its router
    // must not keep the database actor alive after the memory worker drains.
    let intake = Arc::downgrade(&memory);
    let activity = mind_ingress.clone();
    let registry = Arc::downgrade(&registrar);
    let router = PerceptRouter::with_telemetry(
        verifier.clone(),
        NonZeroUsize::new(32)
            .ok_or_else(|| PcsError::Config("invalid attention capacity".into()))?,
        move |percept| {
            if let Some(cap) = registry
                .upgrade()
                .and_then(|r| r.get_active_cap(&percept.arena_key))
            {
                activity.observe_percept(&cap, &percept);
            }
            if let Some(memory) = intake.upgrade() {
                if let Err(error) = memory.append_percept(&percept) {
                    tracing::error!(%error, "failed to append routed percept");
                }
            }
        },
        telemetry.clone(),
    )
    .with_observer(control.clone());
    router.restore_watermarks(
        world
            .contexts
            .load()
            .iter()
            .map(|(arena, context)| (arena.clone(), context.arena_seq)),
    );
    let tracks = TrackInterruptRegistry::new(verifier.clone());
    let host = AdapterHostContext {
        arena_registrar: registrar,
        percept_router: router.clone(),
        track_interrupts: tracks.clone(),
    };
    let adapter = Arc::new(input.adapter(verifier.clone(), clock.clone()));
    let views = pcs_modules::cortices::projection::ActivityViews::default();
    let cortex: Arc<dyn CorticesPort> = Arc::new(
        CorticalHub::new(
            world.clone(),
            verifier.clone(),
            drivers.judge.clone(),
            drivers.generator.clone(),
            memory.clone(),
            clock.clone(),
        )
        .with_telemetry(telemetry.clone())
        .with_projections(views.clone()),
    );
    let mut active = adapter.open_arenas(&host)?;
    let ingress_token = CancellationToken::new();
    for arena in &active {
        let cap = host
            .arena_registrar
            .get_active_cap(&arena.arena_key)
            .ok_or_else(|| {
                PcsError::Config(format!(
                    "opened arena {} has no active capability",
                    arena.arena_key
                ))
            })?;
        let label = SecurityLabel {
            integrity: if cap.clearance() == &ConfidentialityScope::PrincipalPrivate {
                IntegrityLevel::PrincipalVerified
            } else {
                IntegrityLevel::TrustedPeer
            },
            confidentiality: cap.clearance().clone(),
        };
        mind.register_arena_source(&cap, &label, clock.mono_now());
    }
    let alert_arenas = active.iter().map(|arena| arena.arena_key.clone()).collect();

    let actuation_token = CancellationToken::new();
    let monitor_token = CancellationToken::new();
    let service_token = CancellationToken::new();
    let control_binding = if control_config.enabled {
        let binding = match control_binding {
            Some(binding) => binding,
            None => {
                let settings =
                    control_settings(&control_config, &path, persist_control_token).await?;
                let listener = TcpListener::bind(settings.bind_addr())
                    .await
                    .map_err(|error| config_error("control listener", error))?;
                (settings, listener)
            }
        };
        Some(binding)
    } else {
        None
    };

    let (history, recorder) =
        pcs_adapters::history::History::channel(&path, &telemetry, clock.clone());
    let (exits, exit_rx) = mpsc::unbounded_channel();
    let monitor_mailbox = control.subscribe("monitor")?;
    let execution_mailbox = control.subscribe("actuation")?;
    let memory_runtime = MemoryRuntime {
        configuration: configuration.clone(),
        control: control.subscribe("memory")?,
        judge: drivers.judge,
        embedder: drivers.embedder,
        summarizer: drivers.generator,
        shutdown: CancellationToken::new(),
    };
    let mind_runtime = MindRuntime {
        configuration,
        control: control.subscribe("mind")?,
        clock: clock.clone(),
        router: router.clone(),
        shutdown: CancellationToken::new(),
    };
    // Bind listeners and subscribe first. No worker sees a partial action catalog.
    let comms = crate::extensions::communication::Comms::new(
        project.directory.clone(),
        host.clone(),
        clock.clone(),
        world.clone(),
        verifier.clone(),
    );
    let mut plugins = crate::plugins::Host::default();
    let prepared = async {
        let mut tools = register_default_tools(notebook.clone());
        let capabilities = plugins
            .activate(
                project.plugins,
                &path,
                &clock,
                offline,
                Arc::make_mut(&mut tools),
                &mut active,
            )
            .await?;
        let sensors = plugins.sensors(&host, &media_store, &clock, &ingress_token)?;
        let services = ActionServices {
            verifier: verifier.clone(),
            cortices: cortex.clone(),
            effector: Some(comms.output(adapter.clone())),
            tools,
        };
        let mut actuation = ActuationCoordinator::new(
            execution_writer,
            control.clone(),
            tracks,
            router.clone(),
            services,
            clock.clone(),
        )
        .with_mind(world.mind.clone());
        for capability in capabilities {
            actuation.register_plugin(capability)?;
        }
        for capability in comms.capabilities() { actuation.register_plugin(capability)?; }
        actuation.set_active_arenas(&active)?;
        comms.configure(active.clone(),actuation.arena_updates());
        let (reload, watcher) = spawn_config_watcher(
            manager,
            config_writer,
            control.clone(),
            ingress_token.clone(),
        )
        .await?;
        let profile_writes = TaskTracker::new();
        let control_plane = if let Some((settings, listener)) = control_binding {
            let boot_embedder = drivers
                .router
                .as_ref()
                .map(|router| router.current_table())
                .or_else(|| {
                    compile_routing_config(&world.config.load().config)
                        .ok()
                        .map(Arc::new)
                })
                .and_then(|table| first_embedder(&table))
                .map(|(_, remote_name, provider_id)| (provider_id, remote_name));
            let hooks = host_control_hooks(
                reload,
                actuation.task_cancellations(),
                ControlHostServices {
                    directory:project.directory.clone(),
                    history,
                    media_store: media_store.clone(),
                    world: world.clone(),
                    database: Arc::downgrade(&database),
                    memory: Arc::downgrade(&memory),
                    profile_writes: profile_writes.clone(),
                    comms: comms.clone(),
                    registrar: host.arena_registrar.clone(),
                    probe_client: reqwest::Client::builder()
                        .timeout(Duration::from_secs(5))
                        .redirect(reqwest::redirect::Policy::none())
                        .build()
                        .map_err(|_| {
                            PcsError::Config("failed to build provider probe client".into())
                        })?,
                    offline,
                    clock: clock.clone(),
                    router: drivers.router,
                    embedding: json!({"model_id":drivers.embedding_id,"dimension":drivers.embedding_dim,
                    "offline_database":drivers.offline_database,"dimension_locked":true}),
                    boot_embedder,
                },
            );
            let server = ControlPlaneServer::new(
                world.clone(),
                host.clone(),
                clock.clone(),
                telemetry.clone(),
                settings,
                hooks,
                ingress_token.clone(),
            );
            Some((server, listener))
        } else {
            None
        };
        Ok::<_, PcsError>((sensors, actuation, watcher, profile_writes, control_plane))
    }
    .await;
    let (sensors, actuation, watcher, profile_writes, control_plane) = match prepared {
        Ok(ready) => ready,
        Err(error) => {
            ingress_token.cancel();
            if let Err(rollback) = plugins.shutdown().await {
                tracing::error!(%rollback, "plugin rollback failed");
            }
            return Err(error);
        }
    };
    let observed_memory = memory.clone();
    let attention = AttentionGate::new(world.clone(), router, cortex.clone())
        .with_other_state_sink(move |external, label, impulse| {
            observed_memory.observe_other_state(external, label, impulse)
        })
        .with_mind_ingress(mind_ingress)
        .with_review_lineage(actuation.review_lineage());
    let executive = ExecutiveEngine::new(
        world.clone(),
        verifier,
        cortex,
        control.clone(),
        clock.clone(),
    )
    .with_projections(views.clone());
    let monitor = MonitorModule::new(control.clone(), clock.clone());
    // The diagnostic replay harness compares exact delivered text. Full JSONL
    // capture belongs only to explicit, temporary local-debug runs.
    let telemetry_sink = debug_trace
        .then(|| JsonlTelemetrySink::new(&telemetry, path.with_extension("telemetry.jsonl")));
    let (send_focus, receive_focus) = mpsc::channel(32);

    #[cfg(test)]
    let replay_host = host.clone();
    let extensions = crate::extensions::Supervisor::new(
        project.directory,
        path.clone(),
        offline,
        plugins.input_factory(&host, &media_store, &clock),
        actuation.dynamic_catalog(),
        (world.clone(), views, telemetry.clone(), comms),
        ingress_token.clone(),
    );
    let mut ingress = vec![
        Worker::start("external plugins", &exits, extensions.run()),
        Worker::start(
            "notebook reminders",
            &exits,
            poll_notebook_reminders(
                notebook.clone(),
                host.clone(),
                alert_arenas,
                clock,
                ingress_token.clone(),
            ),
        ),
        Worker::start("configuration", &exits, async move {
            watcher
                .await
                .map_err(|error| config_error("configuration watcher", error))?
        }),
        Worker::start(
            "adapter",
            &exits,
            input.run(adapter, host, ingress_token.clone()),
        ),
        Worker::start("attention", &exits, {
            let token = ingress_token.clone();
            async move {
                attention.run(send_focus, token).await;
                Ok(())
            }
        }),
        Worker::start("executive", &exits, {
            let token = ingress_token.clone();
            async move { executive.run(receive_focus, token).await }
        }),
    ];
    ingress.extend(
        sensors
            .into_iter()
            .map(|work| Worker::start("plugin sensor", &exits, work)),
    );
    let actuation = Worker::start(
        "actuation",
        &exits,
        actuation.run(execution_mailbox, actuation_token.clone()),
    );
    let monitor = Worker::start(
        "monitor",
        &exits,
        monitor.run(monitor_mailbox, monitor_token.clone()),
    );
    let memory = Worker::start(
        "memory",
        &exits,
        async move { memory.run(memory_runtime).await },
    );
    let mind = Worker::start("mind", &exits, mind.run(mind_runtime));
    let mut services = Vec::new();
    if let Some(sink) = telemetry_sink {
        services.push(Worker::start(
            "telemetry",
            &exits,
            sink.run(service_token.clone()),
        ));
    }
    if let Some((server, listener)) = control_plane {
        services.push(Worker::start(
            "control history",
            &exits,
            recorder.run::<Accounting>(service_token.clone()),
        ));
        tracing::info!(address = ?listener.local_addr().ok(), "local control plane listening");
        services.push(Worker::start(
            "control plane",
            &exits,
            server.serve(listener, service_token.clone()),
        ));
    }
    Ok(AppRuntime {
        plugins,
        control,
        database,
        notebook,
        profile_writes,
        exits: exit_rx,
        ingress: (ingress_token, ingress),
        actuation: (actuation_token, actuation),
        monitor: (monitor_token, monitor),
        memory,
        mind,
        services: (service_token, services),
        #[cfg(test)]
        world,
        #[cfg(test)]
        database_path: path,
        #[cfg(test)]
        replay_host,
    })
}

async fn poll_notebook_reminders(
    notebook: Arc<NotebookTool>,
    host: AdapterHostContext,
    arenas: Vec<ArenaKey>,
    clock: Arc<dyn TimeSource>,
    stop: CancellationToken,
) -> Result<(), PcsError> {
    let period = Duration::from_secs(5);
    let mut ticks = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            biased;
            () = stop.cancelled() => return Ok(()),
            _ = ticks.tick() => {}
        }
        let alerts = match notebook.claim_due_entries(clock.unix_now()).await {
            Ok(alerts) => alerts,
            Err(error) => {
                tracing::warn!(%error, "failed to claim notebook reminders");
                continue;
            }
        };
        // Finish this claimed batch before stopping ingress, preserving the durable claim.
        for alert in alerts {
            let cap = arenas
                .iter()
                .filter_map(|key| host.arena_registrar.get_active_cap(key))
                .filter(|cap| alert.label.can_flow_to(cap.clearance()))
                .min_by_key(|cap| {
                    if cap.clearance() == &alert.label.confidentiality {
                        0
                    } else if cap.clearance() == &ConfidentialityScope::PrincipalPrivate {
                        1
                    } else {
                        2
                    }
                });
            let Some(cap) = cap else {
                tracing::warn!(entry_id = %alert.entry_id, "no authorized arena for due reminder");
                continue;
            };
            let percept = Percept {
                attachments: Vec::new(),
                percept_id: uuid::Uuid::now_v7(),
                sender_anchor: None,
                origin_class: PerceptOriginClass::InternalDmn,
                label: alert.label,
                content: format!("[待办到期提醒] {}: {}", alert.title, alert.body),
                mono_ts: clock.mono_now(),
                unix_ts: clock.unix_now(),
            };
            if let Err(error) = host.percept_router.route(&cap, percept) {
                tracing::warn!(entry_id = %alert.entry_id, %error, "due reminder delivery failed");
            }
        }
    }
}

#[derive(Default)]
struct Accounting(pcs_infra::billing::Summary);
impl pcs_adapters::history::Pricing for Accounting {
    fn defaults() -> Value {
        pcs_infra::billing::defaults()
    }
    fn support() -> Value {
        pcs_infra::billing::support()
    }
    fn validate(rates: &Value) -> Result<(), u16> {
        pcs_infra::billing::validate_rates(rates)
    }
    fn rate(attempt: &Value, rates: &Value) -> Value {
        pcs_infra::billing::rate(attempt, rates)
    }
    fn push(&mut self, attempt: &Value) {
        self.0.push(attempt)
    }
    fn finish(self) -> Value {
        self.0.finish()
    }
}

struct ControlHostServices {
    comms: crate::extensions::communication::Comms,
    directory: PathBuf,
    history: pcs_adapters::history::History,
    media_store: pcs_infra::media::MediaStore,
    world: WorldState,
    database: std::sync::Weak<SqliteGraphLtm>,
    memory: std::sync::Weak<MemoryOrchestrator>,
    profile_writes: TaskTracker,
    registrar: Arc<ArenaRegistrar>,
    probe_client: reqwest::Client,
    offline: bool,
    clock: Arc<dyn TimeSource>,
    router: Option<Arc<ModelRouter>>,
    embedding: Value,
    /// `(provider_id, remote_name)` of the first embedder candidate at startup.
    boot_embedder: Option<(String, String)>,
}

/// Only a chat model may seed a generation probe; never an embedding or judge model.
fn default_probe_hint<'a>(
    routing: &'a ModelRoutingConfig,
    provider_id: &str,
    protocol: ProviderProtocol,
) -> Option<&'a str> {
    routing
        .models
        .iter()
        .find(|model| {
            model.provider == provider_id && model.effective_kind(protocol) == ModelKind::Chat
        })
        .map(|model| model.remote_name.as_str())
}

/// First `memory_embedder` candidate as `(model id, remote name, provider id)`.
fn first_embedder(table: &CompiledRoutingTable) -> Option<(String, String, String)> {
    let route = table.route_for(&ModelTaskRole::MemoryEmbedder)?;
    route.candidates.first().map(|candidate| {
        (
            candidate.model.id.clone(),
            candidate.model.remote_name.clone(),
            candidate.provider.id.clone(),
        )
    })
}

fn host_control_hooks(
    reload: ConfigReloadHandle,
    cancel: TaskCancellationHandle,
    services: ControlHostServices,
) -> ControlHooks {
    let services = Arc::new(services);
    let routing = services.clone();
    let usage = services.router.clone();
    let config_commands = reload.clone();
    ControlHooks {
        media: Some(Arc::new(services.media_store.clone())),
        reload: Arc::new(move || {
            let reload = reload.clone();
            Box::pin(async move { reload.reload().await })
        }),
        cancel_task: Arc::new(move |id| {
            let cancel = cancel.clone();
            Box::pin(async move { cancel.cancel(id).await })
        }),
        model_routing: Arc::new(move || routing.routing_status()),
        usage_summary: Arc::new(move || {
            json!(usage
                .as_ref()
                .map_or_else(UsageSnapshot::default, |router| router.usage_snapshot()))
        }),
        query: Arc::new(move |request| {
            let services = services.clone();
            let config = config_commands.clone();
            Box::pin(async move { services.query(config, request).await })
        }),
    }
}

impl ControlHostServices {
    async fn extended(
        &self,
        operation: pcs_adapters::control_plane::Operation,
        id: String,
        body: Value,
    ) -> Result<Value, ControlFailure> {
        use pcs_adapters::control_plane::Operation::*;
        let result = match operation {
            PortStatus | PortLogin | PortRespond | PortEnd | PortPoll | PortAccess => {
                self.comms.request(operation, &id, body).await
            }
            History | Billing | Rates | SetRates | Retention | SetRetention => {
                self.history.request(operation, body).await
            }
            Graph | Create | Revise => {
                let arena = body["arena_key"]
                    .as_str()
                    .ok_or_else(|| ControlFailure::Invalid(vec!["arena_key required".into()]))?
                    .to_owned();
                let cap = self
                    .registrar
                    .get_active_cap(&ArenaKey::from(arena.as_str()))
                    .ok_or_else(|| ControlFailure::NotFound("unknown arena".into()))?;
                let db = self.database.upgrade().ok_or_else(|| {
                    ControlFailure::Backend(PcsError::Cancelled("memory is stopping".into()))
                })?;
                let now = self.clock.unix_now();
                let op = match operation {
                    Graph => "graph",
                    Create => "create",
                    _ => "revise",
                };
                self.profile_writes
                    .spawn(async move {
                        db.control_request(op, &id, &arena, cap.clearance(), now, body)
                            .await
                    })
                    .await
                    .unwrap_or(Err(503))
            }
            op => {
                let name = match op {
                    Instances => "list",
                    Settings => "get",
                    Validate => "validate",
                    Save => "save",
                    Credential => "credentials",
                    Resource => "resources",
                    _ => return Err(ControlFailure::NotFound("unknown operation".into())),
                };
                let directory = self.directory.clone();
                let catalog = self.world.config.clone();
                self.profile_writes
                    .spawn(async move {
                        crate::extensions::settings::request(directory, catalog, name, &id, body)
                            .await
                    })
                    .await
                    .unwrap_or(Err(503))
            }
        };
        result.map_err(|status| match status {
            404 => ControlFailure::NotFound("item unavailable".into()),
            409 => ControlFailure::Conflict,
            503 => ControlFailure::Backend(PcsError::Cancelled("service unavailable".into())),
            500 => ControlFailure::Backend(PcsError::Storage("control storage unavailable".into())),
            _ => ControlFailure::Invalid(vec!["invalid request or reference".into()]),
        })
    }
    fn routing_status(&self) -> Value {
        let snapshot = self.world.config.load();
        let effective = snapshot.config.effective_model_routing();
        let providers = effective.providers.iter().filter_map(|spec| {
            let provider = resolve_provider(spec).ok()?;
            let mut endpoint = provider.endpoint.clone();
            if let Ok(mut url) = reqwest::Url::parse(&endpoint) {
                let _ = url.set_username("");
                let _ = url.set_password(None);
                url.set_query(None);
                url.set_fragment(None);
                endpoint = url.to_string();
            }
            if let Some(secret) = provider.resolve_api_key() { endpoint = endpoint.replace(&secret, "[redacted]"); }
            if let Some(secret) = provider.inline_api_key() { endpoint = endpoint.replace(secret, "[redacted]"); }
            Some(json!({"id":provider.id,"preset":spec.preset,"protocol":provider.protocol,"endpoint":endpoint,
                "api_key_env":provider.api_key_env,"auth_required":provider.auth_required,"credential_ready":provider.is_credential_ready(),"auth_source":provider.auth_source()}))
        }).collect::<Vec<_>>();
        let table = self
            .router
            .as_ref()
            .map(|router| router.current_table())
            .or_else(|| compile_routing_config(&snapshot.config).ok().map(Arc::new));
        let offline = self
            .router
            .as_ref()
            .map_or(true, |router| router.is_offline());
        let routes = table.iter().flat_map(|table| table.routes.iter()).map(|(role, route)| {
            let candidate = (!offline).then(|| route.candidates.iter().find(|c| c.provider.is_credential_ready())).flatten();
            let active = candidate.map(|c| c.model.id.as_str());
            let temp = route.spec.temperature.or_else(|| candidate.and_then(|c| c.model.temperature));
            let tokens = route.spec.max_output_tokens.or_else(|| candidate.and_then(|c| c.model.max_output_tokens));
            (role.clone(), json!({"models":route.spec.models,"active_model":active,"fallback_to_offline":route.spec.fallback_to_offline,
                "temperature":temp,"max_output_tokens":tokens}))
        }).collect::<serde_json::Map<_,_>>();
        let current = table.as_deref().and_then(first_embedder);
        let drift = current
            .as_ref()
            .map(|(_, remote_name, provider_id)| (provider_id.clone(), remote_name.clone()))
            != self.boot_embedder;
        let mut space = self.embedding.clone();
        if let Some(fields) = space.as_object_mut() {
            fields.insert(
                "current_model_id".into(),
                json!(current.as_ref().map(|c| &c.0)),
            );
            fields.insert(
                "current_remote_name".into(),
                json!(current.as_ref().map(|c| &c.1)),
            );
            fields.insert(
                "current_provider_id".into(),
                json!(current.as_ref().map(|c| &c.2)),
            );
            fields.insert("identity_drift".into(), json!(drift));
        }
        json!({"providers":providers,"routes":routes,"embedding_space":space})
    }

    /// Resolve the saved provider or an unsaved draft for `probe` and model discovery.
    /// A masked `[redacted]` key reuses the saved inline key only for the same HTTP origin.
    fn resolve_draft(
        &self,
        routing: &ModelRoutingConfig,
        id: &str,
        draft: Option<Value>,
    ) -> Result<(ProviderSpec, ResolvedProvider), ControlFailure> {
        let saved = routing.providers.iter().find(|spec| spec.id == id);
        let invalid = || ControlFailure::Invalid(vec!["invalid provider configuration".into()]);
        let spec = match draft {
            Some(value) => {
                let mut spec: ProviderSpec =
                    serde_json::from_value(value).map_err(|_| invalid())?;
                if spec.id != id {
                    return Err(invalid());
                }
                if spec.api_key.as_deref() == Some("[redacted]") {
                    let original = saved.ok_or_else(invalid)?;
                    spec.api_key = original.api_key.clone();
                    // A retained credential is scoped to the saved provider's HTTP origin.
                    if !self.offline && spec.api_key.is_some() {
                        let old = resolve_provider(original).map_err(|_| invalid())?;
                        let new = resolve_provider(&spec).map_err(|_| invalid())?;
                        if old.endpoint != new.endpoint
                            && reqwest::Url::parse(&old.endpoint).ok().map(|u| u.origin())
                                != reqwest::Url::parse(&new.endpoint).ok().map(|u| u.origin())
                        {
                            return Err(ControlFailure::Invalid(vec![
                                "supply a new credential when changing the provider origin".into(),
                            ]));
                        }
                    }
                }
                spec
            }
            None => saved
                .cloned()
                .ok_or_else(|| ControlFailure::NotFound("provider not found".into()))?,
        };
        let provider = resolve_provider(&spec).map_err(|_| invalid())?;
        Ok((spec, provider))
    }

    async fn probe(
        &self,
        id: &str,
        draft: Option<Value>,
        hint: Option<&str>,
    ) -> Result<Value, ControlFailure> {
        let routing = self.world.config.load().config.effective_model_routing();
        let (_, provider) = self.resolve_draft(&routing, id, draft)?;
        // Only a chat model may seed a generation probe; never an embedding or judge model.
        let hint = hint
            .filter(|s| !s.trim().is_empty())
            .or_else(|| default_probe_hint(&routing, id, provider.protocol));
        Ok(json!(
            probe_provider_connectivity(&self.probe_client, &provider, hint, self.offline).await
        ))
    }

    async fn provider_models(
        &self,
        id: &str,
        draft: Option<Value>,
    ) -> Result<Value, ControlFailure> {
        let routing = self.world.config.load().config.effective_model_routing();
        let (spec, provider) = self.resolve_draft(&routing, id, draft)?;
        Ok(json!(
            discover_provider_models(
                &self.probe_client,
                &provider,
                spec.preset.as_deref(),
                self.offline
            )
            .await
        ))
    }

    async fn query(
        &self,
        config: ConfigReloadHandle,
        request: ControlRequest,
    ) -> Result<Value, ControlFailure> {
        let database = || {
            self.database.upgrade().ok_or_else(|| {
                ControlFailure::Backend(PcsError::Cancelled("memory is stopping".into()))
            })
        };
        match request {
            ControlRequest::Extended {
                operation,
                id,
                body,
            } => self.extended(operation, id, body).await,
            ControlRequest::ConfigBundle => config
                .config(ConfigRequest::Bundle)
                .await
                .map_err(config_failure),
            ControlRequest::ConfigValidate { target, input } => config
                .reviewed(
                    ConfigRequest::Validate {
                        target,
                        toml: input.toml,
                        structured: input.structured,
                    },
                    Some(crate::extensions::settings::review(
                        self.directory.clone(),
                        false,
                        None,
                    )),
                )
                .await
                .map_err(config_failure),
            ControlRequest::ConfigApply {
                target,
                expected_version,
                input,
                plugin_confirmation,
            } => config
                .reviewed(
                    ConfigRequest::Apply {
                        target,
                        expected_version,
                        toml: input.toml,
                        structured: input.structured,
                    },
                    Some(crate::extensions::settings::review(
                        self.directory.clone(),
                        true,
                        plugin_confirmation,
                    )),
                )
                .await
                .map_err(config_failure),
            ControlRequest::ConfigProviderTest {
                provider_id,
                structured,
                model_hint,
            } => {
                self.probe(&provider_id, structured, model_hint.as_deref())
                    .await
            }
            ControlRequest::ConfigProviderModels {
                provider_id,
                structured,
            } => self.provider_models(&provider_id, structured).await,
            ControlRequest::MemoryOverview => {
                let db = database()?;
                let inventory = db
                    .inspect_inventory()
                    .await
                    .map_err(ControlFailure::Backend)?;
                let contexts = self.world.contexts.load();
                let execution = self.world.execution.load();
                let arenas = inventory
                    .arenas
                    .iter()
                    .chain(contexts.keys())
                    .chain(execution.action_space.keys())
                    .collect::<BTreeSet<_>>();
                let arenas = arenas
                    .into_iter()
                    .map(|key| {
                        let ctx = contexts.get(key);
                        let clearance = self
                            .registrar
                            .get_active_cap(key)
                            .map(|cap| cap.clearance().clone())
                            .or_else(|| {
                                ctx?.frozen_turns
                                    .iter()
                                    .map(|turn| turn.label.confidentiality.clone())
                                    .reduce(|a, b| a.join(&b))
                            });
                        json!({"arena_key":key,"arena_seq":ctx.map_or(0, |c| c.arena_seq),
                        "turns":ctx.map_or(0, |c| c.frozen_turns.len()), "clearance":clearance})
                    })
                    .collect::<Vec<_>>();
                let entities = inventory
                    .entities
                    .iter()
                    .map(|entity| entity_view(entity, &ConfidentialityScope::PrincipalPrivate))
                    .collect::<Vec<_>>();
                let disclosure_counts = Disclosure::ALL
                    .into_iter()
                    .zip(inventory.disclosure_counts)
                    .map(|(tier, count)| (tier.as_str().to_owned(), Value::from(count)))
                    .collect::<serde_json::Map<_, _>>();
                Ok(
                    json!({"arenas":arenas,"entities":entities,"stats":{"active_episodes":inventory.active_episodes,"invalidated_episodes":inventory.invalidated_episodes,
                    "disclosure_counts":disclosure_counts,
                    "entity_count":entities.len(),"embedding_dim":inventory.embedding_dim,
                    "valid_episodes":inventory.active_episodes,"offline_database":self.embedding["offline_database"]}}),
                )
            }
            ControlRequest::MemoryRecall {
                attachments,
                arena_key,
                clearance,
                query,
                limit,
                include_invalidated,
                as_agent,
                viewer_integrity,
            } => {
                let db = database()?;
                use pcs_core::ports::MediaIngress;
                let refs =
                    self.media_store
                        .save(attachments)
                        .await
                        .map_err(|error| match error {
                            PcsError::Config(message) => ControlFailure::Invalid(vec![message]),
                            other => ControlFailure::Backend(other),
                        })?;
                let inspection = db
                    .inspect_recall(
                        &RecallQuery {
                            attachments: &refs,
                            arena_key: &arena_key,
                            clearance: &clearance,
                            text: &query,
                            limit,
                            now: self.clock.unix_now(),
                            viewer_integrity,
                            mode: if as_agent {
                                RecallMode::Disclosure
                            } else {
                                RecallMode::Strict
                            },
                        },
                        include_invalidated,
                    )
                    .await;
                self.media_store.discard(&refs).await;
                let inspection = inspection.map_err(ControlFailure::Backend)?;
                let hits = inspection.hits.iter().map(|hit| {
                    let row = &hit.row;
                    let ep = &row.episode;
                    json!({"episode_id":ep.episode_id,"content":ep.content,"label":ep.label,
                        "arena_key":(hit.source_type != "seed_lore").then_some(&ep.arena_key),
                        "disclosure":ep.disclosure,"disclosure_decided_by":ep.disclosure_source,
                        "release":hit.release,"released_from":hit.released_from,
                        "salience":ep.base_salience,"score":hit.score,"ppr_score":hit.ppr_score,
                        "created_unix_ms":ep.created_unix_ms,"valid_from_unix_ms":ep.valid_from_unix_ms,
                        "invalidated_at":row.invalidated_at,"valid_until_unix_ms":row.invalidated_at,
                        "source_type":hit.source_type,"access_count":row.access_count,
                        "confidentiality":ep.label.confidentiality,"integrity":ep.label.integrity,
                        "linked_entities":ep.entity_ids,"entity_ids":ep.entity_ids})
                }).collect::<Vec<_>>();
                let entities = inspection
                    .entities
                    .iter()
                    .map(|entity| entity_view(entity, &clearance))
                    .collect::<Vec<_>>();
                Ok(
                    json!({"arena_key":arena_key,"clearance":clearance,"query":query,"hits":hits,"entities":entities,"activated_entities":inspection.activated_entities}),
                )
            }
            ControlRequest::MemoryEpisodeDisclosure { episode_id, tier } => {
                let db = database()?;
                let missing =
                    || ControlFailure::NotFound(format!("episode {episode_id} not found"));
                let (label, _) = db.episode_status(episode_id).ok_or_else(missing)?;
                let authority = SecurityLabel {
                    integrity: IntegrityLevel::PrincipalVerified,
                    confidentiality: label.confidentiality,
                };
                let at = db
                    .set_disclosure_as(episode_id, &authority, tier, self.clock.unix_now())
                    .await
                    .map_err(ControlFailure::Backend)?
                    .ok_or_else(missing)?;
                Ok(json!({"episode_id":episode_id, "tier":tier,
                    "decided_by":DisclosureSource::Principal, "updated_unix_ms":at}))
            }
            ControlRequest::MemoryReleases { limit } => {
                let rows = database()?
                    .list_releases(limit)
                    .await
                    .map_err(ControlFailure::Backend)?;
                let releases = rows.into_iter().map(|row| {
                    let preview: String = row.content.as_deref().unwrap_or_default().chars().take(120).collect();
                    json!({"release_id":row.release_id,"episode_id":row.episode_id,
                        "viewer_arena_key":row.viewer_arena_key,"release":row.release,
                        "released_unix_ms":row.released_unix_ms,"content_preview":preview,"label":row.label})
                }).collect::<Vec<_>>();
                Ok(json!({"releases":releases}))
            }
            ControlRequest::MemoryEpisodeInvalidate { episode_id, reason } => {
                let db = database()?;
                let missing =
                    || ControlFailure::NotFound(format!("episode {episode_id} not found"));
                let (label, _) = db.episode_status(episode_id).ok_or_else(missing)?;
                let authority = SecurityLabel {
                    integrity: IntegrityLevel::PrincipalVerified,
                    confidentiality: label.confidentiality,
                };
                let at = db
                    .invalidate_with_reason_as(
                        episode_id,
                        &authority,
                        self.clock.unix_now(),
                        reason,
                    )
                    .await
                    .map_err(ControlFailure::Backend)?
                    .ok_or_else(missing)?;
                Ok(json!({"episode_id":episode_id,"invalidated":true,"valid_until_unix_ms":at}))
            }
            ControlRequest::MemoryEntityUpsert { entity_id, payload } => {
                let db = database()?;
                let memory = self.memory.upgrade().ok_or_else(|| {
                    ControlFailure::Backend(PcsError::Cancelled("memory is stopping".into()))
                })?;
                let now = self.clock.unix_now();
                let entity = Entity {
                    entity_id: entity_id.as_str().into(),
                    canonical_name: payload.canonical_name,
                    aliases: payload.aliases,
                    hard_anchors: payload.hard_anchors,
                    baseline_style: payload.baseline_style,
                    public_profile: payload.public_profile,
                    scoped_facets: payload
                        .scoped_facets
                        .into_iter()
                        .map(|facet| {
                            (
                                facet.confidentiality,
                                EntityFacet {
                                    trust: facet.trust,
                                    warmth: facet.warmth,
                                    facet_summary: facet.facet_summary,
                                    updated_unix_ms: now,
                                },
                            )
                        })
                        .collect(),
                };
                let saved = self
                    .profile_writes
                    .spawn(async move { memory.upsert_profile(entity, &db).await })
                    .await
                    .map_err(|error| {
                        ControlFailure::Backend(PcsError::Storage(format!(
                            "profile worker: {error}"
                        )))
                    })?
                    .map_err(ControlFailure::Backend)?
                    .ok_or_else(|| {
                        if entity_id.starts_with("obs:") {
                            ControlFailure::Invalid(vec![
                                "观察身份由系统生成，不能新建或更换锚点。跨来源绑定请编辑登记实体。".into(),
                            ])
                        } else {
                            ControlFailure::Conflict
                        }
                    })?;
                Ok(entity_view(&saved, &ConfidentialityScope::PrincipalPrivate))
            }
        }
    }
}

fn config_failure(error: ConfigControlError) -> ControlFailure {
    match error {
        ConfigControlError::Conflict => ControlFailure::Conflict,
        ConfigControlError::Invalid(errors) => ControlFailure::Invalid(errors),
        ConfigControlError::Backend(error) => ControlFailure::Backend(error),
    }
}

fn entity_view(entity: &Entity, clearance: &ConfidentialityScope) -> Value {
    let preferred = entity
        .scoped_facets
        .get(clearance)
        .or_else(|| entity.scoped_facets.get(&ConfidentialityScope::Public));
    let facets = entity.visible_facets(clearance).map(|(scope, facet)| json!({"confidentiality":scope,"trust":facet.trust,
        "warmth":facet.warmth,"facet_summary":facet.facet_summary,"updated_unix_ms":facet.updated_unix_ms})).collect::<Vec<_>>();
    json!({"entity_id":entity.entity_id,"canonical_name":entity.canonical_name,"aliases":entity.aliases,
        "trust":preferred.map(|facet| facet.trust),"warmth":preferred.map(|facet| facet.warmth),"public_profile":entity.public_profile,"baseline_style":entity.baseline_style,
        "scoped_facets":facets,"hard_anchors":entity.hard_anchors})
}

fn config_error(context: &str, error: impl std::fmt::Display) -> PcsError {
    PcsError::Config(format!("{context}: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use pcs_core::{
        bus::{ControlEvent, SubscriberMailbox},
        clock::UnixMs,
        ports::{ToolCallScope, ToolHandler},
        schema::{
            Gear, JudgeInput, JudgeVerdict, ModelTaskRole, PerceptOriginClass, PerformativeSegment,
            SeedLoreFile, TurnRole, VerifiedOutcome,
        },
        security::{ArenaKey, ConfidentialityScope, IntegrityLevel, SecurityLabel},
    };
    use pcs_infra::mock_drivers::{MockCompletion, MockJudge};
    use pcs_modules::memory::sqlite_actor::SqliteStoreHandle;

    #[tokio::test]
    async fn offline_compactor_cannot_pass_an_empty_mock_object_as_an_archive(
    ) -> Result<(), PcsError> {
        let model = OfflineGenerator(DeterministicMockSuite::new(4)?.generator);
        let schema = json!({"type":"object","properties":{"topics":{"type":"array"}}});
        let result = model
            .generate(
                &GeneratorInput {
                    task: ModelTaskRole::MemoryCompactor,
                    prompt: "history",
                    response_schema: Some(&schema),
                    segments: None,
                    attachments: &[],
                },
                QoSClass::Background,
                CancellationToken::new(),
            )
            .await;
        assert!(matches!(
            result,
            Err(PcsError::Inference {
                retriable: false,
                ..
            })
        ));
        Ok(())
    }

    struct ScriptedJudge {
        intake: Arc<MockJudge>,
        retention: MockJudge,
    }

    impl JudgePort for ScriptedJudge {
        fn evaluate<'a>(
            &'a self,
            task: ModelTaskRole,
            input: &'a JudgeInput<'a>,
            qos: QoSClass,
        ) -> BoxFuture<'a, Result<JudgeVerdict, PcsError>> {
            // Only the public arena participates in this scripted conversation.
            // This fixture explicitly opts in to DMN in all three arenas.
            if task == ModelTaskRole::AttentionJudge
                && input
                    .percepts
                    .iter()
                    .all(|p| p.arena_key.as_ref() != "public")
            {
                return Box::pin(async {
                    Ok(JudgeVerdict {
                        gear: Gear::Gear0,
                        salience: 0.0,
                        ..choose("speak")
                    })
                });
            }
            let judge = if task == ModelTaskRole::MemoryRetentionJudge {
                &self.retention
            } else {
                &self.intake
            };
            judge.evaluate(task, input, qos)
        }
    }

    fn choose(action: &str) -> JudgeVerdict {
        JudgeVerdict {
            reception: None,
            affect_impulse: 0,
            salience: 1.0,
            gear: Gear::Gear1,
            gear_confidence: 1.0,
            needs_deep_recall: false,
            preferred_action_id: Some(action.into()),
            action_confidence: 1.0,
        }
    }

    fn completion(texts: &[&str], delay_per_segment: Duration) -> MockCompletion {
        MockCompletion {
            segments: texts
                .iter()
                .map(|text| PerformativeSegment {
                    text: (*text).into(),
                    affect_tag: None,
                })
                .collect(),
            delay_per_segment,
            usage_tokens: 0,
        }
    }

    async fn next_outcome(
        mailbox: &SubscriberMailbox,
    ) -> Result<VerifiedOutcome, Box<dyn std::error::Error>> {
        tokio::time::timeout(Duration::from_secs(6), async {
            while let Some(event) = mailbox.recv().await {
                if let ControlEvent::OutcomeVerified(outcome) = event.as_ref() {
                    return Ok(outcome.clone());
                }
            }
            Err("outcome inbox closed".into())
        })
        .await?
    }

    async fn config_fixture(root: &Path) -> Result<ProjectConfig, Box<dyn std::error::Error>> {
        let config = root.join("config");
        tokio::fs::create_dir_all(config.join("personas")).await?;
        let runtime = include_str!("../../../config/runtime.toml");
        let models = include_str!("../../../config/models.toml")
            .replace("dimension = 1536", "dimension = 4");
        tokio::fs::write(config.join("runtime.toml"), runtime).await?;
        tokio::fs::write(config.join("models.toml"), models).await?;
        tokio::fs::write(
            config.join("personas/default.toml"),
            include_str!("../../../config/personas/default.toml"),
        )
        .await?;
        tokio::fs::write(
            config.join("personas/default_seeds.toml"),
            include_str!("../../../config/personas/default_seeds.toml"),
        )
        .await?;
        Ok(ProjectConfig::load(&config.join("runtime.toml")).await?)
    }

    #[tokio::test]
    async fn first_start_uses_neutral_templates_and_persists_local_token(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let directory = tempfile::tempdir()?;
        let config = directory.path().join("config");
        let runtime = config.join("runtime.toml");
        assert!(ProjectConfig::load(&runtime).await.is_err());
        assert!(!config.exists());
        let project = ProjectConfig::load_or_initialize(&runtime).await?;
        assert_eq!(project.snapshot.persona.persona_id, "default");
        let [principal] = project.snapshot.seeds.seed_entities.as_slice() else {
            return Err("expected one bootstrap principal".into());
        };
        assert_eq!(principal.seed_id, "ent_principal");
        assert_eq!(principal.hard_anchors["cli"], "cli:principal");
        assert_eq!(principal.hard_anchors["control"], "control:principal");
        assert!(project.snapshot.seeds.seed_episodes.is_empty());
        assert!(config.join("models.toml").is_file());
        let persona_path = config.join("personas/default.toml");
        let customized = tokio::fs::read_to_string(&persona_path)
            .await?
            .replace("display_name = \"PCS\"", "display_name = \"Local Setup\"");
        tokio::fs::write(&persona_path, customized).await?;
        assert_eq!(
            ProjectConfig::load_or_initialize(&config)
                .await?
                .snapshot
                .persona
                .display_name,
            "Local Setup"
        );

        let database = directory.path().join("data/memory.sqlite");
        tokio::fs::create_dir_all(directory.path().join("data")).await?;
        let mut control = project.snapshot.config.control_plane;
        control.auth_token_env = format!("PCS_TEST_ABSENT_{}", uuid::Uuid::new_v4().simple());
        let path = database.with_file_name("control_token");
        assert!(!control_settings(&control, &database, false)
            .await?
            .has_bearer());
        assert!(!path.exists());
        assert!(control_settings(&control, &database, true)
            .await?
            .has_bearer());
        let token = tokio::fs::read_to_string(&path).await?;
        assert!(token.len() == 64 && token.bytes().all(|byte| byte.is_ascii_hexdigit()));
        assert!(control_settings(&control, &database, true)
            .await?
            .has_bearer());
        assert!(tokio::fs::read_to_string(&path).await? == token);
        Ok(())
    }

    #[tokio::test]
    async fn principal_configuration_cas_and_memory_scope() -> Result<(), Box<dyn std::error::Error>>
    {
        use pcs_core::ports::{EpisodeSource, LongTermEpisode, LongTermMemoryProvider};
        let directory = tempfile::tempdir()?;
        config_fixture(directory.path()).await?;
        let models = directory.path().join("config/models.toml");
        let original_models = tokio::fs::read_to_string(&models).await?.replacen(
            "api_key_env = \"PCS_LLM_API_KEY\"", "api_key_env = \"\"\napi_key = \"inline-config-sentinel\"\nextra_headers = { X-Example = \"header-secret-sentinel\" }", 1,
        );
        tokio::fs::write(&models, &original_models).await?;
        let project = ProjectConfig::load(&directory.path().join("config")).await?;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let url = format!("http://{address}");
        let settings = ControlSettings::new(address, Some("config-test-bearer".into()), true)?;
        let (_lines, input) = mpsc::channel(8);
        let (output, _delivery) = mpsc::unbounded_channel();
        let app = start_runtime(
            project,
            true,
            Input::Scripted {
                lines: input,
                delivered: output,
            },
            None,
            Some((settings, listener)),
            false,
        )
        .await?;
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(5))
            .build()?;
        let request = |method: reqwest::Method, path: &str| {
            client
                .request(method, format!("{url}/api/v1{path}"))
                .bearer_auth("config-test-bearer")
        };
        let status = reqwest::StatusCode::UNAUTHORIZED;
        for path in ["/config/bundle", "/memory/overview"] {
            assert_eq!(
                client
                    .get(format!("{url}/api/v1{path}"))
                    .send()
                    .await?
                    .status(),
                status
            );
        }
        assert_eq!(
            client
                .put(format!("{url}/api/v1/config/persona"))
                .json(&json!({}))
                .send()
                .await?
                .status(),
            status
        );
        assert_eq!(
            client
                .post(format!("{url}/api/v1/memory/recall"))
                .json(&json!({"arena_key":"public","query":""}))
                .send()
                .await?
                .status(),
            status
        );
        let anonymous = client
            .get(format!("{url}/api/v1/state"))
            .send()
            .await?
            .json::<Value>()
            .await?;
        assert!(anonymous.get("model_routing").is_none());
        let state = request(reqwest::Method::GET, "/state")
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?;
        assert_eq!(state["runtime"]["config_version"], 0);
        assert_eq!(
            state["runtime"]["identity_summary"],
            app.world.config.load().persona.identity_summary
        );
        assert_eq!(state["model_routing"]["embedding_space"]["dimension"], 4);
        assert_eq!(
            state["model_routing"]["providers"][0]["auth_source"],
            "inline"
        );
        assert!(!state.to_string().contains("inline-config-sentinel"));
        assert_eq!(state["usage_summary"]["total_calls"], 0);
        assert!(state["action_space"]["public"].is_array());
        let bundle = request(reqwest::Method::GET, "/config/bundle")
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?;
        assert_eq!(bundle["version"], 0);
        assert!(!bundle.to_string().contains("header-secret-sentinel"));
        assert!(!bundle.to_string().contains("inline-config-sentinel"));
        assert_eq!(
            bundle["parsed"]["models"]["providers"][0]["api_key"],
            "[redacted]"
        );
        assert_eq!(
            bundle["credential_status"]["openai_main"]["credential_configured"],
            true
        );
        assert_eq!(
            bundle["credential_status"]["openai_main"]["env_present"],
            false
        );
        assert!(bundle["presets"]
            .as_array()
            .is_some_and(|p| p.iter().any(|p| p["id"] == "openai")));
        let invalid_dim = original_models.replace("dimension = 4", "dimension = 5");
        let validation = request(reqwest::Method::POST, "/config/validate")
            .json(&json!({"target":"models","toml":invalid_dim}))
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?;
        assert_eq!(validation["valid"], false);
        assert!(validation["errors"]
            .to_string()
            .contains("memory_embedder.dimension"));
        assert_eq!(tokio::fs::read_to_string(&models).await?, original_models);
        let mut runtime = bundle["parsed"]["runtime"].clone();
        runtime["sqlite_path"] = json!("another-db.sqlite3");
        runtime["control_plane"]["bind_addr"] = json!("127.0.0.1:9876");
        runtime["control_plane"]["auth_token_env"] = json!("OTHER_TEST_TOKEN");
        let locked = request(reqwest::Method::PUT, "/config/runtime")
            .json(&json!({"expected_version":0,"structured":runtime}))
            .send()
            .await?;
        assert_eq!(locked.status(), reqwest::StatusCode::UNPROCESSABLE_ENTITY);
        let errors = locked.json::<Value>().await?["errors"].to_string();
        for field in [
            "sqlite_path",
            "control_plane.bind_addr",
            "control_plane.auth_token_env",
        ] {
            assert!(errors.contains(field));
        }
        let mut persona = bundle["parsed"]["persona"].clone();
        persona["display_name"] = json!("CAS test");
        let payload = json!({"expected_version":0,"structured":persona});
        let (left, right) = tokio::join!(
            request(reqwest::Method::PUT, "/config/persona")
                .json(&payload)
                .send(),
            request(reqwest::Method::PUT, "/config/persona")
                .json(&payload)
                .send()
        );
        let (left, right) = (left?, right?);
        let (winner, stale) = if left.status().is_success() {
            (left, right)
        } else {
            (right, left)
        };
        assert_eq!(
            winner.json::<Value>().await?,
            json!({"version":1,"applied":true})
        );
        assert_eq!(stale.status(), reqwest::StatusCode::CONFLICT);
        let state = request(reqwest::Method::GET, "/state")
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?;
        assert_eq!(state["runtime"]["display_name"], "CAS test");

        let mut edited = bundle["parsed"]["models"].clone();
        edited["providers"]
            .as_array_mut()
            .ok_or("missing providers")?
            .reverse();
        let apply = |version, document: &Value| {
            request(reqwest::Method::PUT, "/config/models")
                .json(&json!({"expected_version":version,"structured":document}))
        };
        let saved = apply(1, &edited)
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?;
        assert_eq!(saved["version"], 2);
        let configured = || {
            app.world
                .config
                .load()
                .config
                .model_routing
                .providers
                .iter()
                .find(|p| p.id == "openai_main")
                .and_then(|p| p.api_key.clone())
        };
        assert!(configured().as_deref() == Some("inline-config-sentinel"));
        let first = edited["providers"]
            .as_array_mut()
            .ok_or("missing providers")?
            .iter_mut()
            .find(|p| p["id"] == "openai_main")
            .ok_or("missing OpenAI provider")?;
        first["api_key"] = json!("inline-replacement-sentinel");
        let validated = request(reqwest::Method::POST, "/config/validate")
            .json(&json!({"target":"models","structured":edited}))
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?;
        assert_eq!(validated["valid"], true);
        assert!(!validated
            .to_string()
            .contains("inline-replacement-sentinel"));
        assert!(!validated.to_string().contains("inline-config-sentinel"));
        assert!(configured().as_deref() == Some("inline-config-sentinel"));
        let saved = apply(2, &edited)
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?;
        assert_eq!(saved["version"], 3);
        assert!(configured().as_deref() == Some("inline-replacement-sentinel"));
        assert!(tokio::fs::read_to_string(&models)
            .await?
            .contains("inline-replacement-sentinel"));

        let timestamp = UnixMs(1);
        let public_id = "00000000-0000-0000-0000-000000000001".parse()?;
        let private_id = "00000000-0000-0000-0000-000000000002".parse()?;
        for (id, arena, label, text) in [
            (
                public_id,
                "public",
                ConfidentialityScope::Public,
                "public archived test item",
            ),
            (
                private_id,
                "private",
                ConfidentialityScope::PrincipalPrivate,
                "private archived test item",
            ),
        ] {
            app.database
                .store_episode(LongTermEpisode {
                    attachments: Vec::new(),
                    episode_id: id,
                    arena_key: arena.into(),
                    disclosure: if label == ConfidentialityScope::Public {
                        Disclosure::Shareable
                    } else {
                        Disclosure::Discretionary
                    },
                    disclosure_source: DisclosureSource::Default,
                    label: SecurityLabel {
                        confidentiality: label,
                        integrity: IntegrityLevel::TrustedPeer,
                    },
                    source: EpisodeSource::DirectObserved,
                    confidence: 0.9,
                    base_salience: 0.7,
                    content: text.into(),
                    embedding: Some(vec![1.0, 0.0, 0.0, 0.0]),
                    created_unix_ms: timestamp,
                    valid_from_unix_ms: timestamp,
                    entity_ids: Vec::new(),
                })
                .await?;
            app.database.invalidate_episode(id, UnixMs(2)).await?;
        }
        let recall = |arena: &str, include_invalidated| {
            request(reqwest::Method::POST, "/memory/recall").json(&json!({"arena_key":arena,
            "query":"archived test item","include_invalidated":include_invalidated,"limit":100}))
        };
        let active = recall("public", false)
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?;
        assert!(!active["hits"].to_string().contains("archived test item"));
        let direct = recall("public", true)
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?;
        assert_eq!(direct["clearance"], "Public");
        let hits = direct["hits"].as_array().ok_or("missing recall hits")?;
        assert!(
            hits.iter()
                .any(|hit| hit["content"] == "public archived test item"
                    && hit["invalidated_at"] == 2)
        );
        assert!(!hits
            .iter()
            .any(|hit| hit["content"] == "private archived test item"));
        let private = recall("private", true)
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?;
        assert!(private["hits"]
            .to_string()
            .contains("private archived test item"));
        let overview = request(reqwest::Method::GET, "/memory/overview")
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?;
        assert_eq!(overview["stats"]["invalidated_episodes"], 2);
        assert_eq!(overview["stats"]["embedding_dim"], 4);
        let state = request(reqwest::Method::GET, "/state")
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?;
        assert_eq!(
            state["usage_summary"]["by_role"]["memory_embedder"]["calls"],
            3
        );
        assert_eq!(state["usage_summary"]["total_tokens"], 0);
        app.shutdown().await?;
        Ok(())
    }

    struct TestHost {
        app: AppRuntime,
        client: reqwest::Client,
        url: String,
        input: mpsc::Sender<String>,
    }

    impl TestHost {
        async fn start(
            project: ProjectConfig,
            offline: bool,
        ) -> Result<Self, Box<dyn std::error::Error>> {
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let addr = listener.local_addr()?;
            let settings = ControlSettings::new(addr, Some("integration-token".into()), false)?;
            let (input, lines) = mpsc::channel(4);
            let (delivered, _) = mpsc::unbounded_channel();
            let app = start_runtime(
                project,
                offline,
                Input::Scripted { lines, delivered },
                None,
                Some((settings, listener)),
                false,
            )
            .await?;
            Ok(Self {
                app,
                client: reqwest::Client::builder().no_proxy().build()?,
                url: format!("http://{addr}/api/v1"),
                input,
            })
        }

        fn request(&self, method: reqwest::Method, path: &str) -> reqwest::RequestBuilder {
            self.client
                .request(method, format!("{}{path}", self.url))
                .bearer_auth("integration-token")
        }
    }

    #[tokio::test]
    async fn cli_and_control_principal_match_shipped_and_bootstrap_seeds_without_shells(
    ) -> Result<(), Box<dyn std::error::Error>> {
        for seeded in [true, false] {
            let dir = tempfile::tempdir()?;
            let mut project = config_fixture(dir.path()).await?;
            if !seeded {
                let root = dir.path().join("config");
                tokio::fs::write(
                    root.join("personas/default_seeds.toml"),
                    include_str!("../../../config/bootstrap/personas/default_seeds.toml"),
                )
                .await?;
                project = ProjectConfig::load(&root).await?;
            }
            let host = TestHost::start(project, true).await?;
            let mut changed = host.app.world.contexts.subscribe();
            host.input.send("cli anchor check".into()).await?;
            host.request(reqwest::Method::POST, "/control/percept")
                .json(&json!({"arena_key":"group","content":"control anchor check"}))
                .send()
                .await?
                .error_for_status()?;
            tokio::time::timeout(Duration::from_secs(3), async {
                loop {
                    let contexts = host.app.world.contexts.load();
                    if [("public", "cli:principal"), ("group", "control:principal")]
                        .iter()
                        .all(|(arena, anchor)| {
                            contexts.get(&ArenaKey::from(*arena)).is_some_and(|window| {
                                window
                                    .frozen_turns
                                    .iter()
                                    .any(|turn| turn.sender_anchor.as_deref() == Some(*anchor))
                            })
                        })
                    {
                        break;
                    }
                    changed.changed().await?;
                }
                Ok::<_, tokio::sync::watch::error::RecvError>(())
            })
            .await??;
            let contexts = host.app.world.contexts.load();
            for arena in ["public", "group"] {
                let profiles = &contexts[&ArenaKey::from(arena)].entities;
                let (id, name) = if seeded {
                    ("ent_owner_default", "本地委托人")
                } else {
                    ("ent_principal", "委托人")
                };
                assert_eq!(profiles.len(), 1);
                assert_eq!(
                    profiles[&pcs_core::schema::EntityId::from(id)].canonical_name,
                    name
                );
            }
            host.app.shutdown().await?;
        }
        Ok(())
    }

    // These two tests exercise non-private DMN, including after a control-plane reload.
    async fn all_arena_fixture(root: &Path) -> Result<ProjectConfig, Box<dyn std::error::Error>> {
        let project = config_fixture(root).await?;
        let path = project.directory.join("personas/default.toml");
        let persona = tokio::fs::read_to_string(&path).await?.replacen(
            "[dynamics_prior]",
            "[dynamics_prior]\ndmn_private_only = false",
            1,
        );
        // These two MC-1 tests exercise timer-only admission and reward on technical success.
        let legacy = persona
            .split("[dynamics_prior.motivation]")
            .next()
            .ok_or("persona")?;
        tokio::fs::write(path, legacy).await?;
        let project = ProjectConfig::load(&project.directory).await?;
        assert!(project.snapshot.persona.dynamics_prior.motivation.is_none());
        assert!(!project.snapshot.persona.dynamics_prior.dmn_private_only);
        Ok(project)
    }

    #[tokio::test(start_paused = true)]
    async fn opted_in_dmn_uses_peer_in_public_and_group_and_principal_in_private(
    ) -> Result<(), Box<dyn std::error::Error>> {
        tokio::time::resume();
        let dir = tempfile::tempdir()?;
        let project = all_arena_fixture(dir.path()).await?;
        let idle = project
            .snapshot
            .persona
            .dynamics_prior
            .dmn_idle_threshold_ms;
        let host = TestHost::start(project, true).await?;
        let mut events = host.app.control.telemetry().subscribe();
        tokio::time::pause();
        tokio::time::advance(Duration::from_millis(idle + 1000)).await;
        // The mind tick saves to the native SQLite writer before emitting DMN.
        // Advance the idle interval only, then give that writer real wall time.
        tokio::time::resume();
        let levels = tokio::time::timeout(Duration::from_secs(15), async {
            let mut levels = std::collections::BTreeMap::new();
            while levels.len() < 3 {
                if let pcs_core::bus::TelemetryEvent::PerceptStamped {
                    arena_key,
                    origin_class: PerceptOriginClass::InternalDmn,
                    integrity,
                    ..
                } = events.recv().await?.as_ref()
                {
                    levels.insert(arena_key.to_string(), *integrity);
                }
            }
            Ok::<_, tokio::sync::broadcast::error::RecvError>(levels)
        })
        .await??;
        assert_eq!(levels["public"], IntegrityLevel::TrustedPeer);
        assert_eq!(levels["group"], IntegrityLevel::TrustedPeer);
        assert_eq!(levels["private"], IntegrityLevel::PrincipalVerified);
        host.app.shutdown().await?;
        Ok(())
    }

    #[tokio::test]
    async fn provider_probe_uses_saved_and_masked_keys_without_writing_config(
    ) -> Result<(), Box<dyn std::error::Error>> {
        use reqwest::{Method, StatusCode};
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        let dir = tempfile::tempdir()?;
        config_fixture(dir.path()).await?;
        let upstream = TcpListener::bind("127.0.0.1:0").await?;
        let endpoint = format!("http://{}/v1", upstream.local_addr()?);
        let models = dir.path().join("config/models.toml");
        let secret = "test-only-probe-credential";
        let document = tokio::fs::read_to_string(&models).await?.replacen(
            "api_key_env = \"PCS_LLM_API_KEY\"",
            &format!("api_key_env = \"\"\napi_key = \"{secret}\"\nendpoint = \"{endpoint}\""),
            1,
        );
        tokio::fs::write(&models, &document).await?;
        let fixture = TestHost::start(
            ProjectConfig::load(&dir.path().join("config")).await?,
            false,
        )
        .await?;
        let server = tokio::spawn(async move {
            for _ in 0..2 {
                let (socket, _) = upstream.accept().await?;
                let mut conn = BufReader::new(socket);
                let mut line = String::new();
                conn.read_line(&mut line).await?;
                assert!(line.starts_with("GET /v1/models "));
                let mut authenticated = false;
                loop {
                    line.clear();
                    let bytes = conn.read_line(&mut line).await?;
                    if bytes == 0 || line == "\r\n" {
                        break;
                    }
                    if let Some((name, value)) = line.split_once(':') {
                        authenticated |= name.eq_ignore_ascii_case("authorization")
                            && value.trim() == format!("Bearer {secret}");
                    }
                }
                assert!(authenticated);
                conn.get_mut()
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                    .await?;
            }
            Ok::<_, std::io::Error>(())
        });
        let path = "/config/providers/test";
        for data in [
            json!({"provider_id":"openai_main"}),
            json!({"provider_id":"openai_main","structured":{"id":"openai_main","preset":"openai","endpoint":endpoint,"api_key_env":"","api_key":"[redacted]"}}),
        ] {
            let value = fixture
                .request(Method::POST, path)
                .json(&data)
                .send()
                .await?
                .error_for_status()?
                .json::<Value>()
                .await?;
            assert_eq!(value["ok"], true);
            assert_eq!(value["mode"], "live");
            assert!(value["latency_ms"].is_u64() && !value.to_string().contains(secret));
        }
        server.await??;
        for (data, status) in [
            (json!({"provider_id":"absent"}), StatusCode::NOT_FOUND),
            (
                json!({"provider_id":"openai_main","structured":{"id":"different"}}),
                StatusCode::UNPROCESSABLE_ENTITY,
            ),
        ] {
            assert_eq!(
                fixture
                    .request(Method::POST, path)
                    .json(&data)
                    .send()
                    .await?
                    .status(),
                status
            );
        }
        assert_eq!(*fixture.app.world.config.subscribe().borrow(), 0);
        assert_eq!(tokio::fs::read_to_string(&models).await?, document);
        fixture.app.shutdown().await?;
        Ok(())
    }

    #[test]
    fn default_probe_hint_never_selects_embedding_or_judge_models(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let routing: ModelRoutingConfig = serde_json::from_value(json!({
            "providers": [{"id":"p","preset":"openai","auth_required":false}],
            "models": [
                {"id":"embed","provider":"p","remote_name":"emb","kind":"embedding","dimension":4},
                {"id":"legacy_embed","provider":"p","remote_name":"legacy-emb","capabilities":["embedding"],"dimension":4},
                {"id":"other","provider":"q","remote_name":"other-chat"},
                {"id":"chat","provider":"p","remote_name":"the-chat","kind":"chat"}
            ]
        }))?;
        assert_eq!(
            default_probe_hint(&routing, "p", ProviderProtocol::OpenAiCompat),
            Some("the-chat")
        );
        let judge_only: ModelRoutingConfig = serde_json::from_value(json!({
            "models": [{"id":"jev","provider":"p","remote_name":"jev-latest","capabilities":["system_one"]}]
        }))?;
        assert_eq!(
            default_probe_hint(&judge_only, "p", ProviderProtocol::TypesafeJev),
            None
        );
        let embedding_only: ModelRoutingConfig = serde_json::from_value(json!({
            "models": [{"id":"embed","provider":"p","remote_name":"emb","kind":"embedding","dimension":4}]
        }))?;
        assert_eq!(
            default_probe_hint(&embedding_only, "p", ProviderProtocol::OpenAiCompat),
            None
        );
        Ok(())
    }

    #[tokio::test]
    async fn provider_model_discovery_reuses_probe_credential_rules_and_never_writes(
    ) -> Result<(), Box<dyn std::error::Error>> {
        use reqwest::{Method, StatusCode};
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        let dir = tempfile::tempdir()?;
        config_fixture(dir.path()).await?;
        let upstream = TcpListener::bind("127.0.0.1:0").await?;
        let endpoint = format!("http://{}/v1", upstream.local_addr()?);
        let models = dir.path().join("config/models.toml");
        let secret = "test-only-discovery-credential";
        let document = tokio::fs::read_to_string(&models).await?.replacen(
            "api_key_env = \"PCS_LLM_API_KEY\"",
            &format!("api_key_env = \"\"\napi_key = \"{secret}\"\nendpoint = \"{endpoint}\""),
            1,
        );
        tokio::fs::write(&models, &document).await?;
        let fixture = TestHost::start(
            ProjectConfig::load(&dir.path().join("config")).await?,
            false,
        )
        .await?;
        let server = tokio::spawn(async move {
            for _ in 0..2 {
                let (socket, _) = upstream.accept().await?;
                let mut conn = BufReader::new(socket);
                let mut line = String::new();
                conn.read_line(&mut line).await?;
                assert!(line.starts_with("GET /v1/models "));
                let mut authenticated = false;
                loop {
                    line.clear();
                    let bytes = conn.read_line(&mut line).await?;
                    if bytes == 0 || line == "\r\n" {
                        break;
                    }
                    if let Some((name, value)) = line.split_once(':') {
                        authenticated |= name.eq_ignore_ascii_case("authorization")
                            && value.trim() == format!("Bearer {secret}");
                    }
                }
                assert!(authenticated);
                let body = r#"{"data":[{"id":"demo-chat"},{"id":"demo-embed-large"}]}"#;
                conn.get_mut()
                    .write_all(
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        )
                        .as_bytes(),
                    )
                    .await?;
            }
            Ok::<_, std::io::Error>(())
        });
        let path = "/config/providers/models";
        for data in [
            json!({"provider_id":"openai_main"}),
            json!({"provider_id":"openai_main","structured":{"id":"openai_main","preset":"openai","endpoint":endpoint,"api_key_env":"","api_key":"[redacted]"}}),
        ] {
            let value = fixture
                .request(Method::POST, path)
                .json(&data)
                .send()
                .await?
                .error_for_status()?
                .json::<Value>()
                .await?;
            assert_eq!(
                (value["ok"].clone(), value["mode"].as_str()),
                (json!(true), Some("live"))
            );
            assert_eq!(value["source"], "provider");
            assert_eq!(value["models"][0]["remote_name"], "demo-chat");
            assert_eq!(value["models"][0]["kind"], "chat");
            assert_eq!(value["models"][1]["kind"], "embedding");
            assert_eq!(value["models"][1]["kind_source"], "heuristic");
            assert!(!value.to_string().contains(secret));
        }
        server.await??;
        // A masked key must not follow the provider to another origin, and nothing is sent.
        let moved = fixture
            .request(Method::POST, path)
            .json(&json!({"provider_id":"openai_main","structured":{
                "id":"openai_main","preset":"openai","endpoint":"http://127.0.0.1:9/v1",
                "api_key_env":"","api_key":"[redacted]"}}))
            .send()
            .await?;
        assert_eq!(moved.status(), StatusCode::UNPROCESSABLE_ENTITY);
        assert!(!moved.text().await?.contains(secret));
        for (data, status) in [
            (json!({"provider_id":"absent"}), StatusCode::NOT_FOUND),
            (
                json!({"provider_id":"openai_main","structured":{"id":"different"}}),
                StatusCode::UNPROCESSABLE_ENTITY,
            ),
        ] {
            assert_eq!(
                fixture
                    .request(Method::POST, path)
                    .json(&data)
                    .send()
                    .await?
                    .status(),
                status
            );
        }
        assert_eq!(*fixture.app.world.config.subscribe().borrow(), 0);
        assert_eq!(tokio::fs::read_to_string(&models).await?, document);
        fixture.app.shutdown().await?;
        Ok(())
    }

    #[tokio::test]
    async fn forced_offline_discovery_lists_the_builtin_catalog_without_network(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let fixture = TestHost::start(config_fixture(dir.path()).await?, true).await?;
        let value = fixture
            .request(reqwest::Method::POST, "/config/providers/models")
            .json(&json!({"provider_id":"openai_main"}))
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?;
        assert_eq!(
            (value["ok"].clone(), value["mode"].as_str()),
            (json!(true), Some("offline"))
        );
        assert_eq!(value["source"], "registry");
        assert_eq!(value["models"][0]["remote_name"], "text-embedding-3-large");
        let state = fixture
            .request(reqwest::Method::GET, "/state")
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?;
        let space = &state["model_routing"]["embedding_space"];
        assert_eq!(space["current_model_id"], "openai_embed_small");
        assert_eq!(space["current_remote_name"], "text-embedding-3-small");
        assert_eq!(space["current_provider_id"], "openai_main");
        assert_eq!(space["identity_drift"], false);
        fixture.app.shutdown().await?;
        Ok(())
    }

    #[tokio::test]
    async fn recall_source_types_survive_restart_and_seed_manifest_replacement(
    ) -> Result<(), Box<dyn std::error::Error>> {
        use pcs_core::ports::{EpisodeSource, LongTermEpisode, LongTermMemoryProvider};

        async fn projected(
            host: &TestHost,
        ) -> Result<std::collections::BTreeMap<uuid::Uuid, String>, Box<dyn std::error::Error>>
        {
            let json = host
                .request(reqwest::Method::POST, "/memory/recall")
                .json(&json!({"arena_key":"public","query":"","limit":32}))
                .send()
                .await?
                .error_for_status()?
                .json::<Value>()
                .await?;
            json["hits"]
                .as_array()
                .ok_or("missing recall hits")?
                .iter()
                .map(|hit| {
                    let id = uuid::Uuid::parse_str(
                        hit["episode_id"].as_str().ok_or("missing episode ID")?,
                    )?;
                    assert_eq!(
                        hit["arena_key"].is_null(),
                        hit["source_type"] == "seed_lore"
                    );
                    Ok((
                        id,
                        hit["source_type"]
                            .as_str()
                            .ok_or("missing source")?
                            .to_owned(),
                    ))
                })
                .collect()
        }

        let dir = tempfile::tempdir()?;
        let host = TestHost::start(config_fixture(dir.path()).await?, true).await?;
        let initial = projected(&host).await?;
        let seed = *initial
            .iter()
            .find(|(_, source)| source.as_str() == "seed_lore")
            .ok_or("missing seed origin")?
            .0;
        let ordinary = uuid::Uuid::now_v7();
        let inferred = uuid::Uuid::now_v7();
        let content = host.app.world.config.load().seeds.seed_episodes[0]
            .content
            .clone();
        for (id, source) in [
            (ordinary, EpisodeSource::DirectObserved),
            (inferred, EpisodeSource::SelfInferred),
        ] {
            host.app
                .database
                .store_episode(LongTermEpisode {
                    attachments: Vec::new(),
                    episode_id: id,
                    source,
                    disclosure: Disclosure::Shareable,
                    disclosure_source: DisclosureSource::Default,
                    content: content.clone(),
                    arena_key: "seed".into(),
                    label: SecurityLabel {
                        integrity: IntegrityLevel::PrincipalVerified,
                        confidentiality: ConfidentialityScope::Public,
                    },
                    confidence: 1.0,
                    base_salience: 0.75,
                    embedding: None,
                    created_unix_ms: UnixMs(10),
                    valid_from_unix_ms: UnixMs(10),
                    entity_ids: Vec::new(),
                })
                .await?;
        }
        let before = projected(&host).await?;
        assert_eq!(before[&ordinary], "verified_turn");
        assert_eq!(before[&inferred], "self_inferred");
        host.app.shutdown().await?;
        tokio::fs::write(
            dir.path().join("config/personas/default_seeds.toml"),
            "seed_entities = []\nseed_episodes = []\n",
        )
        .await?;
        let reopened =
            TestHost::start(ProjectConfig::load(&dir.path().join("config")).await?, true).await?;
        let after = projected(&reopened).await?;
        assert_eq!(after[&seed], "seed_lore");
        assert_eq!(after, before);
        reopened.app.shutdown().await?;
        Ok(())
    }

    #[tokio::test]
    async fn disclosure_inspection_override_and_audit_share_the_live_store(
    ) -> Result<(), Box<dyn std::error::Error>> {
        use pcs_core::ports::{EpisodeSource, LongTermEpisode, LongTermMemoryProvider};
        use reqwest::Method;

        let dir = tempfile::tempdir()?;
        let host = TestHost::start(config_fixture(dir.path()).await?, true).await?;
        let id = uuid::Uuid::now_v7();
        let text = "远航日记".repeat(35);
        host.app
            .database
            .store_episode(LongTermEpisode {
                attachments: vec![],
                episode_id: id,
                arena_key: "private".into(),
                label: SecurityLabel {
                    integrity: IntegrityLevel::PrincipalVerified,
                    confidentiality: ConfidentialityScope::PrincipalPrivate,
                },
                source: EpisodeSource::DirectObserved,
                content: text.clone(),
                confidence: 1.0,
                base_salience: 0.9,
                created_unix_ms: UnixMs(10),
                valid_from_unix_ms: UnixMs(10),
                embedding: None,
                entity_ids: vec![],
                disclosure: Disclosure::Sealed,
                disclosure_source: DisclosureSource::Default,
            })
            .await?;
        let inspect = |as_agent: bool, viewer: &str| {
            host.request(Method::POST, "/memory/recall")
                .json(&json!({"arena_key":"public","query":"远航日记",
                    "as_agent":as_agent,"viewer_integrity":viewer}))
        };
        let overview = || host.request(Method::GET, "/memory/overview");
        let audit = || host.request(Method::GET, "/memory/releases?limit=1");
        let uid = json!(id);
        for (agent, viewer) in [(false, "TrustedPeer"), (true, "UntrustedExternal")] {
            let result = inspect(agent, viewer)
                .send()
                .await?
                .error_for_status()?
                .json::<Value>()
                .await?;
            assert!(!result["hits"]
                .as_array()
                .ok_or("no hits array")?
                .iter()
                .any(|hit| hit["episode_id"] == uid));
        }
        let before = overview()
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?;
        assert_eq!(before["stats"]["disclosure_counts"]["sealed"], 1);
        let result = inspect(true, "TrustedPeer")
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?;
        let pointer = result["hits"]
            .as_array()
            .ok_or("no hits array")?
            .iter()
            .find(|hit| hit["episode_id"] == uid)
            .ok_or("no sealed hit")?;
        assert_eq!(pointer["content"], "");
        assert_eq!(pointer["release"], "pointer");
        assert_eq!(pointer["released_from"], "PrincipalPrivate");
        assert_eq!(pointer["arena_key"], "private");
        assert_eq!(pointer["disclosure"], "sealed");
        assert!(!result.to_string().contains(&text));

        let receipt = host
            .request(Method::PUT, &format!("/memory/episodes/{id}/disclosure"))
            .json(&json!({"tier":"shareable"}))
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?;
        assert_eq!(receipt["decided_by"], "principal");
        assert_eq!(receipt["episode_id"], uid);
        assert!(receipt["updated_unix_ms"].is_i64());
        let result = inspect(true, "TrustedPeer")
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?;
        let hit = result["hits"]
            .as_array()
            .ok_or("no hits array")?
            .iter()
            .find(|hit| hit["episode_id"] == uid)
            .ok_or("override not reflected")?;
        assert_eq!(hit["release"], "shareable");
        assert_eq!(hit["disclosure_decided_by"], "principal");
        assert_eq!(hit["content"], text);
        // SQLite starts at one on insertion. Neither inspection may advance it.
        assert_eq!(pointer["access_count"], 1);
        assert_eq!(hit["access_count"], pointer["access_count"]);
        let after = overview()
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?;
        assert_eq!(after["stats"]["disclosure_counts"]["sealed"], 0);
        assert_eq!(
            audit()
                .send()
                .await?
                .error_for_status()?
                .json::<Value>()
                .await?["releases"],
            json!([])
        );

        host.app
            .database
            .recall_bundle(&RecallQuery {
                attachments: &[],
                arena_key: &ArenaKey::from("public"),
                clearance: &ConfidentialityScope::Public,
                text: "远航日记",
                limit: 10,
                now: UnixMs(100),
                viewer_integrity: IntegrityLevel::TrustedPeer,
                mode: RecallMode::Disclosure,
            })
            .await?;
        let log = audit()
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?;
        let event = &log["releases"][0];
        assert_eq!(event["release"], "shareable");
        assert_eq!(event["episode_id"], uid);
        assert_eq!(event["viewer_arena_key"], "public");
        assert_eq!(event["label"]["confidentiality"], "PrincipalPrivate");
        assert_eq!(event["content_preview"], "远航日记".repeat(30));
        host.app.shutdown().await?;
        Ok(())
    }

    #[tokio::test]
    async fn memory_corrections_update_indexes_and_project_dual_recall(
    ) -> Result<(), Box<dyn std::error::Error>> {
        use pcs_core::ports::{EpisodeSource, LongTermEpisode, LongTermMemoryProvider};
        use reqwest::{Method, StatusCode};
        let dir = tempfile::tempdir()?;
        let fixture = TestHost::start(config_fixture(dir.path()).await?, true).await?;
        let probe = fixture
            .request(Method::POST, "/config/providers/test")
            .json(&json!({"provider_id":"openai_main"}))
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?;
        assert_eq!(probe["mode"], "offline");
        let edit = json!({"canonical_name":"海雀","aliases":["puffin"],"hard_anchors":{"cli":"dock-18"},
        "baseline_style":"简洁","public_profile":"船友","scoped_facets":[
            {"confidentiality":"Public","trust":0.4,"warmth":0.5,"facet_summary":"public-facet"},
            {"confidentiality":"PrincipalPrivate","trust":0.8,"warmth":0.7,"facet_summary":"private-facet"}
        ]});
        let entity_path = "/memory/entities/friend-18";
        let apply = |path: &str, data: &Value| fixture.request(Method::PUT, path).json(data).send();
        let entity = apply(entity_path, &edit)
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?;
        assert_eq!(entity["baseline_style"], "简洁");
        assert_eq!(entity["scoped_facets"].as_array().map(Vec::len), Some(2));
        let initial_private = entity["scoped_facets"]
            .as_array()
            .and_then(|rows| {
                rows.iter()
                    .find(|row| row["confidentiality"] == "PrincipalPrivate")
            })
            .cloned()
            .ok_or("missing initial private facet")?;
        let mut race = edit.clone();
        race["hard_anchors"] = json!({"cli": "test-exclusive-account"});
        let (a, b) = tokio::join!(
            apply("/memory/entities/race-a", &race),
            apply("/memory/entities/race-b", &race)
        );
        let statuses = [a?.status(), b?.status()];
        assert!(statuses.contains(&StatusCode::OK) && statuses.contains(&StatusCode::CONFLICT));
        let conflict_path = "/memory/entities/other-id";
        assert_eq!(
            apply(conflict_path, &edit).await?.status(),
            StatusCode::CONFLICT
        );
        // Both spellings are resolvable in memory. A renamed platform key
        // must not reserve the same speaker under an alternate spelling.
        for alias in ["dock-18", "cli:dock-18"] {
            let mut collision = edit.clone();
            collision["hard_anchors"] = json!({"other": alias});
            assert_eq!(
                apply(conflict_path, &collision).await?.status(),
                StatusCode::CONFLICT
            );
        }
        fixture.request(Method::POST,"/control/percept").json(&json!({"arena_key":"public","content":"看到海雀","sender_anchor":"dock-18","as_integrity":"TrustedPeer"})).send().await?.error_for_status()?;
        tokio::time::sleep(Duration::from_millis(5)).await;
        let mut updated = edit.clone();
        updated["public_profile"] = json!("港口来客");
        updated["scoped_facets"] = json!([
            {"confidentiality":"PrincipalPrivate","trust":0.8,"warmth":0.7,"facet_summary":"private-facet"}
        ]);
        let entity = apply(entity_path, &updated)
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?;
        assert_eq!(entity["scoped_facets"], json!([initial_private]));
        let arena = ArenaKey::from("public");
        let entity_id = pcs_core::schema::EntityId::from("friend-18");
        let mounted = &fixture.app.world.contexts.load()[&arena].entities[&entity_id];
        assert_eq!(mounted.public_profile, "港口来客");
        assert!(!mounted
            .scoped_facets
            .contains_key(&ConfidentialityScope::Public));
        let stored_entity = fixture
            .app
            .database
            .inspect_inventory()
            .await?
            .entities
            .into_iter()
            .find(|item| item.entity_id == entity_id)
            .ok_or("missing stored entity")?;
        assert_eq!(stored_entity.scoped_facets.len(), 1);
        assert!(!stored_entity
            .scoped_facets
            .contains_key(&ConfidentialityScope::Public));
        let id = uuid::Uuid::now_v7();
        let label = SecurityLabel {
            integrity: IntegrityLevel::TrustedPeer,
            confidentiality: ConfidentialityScope::Public,
        };
        fixture
            .app
            .database
            .store_episode(LongTermEpisode {
                attachments: Vec::new(),
                episode_id: id,
                arena_key: arena,
                disclosure: Disclosure::Shareable,
                disclosure_source: DisclosureSource::Default,
                label: label.clone(),
                source: EpisodeSource::DirectObserved,
                content: "在港口遇到海雀".into(),
                confidence: 1.0,
                base_salience: 0.8,
                created_unix_ms: UnixMs(10),
                valid_from_unix_ms: UnixMs(11),
                embedding: Some(vec![1.0, 0.0, 0.0, 0.0]),
                entity_ids: vec![entity_id],
            })
            .await?;
        let recall = |history| {
            fixture
                .request(Method::POST, "/memory/recall")
                .json(&json!({"arena_key":"public","query":"海雀","include_invalidated":history}))
        };
        let active = recall(false)
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?;
        let hit = active["hits"]
            .as_array()
            .ok_or("missing hits")?
            .iter()
            .find(|h| h["episode_id"] == id.to_string())
            .ok_or("no live episode")?;
        assert!(hit["ppr_score"].as_f64().is_some_and(|s| s > 0.0));
        assert_eq!(hit["valid_from_unix_ms"], 11);
        assert!(hit["valid_until_unix_ms"].is_null());
        assert_eq!(hit["entity_ids"], hit["linked_entities"]);
        assert_eq!(hit["label"], json!(label));
        assert_eq!(hit["access_count"], 1);
        assert_eq!(hit["source_type"], "verified_turn");
        assert!(active["activated_entities"]
            .as_array()
            .ok_or("no activation")?
            .iter()
            .any(|e| e["entity_id"] == "friend-18"
                && e["canonical_name"] == "海雀"
                && e["ppr_score"].as_f64().is_some_and(|s| s > 0.0)));
        assert!(!active.to_string().contains("private-facet"));
        let invalidate = |id| {
            fixture
                .request(Method::POST, &format!("/memory/episodes/{id}/invalidate"))
                .json(&json!({}))
                .send()
        };
        assert_eq!(
            invalidate(uuid::Uuid::new_v4()).await?.status(),
            StatusCode::NOT_FOUND
        );
        let closed = invalidate(id)
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?;
        assert_eq!(closed["invalidated"], true);
        assert_eq!(
            closed,
            invalidate(id)
                .await?
                .error_for_status()?
                .json::<Value>()
                .await?
        );
        assert!(!recall(false)
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?["hits"]
            .to_string()
            .contains(&id.to_string()));
        let history = recall(true)
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?;
        let row = history["hits"]
            .as_array()
            .ok_or("no history")?
            .iter()
            .find(|r| r["episode_id"] == id.to_string())
            .ok_or("no expired row")?;
        assert_eq!(row["ppr_score"], 0.0);
        assert_eq!(row["valid_until_unix_ms"], closed["valid_until_unix_ms"]);
        let overview = fixture
            .request(Method::GET, "/memory/overview")
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?;
        assert!(overview["arenas"]
            .as_array()
            .ok_or("missing arenas")?
            .iter()
            .any(|a| a["arena_key"] == "public"
                && a["clearance"] == "Public"
                && a["turns"].as_u64().is_some_and(|t| t >= 1)));
        assert_eq!(
            overview["stats"]["valid_episodes"],
            overview["stats"]["active_episodes"]
        );
        let snapshot = fixture
            .request(Method::GET, "/state")
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?;
        assert_eq!(
            overview["stats"]["offline_database"],
            snapshot["model_routing"]["embedding_space"]["offline_database"]
        );
        fixture.app.shutdown().await?;
        Ok(())
    }

    #[tokio::test]
    async fn notebook_worker_routes_due_reminders_after_five_seconds_with_their_labels(
    ) -> Result<(), Box<dyn std::error::Error>> {
        use pcs_core::bus::TelemetryEvent;
        let dir = tempfile::tempdir()?;
        let fixture = TestHost::start(config_fixture(dir.path()).await?, true).await?;
        let mut events = fixture.app.control.telemetry().subscribe();
        let group = ArenaKey::from("group");
        let scopes = [
            ("group", ConfidentialityScope::ArenaScoped(group)),
            ("private", ConfidentialityScope::PrincipalPrivate),
        ];
        // This uses the production wall clock. Schedule a real future
        // deadline and check that the five-second poll does not run early.
        let due = TokioWallClock::new().unix_now().0 + 1_000;
        for (name, clearance) in &scopes {
            fixture
                .app
                .notebook
                .invoke(
                    json!({"operation":"add","title":name,"body":"按约跟进","due_unix_ms":due}),
                    ToolCallScope {
                        arena_key: (*name).into(),
                        caller_label: SecurityLabel {
                            confidentiality: clearance.clone(),
                            integrity: IntegrityLevel::TrustedPeer,
                        },
                        target_clearance: clearance.clone(),
                        cancel_token: CancellationToken::new(),
                    },
                )
                .await?;
        }
        tokio::time::sleep(Duration::from_secs(4)).await;
        assert!(fixture.app.world.contexts.load().values().all(|c| !c
            .frozen_turns
            .iter()
            .any(|t| t.content.contains("[待办到期提醒]"))));
        let mut seen = BTreeSet::new();
        tokio::time::timeout(Duration::from_secs(2), async {
            while seen.len() != scopes.len() {
                let event = events.recv().await?;
                if let TelemetryEvent::PerceptStamped {
                    arena_key,
                    origin_class: PerceptOriginClass::InternalDmn,
                    integrity,
                    confidentiality,
                    ..
                } = event.as_ref()
                {
                    if let Some((name, clearance)) =
                        scopes.iter().find(|(name, _)| *name == arena_key.as_ref())
                    {
                        assert_eq!(*integrity, IntegrityLevel::TrustedPeer);
                        assert_eq!(confidentiality, clearance);
                        let wanted = format!("[待办到期提醒] {name}: 按约跟进");
                        let state = fixture.app.world.contexts.load();
                        assert!(state[arena_key]
                            .frozen_turns
                            .iter()
                            .any(|t| t.content == wanted && t.label.confidentiality == *clearance));
                        seen.insert(arena_key.clone());
                    }
                }
            }
            Ok::<_, tokio::sync::broadcast::error::RecvError>(())
        })
        .await??;
        assert!(fixture
            .app
            .notebook
            .claim_due_entries(TokioWallClock::new().unix_now())
            .await?
            .is_empty());
        fixture.app.shutdown().await?;
        Ok(())
    }

    #[tokio::test]
    async fn feedback_observed_even_in_silence_then_corrected_and_restored(
    ) -> Result<(), Box<dyn std::error::Error>> {
        use pcs_core::{
            feedback::EvidenceSource,
            schema::{GoalProgress, GoalStatus, Reception, TemporalGoal},
        };
        use pcs_modules::memory::MindCheckpoint;
        use reqwest::{Method, StatusCode};
        use uuid::Uuid;
        let dir = tempfile::tempdir()?;
        let project = config_fixture(dir.path()).await?;
        let opts = || SqliteOptions {
            path: project.sqlite_path.clone(),
            embedding_model_id: "proof".into(),
            embedding_dim: 4,
            read_connections: 1,
        };
        let wall = TokioWallClock::new().unix_now();
        let (store, _) = SqliteStoreHandle::open(opts(), SeedLoreFile::default(), wall).await?;
        let goal = Uuid::now_v7();
        store
            .save_mind_checkpoint(MindCheckpoint {
                slow_fatigue: 0.,
                agency: Default::default(),
                interactions: Default::default(),
                root_drives: project.snapshot.persona.dynamics_prior.setpoints,
                emotion_traces: vec![],
                saved_unix_ms: wall,
                temporal_goals: vec![TemporalGoal {
                    progress: GoalProgress {
                        id: goal,
                        arena: Some("public".into()),
                        ..Default::default()
                    },
                    description: "Verify a delivery".into(),
                    target_entity_id: None,
                    due_unix_ms: None,
                    origin_label: SecurityLabel {
                        confidentiality: ConfidentialityScope::Public,
                        integrity: IntegrityLevel::TrustedPeer,
                    },
                }],
            })
            .await?;
        store.close().await;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let settings = ControlSettings::new(addr, Some("integration-token".into()), true)?;
        let mock = DeterministicMockSuite::new(4)?;
        mock.judge.enqueue(Ok(choose("speak")));
        mock.judge.enqueue(Ok(JudgeVerdict {
            gear: Gear::Gear0,
            salience: 0.,
            reception: Some(Reception::Decline),
            ..choose("speak")
        }));
        mock.generator
            .enqueue(Ok(completion(&["Delivered."], Duration::ZERO)));
        let drivers = Drivers {
            router: None,
            judge: Arc::new(ScriptedJudge {
                intake: mock.judge,
                retention: MockJudge::default(),
            }),
            generator: mock.generator,
            embedder: mock.embedder,
            embedding_id: "proof".into(),
            embedding_dim: 4,
            offline_database: false,
        };
        let (input, lines) = mpsc::channel(4);
        let (delivered, mut audible) = mpsc::unbounded_channel();
        let app = start_runtime(
            ProjectConfig::load(&project.directory).await?,
            true,
            Input::Scripted { lines, delivered },
            Some(drivers),
            Some((settings, listener)),
            false,
        )
        .await?;
        let host = TestHost {
            app,
            client: reqwest::Client::builder().no_proxy().build()?,
            url: format!("http://{addr}/api/v1"),
            input,
        };
        let send = |text: &str| {
            host.request(Method::POST, "/control/percept")
            .json(&json!({"arena_key":"public","content":text,"sender_anchor":"test:one","as_integrity":"TrustedPeer"})).send()
        };
        let mut changes = host.app.world.mind.subscribe();
        let audit = host.app.control.subscribe("feedback-test")?;
        send("Can we discuss this?").await?.error_for_status()?;
        let task = next_outcome(&audit).await?.task_id;
        assert_eq!(audible.try_recv()?.as_str(), "Delivered.");
        tokio::time::timeout(Duration::from_secs(4), async {
            while host.app.world.mind.load().interactions.get(task).is_none() {
                changes.changed().await?;
            }
            Ok::<_, tokio::sync::watch::error::RecvError>(())
        })
        .await??;
        assert_eq!(
            host.app.world.mind.load().temporal_goals[0].progress.status,
            GoalStatus::Active
        );
        send("I would rather stop here.")
            .await?
            .error_for_status()?;
        tokio::time::timeout(Duration::from_secs(4), async {
            while !host
                .app
                .world
                .mind
                .load()
                .interactions
                .get(task)
                .is_some_and(|a| a.revision == 1)
            {
                changes.changed().await?;
            }
            Ok::<_, tokio::sync::watch::error::RecvError>(())
        })
        .await??;
        let current = host.app.world.mind.load();
        let first = current.interactions.get(task).ok_or("missing attempt")?;
        let assessment = first.assessment.as_ref().ok_or("no Gear0 evidence")?;
        assert_eq!(assessment.source, EvidenceSource::Interpretation);
        assert_eq!(assessment.reception, Some(Reception::Decline));
        assert!(audible.try_recv().is_err());
        let path = "/control/feedback";
        let report = json!({"id":Uuid::now_v7(),"task_id":task,"revision":1,"reception":"welcome"});
        for p in [path, "/control/goals/evidence"] {
            assert_eq!(
                host.client
                    .put(format!("{}{p}", host.url))
                    .json(&report)
                    .send()
                    .await?
                    .status(),
                StatusCode::UNAUTHORIZED
            );
        }
        let put = |p: &str, body: Value| host.request(Method::PUT, p).json(&body).send();
        assert_eq!(put(path, report.clone()).await?.status(), StatusCode::OK);
        assert_eq!(put(path, report).await?.status(), StatusCode::CONFLICT);
        assert_eq!(
            put(
                path,
                json!({"task_id":task,"revision":2,"id":Uuid::now_v7()})
            )
            .await?
            .status(),
            StatusCode::UNPROCESSABLE_ENTITY
        );
        let evidence = "/control/goals/evidence";
        let proof = Uuid::now_v7();
        let fulfilled =
            json!({"id":proof,"goal":goal,"revision":1,"task_id":task,"result":"fulfilled"});
        assert_eq!(
            put(evidence, fulfilled.clone()).await?.status(),
            StatusCode::OK
        );
        assert_eq!(
            put(evidence, fulfilled).await?.status(),
            StatusCode::CONFLICT
        );
        let now = host.app.world.mind.load();
        let p = &now.temporal_goals[0].progress;
        assert_eq!(p.status, GoalStatus::Completed);
        assert_eq!(p.estimates[0].observations, vec![(proof, true)]);
        assert_eq!(
            put(
                evidence,
                json!({"id":Uuid::now_v7(),"goal":goal,"revision":2,"result":{"retract":proof}})
            )
            .await?
            .status(),
            StatusCode::OK
        );
        host.app.shutdown().await?;
        let (store, _) = SqliteStoreHandle::open(opts(), SeedLoreFile::default(), wall).await?;
        let cp = store.load_mind_checkpoint().await?.ok_or("no checkpoint")?;
        store.close().await;
        assert_eq!(cp.temporal_goals[0].progress.status, GoalStatus::Active);
        assert!(cp.temporal_goals[0].progress.credits.is_empty());
        let saved = cp
            .interactions
            .get(task)
            .ok_or("missing checkpoint attempt")?;
        assert_eq!(saved.revision, 2);
        assert_eq!(
            saved.assessment.as_ref().and_then(|v| v.reception),
            Some(Reception::Welcome)
        );
        assert_eq!(cp.interactions.attempts.len(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn restart_restores_final_mind_checkpoint_with_elapsed_wall_time(
    ) -> Result<(), Box<dyn std::error::Error>> {
        use pcs_core::{clock::MonoMs, schema::EmotionTrace};
        use pcs_modules::mind::step_dcbf_exact;
        let dir = tempfile::tempdir()?;
        let fixture = TestHost::start(config_fixture(dir.path()).await?, true).await?;
        let path = fixture.app.database_path.clone();
        let prior = fixture
            .app
            .world
            .config
            .load()
            .persona
            .dynamics_prior
            .clone();
        fixture.app.shutdown().await?;
        let wall = TokioWallClock::new();
        let (store, _) = SqliteStoreHandle::open(
            SqliteOptions {
                path,
                embedding_model_id: "pcs-mock:4".into(),
                embedding_dim: 4,
                read_connections: 1,
            },
            SeedLoreFile::default(),
            wall.unix_now(),
        )
        .await?;
        let mut saved = store
            .load_mind_checkpoint()
            .await?
            .ok_or("shutdown did not flush checkpoint")?;
        let roots = [0.31, 0.35, 0.75, 0.62];
        saved.root_drives = roots.into();
        saved.saved_unix_ms = UnixMs(wall.unix_now().0 - 60_000);
        saved.emotion_traces = vec![EmotionTrace {
            evaluation: None,
            causal_summary: "before restart".into(),
            origin_label: SecurityLabel {
                confidentiality: ConfidentialityScope::PrincipalPrivate,
                integrity: IntegrityLevel::TrustedPeer,
            },
            initial_intensity: 0.8,
            created_mono_ms: MonoMs(999_000),
            half_life_ms: 60_000,
        }];
        store.save_mind_checkpoint(saved.clone()).await?;
        store.close().await;
        let before = wall.unix_now();
        let again =
            TestHost::start(ProjectConfig::load(&dir.path().join("config")).await?, true).await?;
        let mind = again.app.world.mind.load();
        let after = wall.unix_now();
        let elapsed = |time: UnixMs| (time.0 - saved.saved_unix_ms.0) as f64 / 1000.0;
        let lo = step_dcbf_exact(roots, [0.0; 4], elapsed(before), &prior);
        let hi = step_dcbf_exact(roots, [0.0; 4], elapsed(after), &prior);
        for (i, actual) in <[f64; 4]>::from(mind.root_drives).into_iter().enumerate() {
            assert!((lo[i].min(hi[i]) - 1e-10..=lo[i].max(hi[i]) + 1e-10).contains(&actual));
        }
        let trace = &mind.emotion_traces[0];
        assert_eq!(trace.origin_label, saved.emotion_traces[0].origin_label);
        assert!((0.8 * 0.5_f64.powf(elapsed(after) / 60.0) - 1e-10
            ..=0.8 * 0.5_f64.powf(elapsed(before) / 60.0) + 1e-10)
            .contains(&trace.initial_intensity));
        assert_eq!(trace.created_mono_ms, mind.updated_mono_ms);
        again.app.shutdown().await?;
        Ok(())
    }

    #[tokio::test]
    async fn app_restart_restores_window_before_next_percept(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let directory = tempfile::tempdir()?;
        config_fixture(directory.path()).await?;
        let arena = ArenaKey::from("public");
        for (index, line) in ["first physical input", "input after restart"]
            .into_iter()
            .enumerate()
        {
            let project = ProjectConfig::load(&directory.path().join("config")).await?;
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let settings = ControlSettings::new(listener.local_addr()?, None, false)?;
            let (sender, lines) = mpsc::channel(4);
            let (delivered, _receiver) = mpsc::unbounded_channel();
            let app = start_runtime(
                project,
                true,
                Input::Scripted { lines, delivered },
                None,
                Some((settings, listener)),
                false,
            )
            .await?;
            if index == 1 {
                let restored = app.world.contexts.load();
                assert_eq!(restored[&arena].arena_seq, 1);
                assert_eq!(
                    restored[&arena].frozen_turns[0].content,
                    "first physical input"
                );
            }
            sender.send(line.to_string()).await?;
            let mut changed = app.world.contexts.subscribe();
            tokio::time::timeout(Duration::from_secs(4), async {
                loop {
                    if app
                        .world
                        .contexts
                        .load()
                        .get(&arena)
                        .is_some_and(|ctx| ctx.arena_seq == index as u64 + 1)
                    {
                        return Ok::<_, tokio::sync::watch::error::RecvError>(());
                    }
                    changed.changed().await?;
                }
            })
            .await??;
            let frozen = app.world.contexts.load()[&arena].frozen_turns.clone();
            assert!(frozen.iter().any(|turn| turn.content == line
                && turn.arena_seq == index as u64 + 1
                && turn.sender_anchor.as_deref() == Some("cli:principal")));
            app.shutdown().await?;
        }
        Ok(())
    }

    struct RecordingGenerator {
        inner: Arc<MockGenerator>,
        first_speech: std::sync::OnceLock<String>,
    }

    impl GeneratorPort for RecordingGenerator {
        fn generate<'a>(
            &'a self,
            input: &'a GeneratorInput<'a>,
            qos: QoSClass,
            cancel: CancellationToken,
        ) -> BoxFuture<'a, Result<GenerationOutput, PcsError>> {
            self.inner.generate(input, qos, cancel)
        }
        fn stream<'a>(
            &'a self,
            input: &'a GeneratorInput<'a>,
            qos: QoSClass,
            cancel: CancellationToken,
        ) -> BoxFuture<'a, Result<SegmentStream, PcsError>> {
            self.first_speech.get_or_init(|| input.prompt.to_owned());
            self.inner.stream(input, qos, cancel)
        }
    }

    #[tokio::test(start_paused = true)]
    async fn test_full_lifecycle_chat_dmn_interrupt_and_slow_sse(
    ) -> Result<(), Box<dyn std::error::Error>> {
        // Network handshakes and the native SQLite thread use real time. Only
        // the idle interval is advanced virtually.
        tokio::time::resume();
        let directory = tempfile::tempdir()?;
        let project = all_arena_fixture(directory.path()).await?;
        let clock = Arc::new(TokioWallClock::new());
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}", listener.local_addr()?);
        let settings = ControlSettings::new(
            listener.local_addr()?,
            Some("stage5-test-key".into()),
            false,
        )?;
        let mock = DeterministicMockSuite::new(4)?;
        mock.judge.enqueue(Ok(JudgeVerdict {
            reception: None,
            affect_impulse: 3,
            ..choose("speak")
        }));
        mock.generator
            .enqueue(Ok(completion(&["Initial reply."], Duration::ZERO)));
        let generator = Arc::new(RecordingGenerator {
            inner: mock.generator.clone(),
            first_speech: Default::default(),
        });
        let drivers = Drivers {
            router: None,
            judge: Arc::new(ScriptedJudge {
                intake: mock.judge.clone(),
                retention: MockJudge::default(),
            }),
            generator: generator.clone(),
            embedder: mock.embedder,
            embedding_id: "stage5-mock".into(),
            embedding_dim: 4,
            offline_database: false,
        };
        let (lines, input) = mpsc::channel(8);
        let (output, mut delivered) = mpsc::unbounded_channel();
        let app = start_runtime(
            project,
            true,
            Input::Scripted {
                lines: input,
                delivered: output,
            },
            Some(drivers),
            Some((settings, listener)),
            false,
        )
        .await?;
        let audit = app.control.subscribe("end-to-end-audit")?;
        let state = app.world.clone();
        let path = app.database_path.clone();
        let key = ArenaKey::from("public");
        let prior = state.config.load().persona.dynamics_prior.clone();
        let web = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(3))
            .build()?;
        let rebinding = web
            .get(format!("{url}/api/v1/state"))
            .header("Host", "non-loopback.example")
            .send()
            .await?;
        assert_eq!(rebinding.status(), reqwest::StatusCode::FORBIDDEN);
        let reload = || {
            web.post(format!("{url}/api/v1/control/reload"))
                .bearer_auth("stage5-test-key")
                .header("Content-Type", "application/json")
                .body("{}")
        };
        let activated = reload()
            .send()
            .await?
            .error_for_status()?
            .json::<serde_json::Value>()
            .await?;
        assert_eq!(activated["version"], 1);
        let before = state.config.load();
        tokio::fs::write(directory.path().join("config/runtime.toml"), "[corrupted").await?;
        let rejected = reload().send().await?;
        assert_eq!(rejected.status(), reqwest::StatusCode::UNPROCESSABLE_ENTITY);
        assert!(Arc::ptr_eq(&before, &state.config.load()));
        let slow_sse = web
            .get(format!("{url}/api/v1/events/stream"))
            .send()
            .await?;
        assert_eq!(slow_sse.status(), reqwest::StatusCode::OK);

        let seed = app
            .notebook
            .invoke(
                json!({"operation":"add","title":"Verify adapter wiring"}),
                ToolCallScope {
                    arena_key: key.clone(),
                    caller_label: SecurityLabel {
                        confidentiality: ConfidentialityScope::Public,
                        integrity: IntegrityLevel::PrincipalVerified,
                    },
                    target_clearance: ConfidentialityScope::Public,
                    cancel_token: CancellationToken::new(),
                },
            )
            .await?;
        assert_eq!(seed.content["status"], "pending");
        lines
            .send("Please acknowledge this message.".into())
            .await?;
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(4), delivered.recv())
                .await?
                .as_deref(),
            Some("Initial reply.")
        );
        let first = next_outcome(&audit).await?;
        assert!(first.succeeded);
        let contexts = state.contexts.load();
        let prompt = generator
            .first_speech
            .get()
            .ok_or("missing first speech prompt")?;
        let inner = prompt
            .split_once("<inner-context>")
            .and_then(|(_, tail)| tail.split_once("</inner-context>"))
            .ok_or("missing inner context in the same turn")?
            .0;
        assert!(inner.contains("带有明显情绪波动或紧迫感"));
        let inferred = contexts[&key]
            .inferred_other_state
            .as_ref()
            .ok_or("missing assessed state")?;
        assert_eq!(
            inferred.entity_id.as_ref().map(AsRef::as_ref),
            Some("ent_owner_default")
        );
        assert_eq!(inferred.baseline_deviation, 0.75);
        assert_eq!(inferred.label, first.label);
        assert_eq!(first.trigger_seq, 1);
        assert_eq!(first.arena_key, key);
        let missing = web
            .post(format!(
                "{url}/api/v1/control/tasks/{}/cancel",
                first.task_id
            ))
            .bearer_auth("stage5-test-key")
            .header("Content-Type", "application/json")
            .body("{}")
            .send()
            .await?;
        assert_eq!(missing.status(), reqwest::StatusCode::NOT_FOUND);

        mock.judge.enqueue(Ok(choose("tool/notebook")));
        mock.generator
            .enqueue(Ok(completion(&[r#"{"operation":"list"}"#], Duration::ZERO)));
        let mut telemetry = app.control.telemetry().subscribe();
        tokio::time::pause();
        tokio::time::advance(Duration::from_millis(prior.dmn_idle_threshold_ms + 250)).await;
        tokio::time::resume();
        tokio::time::timeout(Duration::from_secs(6), async {
            loop {
                let event = telemetry.recv().await?;
                if matches!(event.as_ref(), pcs_core::bus::TelemetryEvent::PerceptStamped {
                    arena_key, origin_class: PerceptOriginClass::InternalDmn, ..
                } if arena_key == &key)
                {
                    break Ok::<_, tokio::sync::broadcast::error::RecvError>(());
                }
            }
        })
        .await??;
        let baseline = state.mind.load().root_drives.certainty;
        let checked = next_outcome(&audit).await?;
        assert!(checked.succeeded);
        assert_eq!(checked.trigger_seq, 2);
        let output = checked
            .report
            .and_then(|report| report.tool_output)
            .ok_or("DMN did not call Notebook")?;
        assert_eq!(
            output.content["entries"][0]["title"],
            "Verify adapter wiring"
        );
        tokio::time::timeout(Duration::from_secs(3), async {
            while state.mind.load().root_drives.certainty <= baseline {
                tokio::task::yield_now().await;
            }
        })
        .await?;

        mock.judge.enqueue(Ok(choose("speak")));
        mock.generator.enqueue(Ok(completion(
            &["Last delivered prefix.", "Unplayed suffix."],
            Duration::from_secs(1),
        )));
        lines
            .send("A second message before shutdown.".into())
            .await?;
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), delivered.recv())
                .await?
                .as_deref(),
            Some("Last delivered prefix.")
        );
        // Leave SSE unread and leave speech waiting for its next segment.
        // The shutdown path must still publish, verify and persist this partial action.
        tokio::time::timeout(Duration::from_secs(8), app.shutdown()).await??;
        drop(slow_sse);
        let last = next_outcome(&audit).await?;
        assert!(!last.succeeded);
        assert_eq!(last.trigger_seq, 3);
        let receipt = last
            .report
            .and_then(|report| report.delivery)
            .ok_or("missing interrupted receipt")?;
        assert!(receipt.interrupted);
        assert_eq!(
            receipt
                .delivered_segments
                .iter()
                .map(|segment| segment.text.as_str())
                .collect::<Vec<_>>(),
            ["Last delivered prefix."]
        );
        assert!(delivered.try_recv().is_err());
        assert!(state.execution.load().running_tasks.is_empty());
        assert_eq!(
            state.contexts.load()[&key]
                .frozen_turns
                .iter()
                .filter(|turn| turn.role == TurnRole::Assistant)
                .map(|turn| turn.content.as_str())
                .collect::<Vec<_>>(),
            ["Initial reply.", "Last delivered prefix."]
        );
        let (db, snapshot) = SqliteStoreHandle::open(
            SqliteOptions {
                path,
                embedding_model_id: "stage5-mock".into(),
                embedding_dim: 4,
                read_connections: 1,
            },
            SeedLoreFile::default(),
            UnixMs(clock.unix_now().0),
        )
        .await?;
        assert!(snapshot
            .episodes
            .iter()
            .any(|row| row.episode.content == "[user:cli:principal] Please acknowledge this message.\n[assistant] Initial reply."));
        assert!(snapshot
            .episodes
            .iter()
            .any(|row| row.episode.content == "[user:cli:principal] A second message before shutdown.\n[assistant] Last delivered prefix."));
        assert!(snapshot
            .episodes
            .iter()
            .any(|row| row.episode.content.contains("Verify adapter wiring")));
        assert!(snapshot
            .episodes
            .iter()
            .all(|row| !row.episode.content.contains("Unplayed suffix.")));
        db.close().await;
        assert!(!std::iter::from_fn(|| audit.try_recv())
            .any(|event| matches!(event.as_ref(), ControlEvent::OutcomeVerified(_))));
        Ok(())
    }

    mod plugin_tests {
        use super::*;
        use pcs_core::{
            action_ctx::ActionContext,
            plugin::{
                Plugin, PluginContext, PluginExports, PluginIngress, PluginManifest, PluginSensor,
                PLUGIN_API_VERSION,
            },
            ports::CapabilityPlugin,
            schema::{
                ActionDescriptor, ActionEnvelope, ActionExecutionReport, ArenaTrackView,
                MediaUpload,
            },
        };

        mod communication;
        mod composition;

        // Directly signed waves isolate the action, authority and playback paths from model choice.
        #[tokio::test]
        #[ignore = "set PCS_VOICE_PACKAGE to a trusted, locally built .pcsp"]
        async fn native_voice_replay() -> Result<(), Box<dyn std::error::Error>> {
            use pcs_core::{
                clock::MonoMs,
                schema::{ConsciousWave, TurnRole},
            };
            use uuid::Uuid;
            let dir = tempfile::tempdir()?;
            let project = config_fixture(dir.path()).await?;
            let root = dir.path().join("config");
            let kit = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../plugin-kit");
            let package = std::env::var("PCS_VOICE_PACKAGE")?;
            let manage = |args: &[&str]| -> Result<Value, Box<dyn std::error::Error>> {
                let out = std::process::Command::new("python")
                    .current_dir(&kit)
                    .args(["-B", "pcs_plugin.py", "--config"])
                    .arg(&root)
                    .args(args)
                    .output()?;
                assert!(
                    out.status.success(),
                    "{}",
                    String::from_utf8_lossy(&out.stderr)
                );
                Ok(serde_json::from_slice(&out.stdout)?)
            };
            let info = manage(&["inspect", &package])?;
            let sha = info["sha256"].as_str().ok_or("digest")?;
            manage(&["install", &package, "--sha256", sha])?;
            let settings = dir.path().join("voice.json");
            for (name, provider) in [("a", "replay-moss"), ("b", "replay-gpt")] {
                std::fs::write(
                    &settings,
                    json!({"provider":provider,"record_dir":dir.path()}).to_string(),
                )?;
                manage(&[
                    "enable",
                    name,
                    "--sha256",
                    sha,
                    "--trust-code",
                    "--arena",
                    "public",
                    "--observe",
                    "--action",
                    "converse",
                    "--resource",
                    "converse=speech",
                    "--project",
                    "style",
                    "--project",
                    "mood",
                    "--project",
                    "memories",
                    "--project",
                    "decisions",
                    "--settings",
                    settings.to_str().ok_or("path")?,
                ])?;
            }
            crate::extensions::preflight(root.clone()).await?;
            let host = TestHost::start(project, true).await?;
            let key = ArenaKey::from("public");
            let cap = host
                .app
                .replay_host
                .arena_registrar
                .get_active_cap(&key)
                .ok_or("arena")?;
            let audit = host.app.control.subscribe("voice-audit")?;
            let actions = tokio::time::timeout(Duration::from_secs(15), async {
                loop {
                    let list = host.app.world.execution.load().action_space[&key].clone();
                    if list
                        .iter()
                        .filter(|a| a.action_id.as_ref().starts_with("ext."))
                        .count()
                        == 2
                    {
                        break list;
                    }
                    tokio::time::sleep(Duration::from_millis(30)).await;
                }
            })
            .await?;
            let sign = |name: &str,
                        integrity: IntegrityLevel|
             -> Result<Uuid, Box<dyn std::error::Error>> {
                let a = actions
                    .iter()
                    .find(|a| a.action_id.as_ref().starts_with(name))
                    .ok_or("action")?;
                assert_eq!(a.track_id.as_ref().map(AsRef::as_ref), Some("speech"));
                let task_id = Uuid::new_v4();
                host.app
                    .control
                    .publish(ControlEvent::ConsciousBroadcast(ConsciousWave {
                        identity: None,
                        deliberation: None,
                        wave_id: Uuid::new_v4(),
                        arena_cap: cap.clone(),
                        effective_label: SecurityLabel {
                            integrity,
                            confidentiality: ConfidentialityScope::Public,
                        },
                        gear: Gear::Gear2,
                        needs_deep_recall: false,
                        trigger_seq: 0,
                        trigger_tail: Arc::from([]),
                        mono_ts: MonoMs(1),
                        actions: vec![ActionEnvelope {
                            task_id,
                            action_id: a.action_id.clone(),
                            track_id: a.track_id.clone(),
                            args: json!({}),
                            cancel_tasks: vec![],
                        }],
                    }))?;
                Ok(task_id)
            };
            let unsigned = sign("ext.a.", IntegrityLevel::UntrustedExternal)?;
            let mut rejected = vec![unsigned];
            for name in ["ext.a.", "ext.b."] {
                let task = sign(name, IntegrityLevel::PrincipalVerified)?;
                tokio::time::timeout(Duration::from_secs(4), async {
                    while !host
                        .app
                        .world
                        .execution
                        .load()
                        .running_tasks
                        .contains_key(&task)
                    {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                })
                .await?;
                rejected.push(sign("speak", IntegrityLevel::PrincipalVerified)?);
                let outcome = loop {
                    let o = next_outcome(&audit).await?;
                    assert!(!rejected.contains(&o.task_id));
                    if o.task_id == task {
                        break o;
                    }
                };
                assert!(outcome.succeeded, "{outcome:?}");
                assert_eq!(outcome.label.integrity, IntegrityLevel::UntrustedExternal);
                let report = outcome.report.ok_or("report")?;
                assert!(report.delivery.is_none());
                let data = report.tool_output.ok_or("missing ledger")?.content;
                assert_eq!(data["evidence"], "simulated");
                assert!(data["observations_accepted"].as_u64().unwrap_or_default() > 0);
                let ledger = &data["samples"];
                let consumed = ledger["consumed"].as_u64().ok_or("consumed")?;
                assert!(consumed > 0);
                assert_eq!(
                    ledger["generated"].as_u64(),
                    Some(consumed + ledger["discarded"].as_u64().ok_or("discarded")?)
                );
                assert_eq!(
                    std::fs::metadata(dir.path().join(format!("{task}.pcm")))?.len(),
                    consumed * 2
                );
                println!("{name} {data}");
            }
            // A handoff invalidates execution immediately but still accepts a
            // terminal receipt for the exact committed prefix of this generation.
            let task = sign("ext.a.", IntegrityLevel::PrincipalVerified)?;
            tokio::time::timeout(Duration::from_secs(4), async {
                while !host
                    .app
                    .world
                    .execution
                    .load()
                    .running_tasks
                    .contains_key(&task)
                {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await?;
            host.app
                .control
                .publish(ControlEvent::Revise(pcs_core::schema::Revision {
                    task,
                    cap: cap.clone(),
                    label: SecurityLabel {
                        integrity: IntegrityLevel::PrincipalVerified,
                        confidentiality: ConfidentialityScope::Public,
                    },
                    expected: 1,
                    trigger_seq: 11,
                    instruction: "yield".into(),
                    yield_at_boundary: true,
                }))?;
            let terminal = loop {
                let o = next_outcome(&audit).await?;
                if o.task_id == task {
                    break o;
                }
            };
            let report = terminal.report.ok_or("missing yielding receipt")?;
            assert!(report.delivery.is_none());
            let receipt = report.tool_output.ok_or("missing prefix")?.content;
            assert_eq!(receipt["yielded"], true);
            assert!(receipt["committed"].as_u64().unwrap_or_default() > 0);
            let contexts = host.app.world.contexts.load();
            let history = &contexts[&key].frozen_turns;
            assert!(history.iter().any(|t| t.role == TurnRole::User
                && t.label.integrity == IntegrityLevel::UntrustedExternal
                && t.sender_anchor.is_none()));
            assert!(history.iter().all(|t| t.role != TurnRole::Assistant));
            assert!(!dir.path().join(format!("{unsigned}.pcm")).exists());
            host.app.shutdown().await?;
            Ok(())
        }

        // Needs installed interpreters. Deliberately separate from the offline
        // Rust-only suite and from M0, whose isolated workspace omits the kit.
        #[tokio::test]
        #[ignore = "requires Python >=3.10 and Node 26; run with --ignored"]
        async fn real_extension_actions() -> Result<(), Box<dyn std::error::Error>> {
            use pcs_core::{clock::MonoMs, schema::ConsciousWave};
            use uuid::Uuid;
            let dir = tempfile::tempdir()?;
            let project = config_fixture(dir.path()).await?;
            let kit = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../plugin-kit");
            let root = dir.path().join("config");
            let manage = |args: &[&str]| -> Result<Value, Box<dyn std::error::Error>> {
                let output = std::process::Command::new("python")
                    .current_dir(&kit)
                    .args(["-B", "pcs_plugin.py", "--config"])
                    .arg(&root)
                    .args(args)
                    .output()?;
                assert!(
                    output.status.success(),
                    "{}",
                    String::from_utf8_lossy(&output.stderr)
                );
                Ok(serde_json::from_slice(&output.stdout)?)
            };
            for (name, entry, action) in [
                ("counter", "examples/counter.py", "read"),
                ("pulse", "examples/pulse.mjs", "run"),
            ] {
                let packet = dir.path().join(format!("{name}.pcsp"));
                let path = packet.to_str().ok_or("non UTF-8 path")?;
                let manifest = format!("examples/{name}.json");
                let info = manage(&["pack", &manifest, entry, path, "--sdk"])?;
                let sha = info["sha256"].as_str().ok_or("no sha")?;
                manage(&["install", path, "--sha256", sha])?;
                let mut enable = vec![
                    "enable",
                    name,
                    "--sha256",
                    sha,
                    "--trust-code",
                    "--arena",
                    "public",
                    "--action",
                    action,
                ];
                if name == "counter" {
                    enable.push("--storage");
                }
                manage(&enable)?;
            }
            crate::extensions::preflight(root).await?;
            let host = TestHost::start(project, true).await?;
            let key = ArenaKey::from("public");
            let cap = host
                .app
                .replay_host
                .arena_registrar
                .get_active_cap(&key)
                .ok_or("arena")?;
            let audit = host.app.control.subscribe("external-audit")?;
            let actions = tokio::time::timeout(Duration::from_secs(12), async {
                loop {
                    let list = host.app.world.execution.load().action_space[&key].clone();
                    if list
                        .iter()
                        .filter(|a| a.action_id.as_ref().starts_with("ext."))
                        .count()
                        == 2
                    {
                        break list;
                    }
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
            })
            .await?;
            let sign = |owner: &str, args: Value| -> Result<Uuid, Box<dyn std::error::Error>> {
                let a = actions
                    .iter()
                    .find(|a| a.track_id.as_ref().is_some_and(|t| t.as_ref() == owner))
                    .ok_or("missing action")?;
                let task_id = Uuid::new_v4();
                host.app
                    .control
                    .publish(ControlEvent::ConsciousBroadcast(ConsciousWave {
                        identity: None,
                        deliberation: None,
                        wave_id: Uuid::new_v4(),
                        arena_cap: cap.clone(),
                        effective_label: SecurityLabel {
                            integrity: IntegrityLevel::PrincipalVerified,
                            confidentiality: ConfidentialityScope::Public,
                        },
                        gear: Gear::Gear2,
                        needs_deep_recall: false,
                        // This test signs directly at the untouched arena watermark.
                        trigger_seq: 0,
                        trigger_tail: Arc::from([]),
                        mono_ts: MonoMs(1),
                        actions: vec![ActionEnvelope {
                            task_id,
                            action_id: a.action_id.clone(),
                            track_id: a.track_id.clone(),
                            args,
                            cancel_tasks: vec![],
                        }],
                    }))?;
                Ok(task_id)
            };
            for (owner, args, expected) in [
                (
                    "ext.counter.read",
                    Value::Null,
                    json!({"count":1,"persistent":true}),
                ),
                (
                    "ext.pulse.run",
                    json!({"steps":2}),
                    json!({"simulated_ticks":20}),
                ),
            ] {
                let id = sign(owner, args)?;
                let outcome = next_outcome(&audit).await?;
                assert_eq!(id, outcome.task_id);
                assert_eq!(outcome.succeeded, !expected.is_null());
                if let Some(report) = outcome.report {
                    assert!(report.delivery.is_none());
                    let tool = report.tool_output.ok_or("missing result")?;
                    assert_eq!(tool.content, expected);
                    assert_eq!(outcome.label.integrity, IntegrityLevel::UntrustedExternal);
                } else {
                    assert!(expected.is_null());
                }
            }
            // Invalid arguments must fail before Started. Waiting for a verified
            // outcome here would manufacture a failure sample for a plugin we never called.
            let invalid = sign("ext.pulse.run", json!({"steps":"wrong"}))?;
            tokio::time::timeout(Duration::from_secs(3), async {
                while let Some(event) = audit.recv().await {
                    if let ControlEvent::TaskLifecycle(life) = event.as_ref() {
                        match life {
                            pcs_core::bus::TaskLifecycle::Started { task_id } => {
                                assert_ne!(*task_id, invalid)
                            }
                            pcs_core::bus::TaskLifecycle::Failed { task_id, reason }
                                if *task_id == invalid =>
                            {
                                assert!(reason.contains("invalid method arguments"));
                                return Ok::<_, &'static str>(());
                            }
                            _ => (),
                        }
                    }
                }
                Err("closed before rejection")
            })
            .await??;
            let active = sign("ext.pulse.run", json!({"steps":10}))?;
            tokio::time::timeout(Duration::from_secs(3), async {
                loop {
                    if host
                        .app
                        .world
                        .execution
                        .load()
                        .running_tasks
                        .get(&active)
                        .and_then(|t| t.activity.as_ref())
                        .is_some_and(|a| a.committed > 0)
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await?;
            host.request(
                reqwest::Method::POST,
                &format!("/control/tasks/{active}/cancel"),
            )
            .json(&json!({}))
            .send()
            .await?
            .error_for_status()?;
            let cancelled = next_outcome(&audit).await?;
            assert_eq!(cancelled.task_id, active);
            assert!(cancelled.cancelled && !cancelled.succeeded);
            tokio::time::sleep(Duration::from_millis(150)).await;
            let after = sign("ext.pulse.run", json!({"steps":1}))?;
            let outcome = next_outcome(&audit).await?;
            assert!(outcome.succeeded && after == outcome.task_id);
            host.app.shutdown().await?;
            Ok(())
        }

        #[derive(Clone)]
        struct Probe {
            id: &'static str,
            events: mpsc::UnboundedSender<String>,
            handles: mpsc::UnboundedSender<Arc<dyn PluginIngress>>,
        }

        impl Plugin for Probe {
            fn manifest(&self) -> PluginManifest {
                PluginManifest {
                    id: self.id,
                    version: "1",
                    api_version: PLUGIN_API_VERSION,
                    state_schema: None,
                }
            }
            fn start(&self, ctx: PluginContext) -> BoxFuture<'_, Result<PluginExports, PcsError>> {
                Box::pin(async move {
                    let _ = self.events.send(format!("start {}", self.id));
                    assert!(ctx.offline && ctx.storage.is_none());
                    if self.id == "broken" {
                        return Err(PcsError::Config("failed".into()));
                    }
                    Ok(PluginExports {
                        sensor: Some(Arc::new(self.clone())),
                        capabilities: vec![Arc::new(self.clone())],
                        tracks: vec![self.id.into()],
                        ..Default::default()
                    })
                })
            }
            fn stop(&self) -> BoxFuture<'_, Result<(), PcsError>> {
                Box::pin(async move {
                    let _ = self.events.send(format!("stop {}", self.id));
                    Ok(())
                })
            }
        }

        impl PluginSensor for Probe {
            fn run(
                &self,
                ingress: Arc<dyn PluginIngress>,
                stop: CancellationToken,
            ) -> BoxFuture<'_, Result<(), PcsError>> {
                Box::pin(async move {
                    let _ = self.handles.send(ingress);
                    stop.cancelled().await;
                    Ok(())
                })
            }
        }

        impl CapabilityPlugin for Probe {
            fn plugin_id(&self) -> &str {
                self.id
            }
            fn available_actions(&self, _: &[ArenaTrackView]) -> Vec<ActionDescriptor> {
                vec![ActionDescriptor {
                    action_id: "probe.action".into(),
                    description: "sample".into(),
                    parameters_schema: json!({"type":"object"}),
                    min_integrity: IntegrityLevel::TrustedPeer,
                    track_id: Some(self.id.into()),
                }]
            }
            fn execute(
                &self,
                _: ActionEnvelope,
                _: ActionContext,
            ) -> BoxFuture<'_, Result<ActionExecutionReport, PcsError>> {
                Box::pin(async { Err(PcsError::Cancelled("not requested".into())) })
            }
        }

        #[tokio::test]
        async fn grants_stamp_media_and_revoke_existing_handles(
        ) -> Result<(), Box<dyn std::error::Error>> {
            let dir = tempfile::tempdir()?;
            let mut project = config_fixture(dir.path()).await?;
            let (events, mut log) = mpsc::unbounded_channel();
            let (handles, mut rx) = mpsc::unbounded_channel();
            let ext = Arc::new(Probe {
                id: "probe",
                events,
                handles,
            });
            let config = project.directory.join("plugins.json");
            tokio::fs::write(
                &config,
                r#"{"version":1,"enabled":[{"id":"probe","inputs":["group"]}]}"#,
            )
            .await?;
            project.plugins = crate::plugins::Plan::read(&project.directory, vec![ext]).await?;
            let host = TestHost::start(project, true).await?;
            let handle = tokio::time::timeout(Duration::from_secs(3), rx.recv())
                .await?
                .ok_or("missing sensor")?;
            let key = ArenaKey::from("group");
            assert!(host.app.world.execution.load().action_space[&key]
                .iter()
                .any(|a| a.action_id.as_ref() == "probe.action"));
            assert!(handle
                .submit("private".into(), "denied".into(), vec![])
                .await
                .is_err());
            assert!(handle
                .submit(key.clone(), String::new(), vec![])
                .await
                .is_err());
            let image = MediaUpload {
                media_type: "image/png".into(),
                data_base64: "b25l".into(),
            };
            let seq = handle
                .submit(key.clone(), "seen".into(), vec![image])
                .await?;
            let state = host.app.world.contexts.load();
            let turn = state[&key]
                .frozen_turns
                .iter()
                .find(|t| t.arena_seq == seq)
                .ok_or("not routed")?;
            assert!(turn.sender_anchor.is_none() && !turn.internal);
            assert_eq!(turn.label.integrity, IntegrityLevel::UntrustedExternal);
            assert_eq!(
                turn.label.confidentiality,
                ConfidentialityScope::ArenaScoped(key.clone())
            );
            assert_eq!(turn.attachments.len(), 1);
            host.app.shutdown().await?;
            assert!(handle.submit(key, "late".into(), vec![]).await.is_err());
            assert_eq!(
                std::iter::from_fn(|| log.try_recv().ok()).collect::<Vec<_>>(),
                ["start probe", "stop probe"]
            );
            Ok(())
        }

        #[tokio::test]
        async fn partial_start_and_catalog_collision_unwind_in_reverse(
        ) -> Result<(), Box<dyn std::error::Error>> {
            for second in ["broken", "collision"] {
                let dir = tempfile::tempdir()?;
                let mut project = config_fixture(dir.path()).await?;
                let (events, mut log) = mpsc::unbounded_channel();
                let (handles, mut rx) = mpsc::unbounded_channel();
                let mut enabled = Vec::new();
                let mut extensions = Vec::<Arc<dyn Plugin>>::new();
                for id in ["first", second] {
                    enabled.push(json!({"id":id,"inputs":["public"]}));
                    extensions.push(Arc::new(Probe {
                        id,
                        events: events.clone(),
                        handles: handles.clone(),
                    }));
                }
                tokio::fs::write(
                    project.directory.join("plugins.json"),
                    json!({"version":1,"enabled":enabled}).to_string(),
                )
                .await?;
                project.plugins =
                    crate::plugins::Plan::read(&project.directory, extensions).await?;
                assert!(TestHost::start(project, true).await.is_err());
                assert!(rx.try_recv().is_err());
                assert_eq!(
                    std::iter::from_fn(|| log.try_recv().ok()).collect::<Vec<_>>(),
                    [
                        "start first".into(),
                        format!("start {second}"),
                        format!("stop {second}"),
                        "stop first".into()
                    ]
                );
            }
            Ok(())
        }
    }
}

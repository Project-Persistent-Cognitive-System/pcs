//! Parse and validate the full configuration bundle before publishing any part.

use std::{
    collections::{BTreeMap, HashSet},
    path::{Component, Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};

use notify::{EventKind, RecursiveMode, Watcher};
use pcs_core::{
    bus::{ControlEvent, ReliableControlBus},
    error::PcsError,
    schema::{
        DynamicsPrior, EmbeddingProvider, ModelKind, ModelRoutingConfig, ModelTaskRole,
        PersonaManifest, ProviderProtocol, RuntimeConfig, RuntimeSnapshot, SeedLoreFile,
        SystemOneProvider,
    },
    state::StateWriter,
};
use serde::de::DeserializeOwned;
use serde_json::{json, Value};
use tokio::{
    sync::{mpsc, oneshot, watch},
    task::JoinHandle,
    time::Instant,
};
use tokio_util::sync::CancellationToken;

const DEBOUNCE: Duration = Duration::from_millis(100);
type ReloadReply = oneshot::Sender<Result<u64, PcsError>>;

type ConfigResult = Result<Value, ConfigControlError>;
enum ConfigCommand {
    Reload(ReloadReply),
    Inspect(
        (ConfigRequest, Option<Review>),
        oneshot::Sender<ConfigResult>,
    ),
}

#[derive(Debug)]
pub enum ConfigControlError {
    Conflict,
    Invalid(Vec<String>),
    Backend(PcsError),
}

/// The host can inspect the exact validated candidate while the config owner
/// serializes publications. A returned file lock lives until commit or rejection.
pub type Review = Box<
    dyn FnOnce(
            &RuntimeConfig,
            &RuntimeConfig,
            u64,
        ) -> Result<(Value, Option<std::fs::File>), ConfigControlError>
        + Send,
>;

pub enum ConfigRequest {
    Bundle,
    Validate {
        target: String,
        toml: Option<String>,
        structured: Option<Value>,
    },
    Apply {
        target: String,
        expected_version: u64,
        toml: Option<String>,
        structured: Option<Value>,
    },
}

/// The trusted host can request validation by the same owner that handles file events.
#[derive(Clone)]
pub struct ConfigReloadHandle(mpsc::Sender<ConfigCommand>);

impl ConfigReloadHandle {
    pub async fn reload(&self) -> Result<u64, PcsError> {
        let (reply, result) = oneshot::channel();
        self.0
            .send(ConfigCommand::Reload(reply))
            .await
            .map_err(|_| reload_cancelled())?;
        result.await.map_err(|_| reload_cancelled())?
    }

    pub async fn config(&self, request: ConfigRequest) -> ConfigResult {
        self.reviewed(request, None).await
    }

    pub async fn reviewed(&self, request: ConfigRequest, review: Option<Review>) -> ConfigResult {
        let (reply, result) = oneshot::channel();
        let cancelled = || ConfigControlError::Backend(reload_cancelled());
        self.0
            .send(ConfigCommand::Inspect((request, review), reply))
            .await
            .map_err(|_| cancelled())?;
        result.await.map_err(|_| cancelled())?
    }
}

fn reload_cancelled() -> PcsError {
    PcsError::Cancelled("configuration watcher is stopping".into())
}

#[derive(Debug, Clone)]
pub struct ConfigManager {
    directory: PathBuf,
}

impl ConfigManager {
    pub fn new(directory: impl Into<PathBuf>) -> Self {
        Self {
            directory: directory.into(),
        }
    }
}

pub async fn load_initial_snapshot(manager: &ConfigManager) -> Result<RuntimeSnapshot, PcsError> {
    Ok(load_bundle(manager, None).await?.snapshot)
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Target {
    Runtime,
    Models,
    Persona,
    Seeds,
}

impl Target {
    fn name(self) -> &'static str {
        match self {
            Self::Runtime => "runtime",
            Self::Models => "models",
            Self::Persona => "persona",
            Self::Seeds => "seeds",
        }
    }
    fn parse(name: &str) -> Option<Self> {
        [Self::Runtime, Self::Models, Self::Persona, Self::Seeds]
            .into_iter()
            .find(|target| target.name() == name)
    }
}

#[derive(PartialEq, Eq)]
struct ConfigFile {
    path: PathBuf,
    text: String,
}

struct ConfigBundle {
    snapshot: RuntimeSnapshot,
    files: BTreeMap<Target, ConfigFile>,
}

async fn load_bundle(
    manager: &ConfigManager,
    edit: Option<(Target, &str)>,
) -> Result<ConfigBundle, PcsError> {
    let root = tokio::fs::canonicalize(&manager.directory)
        .await
        .map_err(|error| config_error(&manager.directory, error))?;
    let path = managed_path(&root, Path::new("runtime.toml")).await?;
    let mut files = BTreeMap::new();
    let mut config: RuntimeConfig =
        read_document(&mut files, Target::Runtime, path.clone(), edit).await?;
    if let Some(models_rel) = config.models_file.as_deref() {
        if !config.model_routing.is_empty() {
            return Err(config_error(
                &path,
                "cannot specify both models_file and inline providers/models/routes",
            ));
        }
        let models_path = managed_path(&root, models_rel).await?;
        let routing: ModelRoutingConfig =
            read_document(&mut files, Target::Models, models_path, edit).await?;
        config.model_routing = routing;
    }
    validate_runtime(&config).map_err(|error| config_error(&path, error))?;

    let persona_path = managed_path(&root, &config.active_persona).await?;
    let persona: PersonaManifest =
        read_document(&mut files, Target::Persona, persona_path.clone(), edit).await?;
    validate_persona(&persona).map_err(|error| config_error(&persona_path, error))?;

    let seed_path = managed_path(&root, &config.seed_lore_file).await?;
    let seeds: SeedLoreFile =
        read_document(&mut files, Target::Seeds, seed_path.clone(), edit).await?;
    validate_seeds(&seeds).map_err(|error| config_error(&seed_path, error))?;
    if edit.is_some_and(|(target, _)| !files.contains_key(&target)) {
        return Err(PcsError::Config(
            "target does not have a separate configured TOML file".into(),
        ));
    }
    if files
        .values()
        .map(|file| &file.path)
        .collect::<HashSet<_>>()
        .len()
        != files.len()
    {
        return Err(PcsError::Config(
            "configuration documents must have distinct paths".into(),
        ));
    }
    Ok(ConfigBundle {
        snapshot: RuntimeSnapshot {
            config,
            persona,
            seeds,
        },
        files,
    })
}

const LOCKED: &[&str] = &[
    "memory_embedder.dimension",
    "sqlite_path",
    "control_plane.bind_addr",
    "control_plane.auth_token_env",
];

fn validate_locked(old: &RuntimeConfig, next: &RuntimeConfig) -> Result<(), PcsError> {
    let issues = [
        old.effective_embedding_dimension() != next.effective_embedding_dimension(),
        old.sqlite_path != next.sqlite_path,
        old.control_plane.bind_addr != next.control_plane.bind_addr,
        old.control_plane.auth_token_env != next.control_plane.auth_token_env,
    ];
    let fields = LOCKED
        .iter()
        .zip(issues)
        .filter_map(|(name, changed)| changed.then_some(*name))
        .collect::<Vec<_>>();
    if fields.is_empty() {
        Ok(())
    } else {
        Err(PcsError::Config(format!(
            "locked fields require restart: {}",
            fields.join(", ")
        )))
    }
}

const REDACTED: &str = "[redacted]";

fn resolved_providers(
    config: &RuntimeConfig,
) -> impl Iterator<Item = crate::presets::ResolvedProvider> {
    config
        .effective_model_routing()
        .providers
        .into_iter()
        .filter_map(|provider| crate::presets::resolve_provider(&provider).ok())
}

fn credential_values(config: &RuntimeConfig) -> Vec<String> {
    resolved_providers(config)
        .flat_map(|provider| {
            [
                provider.env_api_key(),
                provider.inline_api_key().map(str::to_owned),
            ]
            .into_iter()
            .flatten()
        })
        .chain(
            std::env::var(&config.control_plane.auth_token_env)
                .ok()
                .filter(|token| !token.is_empty()),
        )
        .collect()
}

fn secret_field(key: &str) -> bool {
    let key = key.to_ascii_lowercase().replace('-', "_");
    !key.ends_with("_env")
        && (key.contains("api_key")
            || key.contains("secret")
            || key.contains("password")
            || matches!(
                key.as_str(),
                "authorization" | "token" | "access_token" | "bearer" | "credential"
            ))
}

fn redact_document(value: &mut toml::Value, secrets: &[String], headers: bool) {
    match value {
        toml::Value::Table(fields) => {
            for (key, value) in fields {
                if headers || secret_field(key) {
                    *value = toml::Value::String(REDACTED.into());
                } else {
                    redact_document(value, secrets, key == "extra_headers");
                }
            }
        }
        toml::Value::Array(values) => {
            for value in values {
                redact_document(value, secrets, headers);
            }
        }
        toml::Value::String(text) => {
            for secret in secrets {
                if text.contains(secret) {
                    *text = text.replace(secret, REDACTED);
                }
            }
            if let Ok(url) = reqwest::Url::parse(text) {
                if url.has_host()
                    && (!url.username().is_empty()
                        || url.password().is_some()
                        || url.query().is_some()
                        || url.fragment().is_some())
                {
                    *text = REDACTED.into();
                }
            }
        }
        _ => {}
    }
}

fn restore_redactions(
    value: &mut toml::Value,
    baseline: Option<&toml::Value>,
) -> Result<(), ConfigControlError> {
    match value {
        toml::Value::String(text) if text.contains(REDACTED) => {
            *value = baseline
                .cloned()
                .ok_or_else(|| invalid("redacted field is missing from the current document"))?;
        }
        toml::Value::Table(fields) => {
            for (key, value) in fields {
                restore_redactions(value, baseline.and_then(|old| old.get(key)))?;
            }
        }
        toml::Value::Array(values) => {
            for (i, value) in values.iter_mut().enumerate() {
                let old = if let Some(id) = value.get("id").and_then(toml::Value::as_str) {
                    baseline.and_then(toml::Value::as_array).and_then(|items| {
                        items
                            .iter()
                            .find(|item| item.get("id").and_then(toml::Value::as_str) == Some(id))
                    })
                } else {
                    baseline.and_then(|old| old.get(i))
                };
                restore_redactions(value, old)?;
            }
        }
        _ => {}
    }
    Ok(())
}

const MAX_ERROR_CHARS: usize = 500;

/// Every credential-bearing value (`api_key`, `extra_headers`) a candidate document carries.
fn document_secrets(document: &toml::Value) -> Vec<String> {
    let mut secrets = Vec::new();
    let providers = document.get("providers").and_then(toml::Value::as_array);
    for provider in providers.into_iter().flatten() {
        if let Some(key) = provider.get("api_key").and_then(toml::Value::as_str) {
            secrets.push(key.to_owned());
        }
        let headers = provider
            .get("extra_headers")
            .and_then(toml::Value::as_table);
        for value in headers.into_iter().flat_map(|table| table.values()) {
            if let Some(text) = value.as_str() {
                secrets.push(text.to_owned());
            }
        }
    }
    secrets.retain(|secret| !secret.trim().is_empty() && secret != REDACTED);
    secrets
}

/// Replace credential values with a marker and cap the length of an error message.
fn scrub(message: &str, secrets: &[String]) -> String {
    let mut text = message.to_owned();
    for secret in secrets {
        if !secret.is_empty() {
            text = text.replace(secret.as_str(), REDACTED);
        }
    }
    text.chars().take(MAX_ERROR_CHARS).collect()
}

fn invalid(message: impl Into<String>) -> ConfigControlError {
    ConfigControlError::Invalid(vec![message.into()])
}

fn render_document(text: &str, secrets: &[String]) -> (String, Value) {
    let mut document = text
        .parse::<toml::Value>()
        .unwrap_or_else(|_| toml::Value::Table(Default::default()));
    redact_document(&mut document, secrets, false);
    let normalized = toml::to_string_pretty(&document).unwrap_or_default();
    (normalized, json!(document))
}

impl ConfigBundle {
    fn view(&self, version: u64) -> Value {
        let secrets = credential_values(&self.snapshot.config);
        let mut files = serde_json::Map::new();
        let mut parsed = serde_json::Map::new();
        for target in [
            Target::Runtime,
            Target::Models,
            Target::Persona,
            Target::Seeds,
        ] {
            let (text, value) = self.files.get(&target).map_or_else(
                || (String::new(), json!({})),
                |file| render_document(&file.text, &secrets),
            );
            files.insert(target.name().into(), json!(text));
            parsed.insert(target.name().into(), value);
        }
        let status = resolved_providers(&self.snapshot.config).map(|p| {
            (p.id.clone(), json!({"api_key_env":p.api_key_env,"auth_required":p.auth_required,
                "env_present":p.env_api_key().is_some(),"credential_configured":p.inline_api_key().is_some(),"auth_source":p.auth_source()}))
        }).collect::<serde_json::Map<_,_>>();
        for target in [Target::Runtime, Target::Models] {
            if let Some(providers) = parsed
                .get_mut(target.name())
                .and_then(|value| value.get_mut("providers"))
                .and_then(Value::as_array_mut)
            {
                for provider in providers {
                    let configured = provider
                        .get("id")
                        .and_then(Value::as_str)
                        .and_then(|id| status.get(id))
                        .and_then(|metadata| metadata["credential_configured"].as_bool())
                        .unwrap_or(false);
                    provider["credential_configured"] = json!(configured);
                }
            }
        }
        let protocols = resolved_providers(&self.snapshot.config)
            .map(|provider| (provider.id, provider.protocol))
            .collect::<BTreeMap<_, _>>();
        let kinds = self
            .snapshot
            .config
            .model_routing
            .models
            .iter()
            .filter_map(|model| {
                let protocol = protocols.get(&model.provider)?;
                Some((model.id.clone(), model.effective_kind(*protocol)))
            })
            .collect::<BTreeMap<_, _>>();
        for target in [Target::Runtime, Target::Models] {
            if let Some(models) = parsed
                .get_mut(target.name())
                .and_then(|value| value.get_mut("models"))
                .and_then(Value::as_array_mut)
            {
                for model in models {
                    let kind = model
                        .get("id")
                        .and_then(Value::as_str)
                        .and_then(|id| kinds.get(id));
                    if let Some(kind) = kind {
                        model["effective_kind"] = json!(kind);
                    }
                }
            }
        }
        json!({"version":version,"presets":crate::presets::preset_metadata(),"model_schema":model_schema(&self.snapshot.config),
            "files":files,"parsed":parsed,"credential_status":status,"locked_fields":LOCKED})
    }
}

/// Kind/protocol and role/kind tables for editors, projected from the core tables.
fn model_schema(config: &RuntimeConfig) -> Value {
    let kinds = ModelKind::ALL
        .iter()
        .map(|kind| {
            let protocols = kind
                .protocols()
                .iter()
                .map(ProviderProtocol::as_key)
                .collect::<Vec<_>>();
            json!({"kind":kind,"protocols":protocols})
        })
        .collect::<Vec<_>>();
    let roles = ModelTaskRole::builtin()
        .iter()
        .map(|role| {
            let accepts = role.accepted_kinds().unwrap_or_default();
            json!({"role":role.as_key(),"accepts":accepts,
                "shared_dimension":*role == ModelTaskRole::MemoryEmbedder})
        })
        .collect::<Vec<_>>();
    json!({"kinds":kinds,"roles":roles,"embedding_dimension":config.effective_embedding_dimension()})
}

async fn manage_config(
    (request, review): (ConfigRequest, Option<Review>),
    manager: &ConfigManager,
    locked: &RuntimeConfig,
    published: &mut ConfigBundle,
    version: &mut u64,
    writer: &mut StateWriter<RuntimeSnapshot>,
    bus: &ReliableControlBus,
) -> ConfigResult {
    let (name, text, structured, expected) = match request {
        ConfigRequest::Bundle => return Ok(published.view(*version)),
        ConfigRequest::Validate {
            target,
            toml,
            structured,
        } => (target, toml, structured, None),
        ConfigRequest::Apply {
            target,
            expected_version,
            toml,
            structured,
        } => (target, toml, structured, Some(expected_version)),
    };
    if expected.is_some_and(|expected| expected != *version) {
        return Err(ConfigControlError::Conflict);
    }
    let prepare = async {
        let target = Target::parse(&name).ok_or_else(|| invalid("unknown configuration target"))?;
        let previous = published
            .files
            .get(&target)
            .ok_or_else(|| invalid("target has no separate TOML file"))?;
        let mut document = match (text, structured) {
            (Some(text), None) => text
                .parse::<toml::Value>()
                .map_err(|_| invalid("invalid TOML"))?,
            (None, Some(value @ Value::Object(_))) => toml::Value::try_from(value)
                .map_err(|_| invalid("structured data cannot be represented as TOML"))?,
            _ => {
                return Err(invalid(
                    "provide exactly one of toml or a structured object",
                ))
            }
        };
        if matches!(target, Target::Models | Target::Runtime) {
            if let Some(providers) = document
                .get_mut("providers")
                .and_then(toml::Value::as_array_mut)
            {
                for provider in providers.iter_mut().filter_map(toml::Value::as_table_mut) {
                    provider.remove("credential_configured");
                }
            }
            if let Some(models) = document
                .get_mut("models")
                .and_then(toml::Value::as_array_mut)
            {
                for model in models.iter_mut().filter_map(toml::Value::as_table_mut) {
                    model.remove("effective_kind");
                }
            }
        }
        let baseline = previous
            .text
            .parse::<toml::Value>()
            .map_err(|_| invalid("current TOML is unreadable"))?;
        restore_redactions(&mut document, Some(&baseline))?;
        let normalized = toml::to_string_pretty(&document)
            .map_err(|_| invalid("configuration cannot be serialized"))?;
        let mut leak_guard = credential_values(&published.snapshot.config);
        leak_guard.extend(document_secrets(&document));
        let bundle = load_bundle(manager, Some((target, &normalized)))
            .await
            .map_err(|error| match error {
                PcsError::Config(message) => invalid(scrub(&message, &leak_guard)),
                _ => invalid("invalid configuration, file reference, or model routing"),
            })?;
        validate_locked(locked, &bundle.snapshot.config)
            .map_err(|error| invalid(error.to_string()))?;
        let mut secrets = credential_values(&published.snapshot.config);
        secrets.extend(credential_values(&bundle.snapshot.config));
        let (before, _) = render_document(&previous.text, &secrets);
        let (after, _) = render_document(&normalized, &secrets);
        let diff = if before == after {
            String::new()
        } else {
            before
                .lines()
                .map(|line| format!("-{line}\n"))
                .chain(after.lines().map(|line| format!("+{line}\n")))
                .collect()
        };
        Ok((bundle, previous.path.clone(), normalized, after, diff))
    }
    .await;
    let (preview, _commit_lock) = if let (Ok((candidate, ..)), Some(review)) = (&prepare, review) {
        let before = published.snapshot.config.clone();
        let after = candidate.snapshot.config.clone();
        let current = *version;
        tokio::task::spawn_blocking(move || review(&before, &after, current))
            .await
            .map_err(|_| ConfigControlError::Backend(reload_cancelled()))??
    } else {
        (Value::Null, None)
    };
    match (prepare, expected) {
        (Ok((_, _, _, normalized, diff)), None) => {
            let mut answer =
                json!({"valid":true,"errors":[],"normalized_toml":normalized,"diff_toml":diff});
            if let (Some(fields), Value::Object(extra)) = (answer.as_object_mut(), preview) {
                fields.extend(extra);
            }
            Ok(answer)
        }
        (Err(ConfigControlError::Invalid(errors)), None) => {
            Ok(json!({"valid":false,"errors":errors,"normalized_toml":"","diff_toml":""}))
        }
        (Ok((bundle, path, content, _, _)), Some(_)) => {
            // Check disk as well as the state version: a save awaiting debounce
            // must not be silently overwritten by an online editor.
            let disk = load_bundle(manager, None)
                .await
                .map_err(|_| ConfigControlError::Conflict)?;
            if disk.files != published.files {
                return Err(ConfigControlError::Conflict);
            }
            replace_document(path, content)
                .await
                .map_err(ConfigControlError::Backend)?;
            *version = writer.publish(bundle.snapshot.clone());
            *published = bundle;
            bus.publish(ControlEvent::SystemReloaded { version: *version })
                .map_err(|e| ConfigControlError::Backend(e.into()))?;
            Ok(json!({"version":*version,"applied":true}))
        }
        (Err(error), _) => Err(error),
    }
}

async fn replace_document(path: PathBuf, text: String) -> Result<(), PcsError> {
    static SEQUENCE: AtomicU64 = AtomicU64::new(0);
    tokio::task::spawn_blocking(move || {
        use std::{fs, io::Write};
        let nonce = SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let scratch =
            path.with_file_name(format!(".pcs-config-{}-{nonce}.tmp", std::process::id()));
        let mut options = fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options
            .open(&scratch)
            .map_err(|error| config_error(&path, error))?;
        let result = file
            .write_all(text.as_bytes())
            .and_then(|()| file.sync_all());
        drop(file);
        let result = result.and_then(|()| fs::rename(&scratch, &path));
        if result.is_err() {
            let _ = fs::remove_file(&scratch);
        }
        result.map_err(|error| config_error(&path, error))
    })
    .await
    .map_err(|error| PcsError::Config(error.to_string()))?
}

pub async fn spawn_config_watcher(
    manager: ConfigManager,
    mut writer: StateWriter<RuntimeSnapshot>,
    bus: ReliableControlBus,
    shutdown: CancellationToken,
) -> Result<(ConfigReloadHandle, JoinHandle<Result<(), PcsError>>), PcsError> {
    let directory = tokio::fs::canonicalize(&manager.directory)
        .await
        .map_err(|error| config_error(&manager.directory, error))?;
    let manager = ConfigManager::new(directory.clone());
    let initial = load_bundle(&manager, None).await?;
    let boot = writer.current();
    let locked = boot.config.clone();
    validate_locked(&locked, &initial.snapshot.config)?;
    let compare = |snapshot: &RuntimeSnapshot| {
        serde_json::to_value((&snapshot.config, &snapshot.persona, &snapshot.seeds))
    };
    if compare(&boot).map_err(|e| config_error(&directory, e))?
        != compare(&initial.snapshot).map_err(|e| config_error(&directory, e))?
    {
        return Err(PcsError::Config(
            "configuration changed during startup; retry startup".into(),
        ));
    }
    let (dirty, mut changes) = watch::channel(());
    let watcher = tokio::task::spawn_blocking(move || -> Result<_, PcsError> {
        let mut watcher =
            notify::recommended_watcher(move |event: notify::Result<notify::Event>| {
                match event {
                    // File access events can be generated by our own reads.
                    Ok(event) if !matches!(event.kind, EventKind::Access(_)) => {
                        dirty.send_replace(());
                    }
                    Ok(_) => {}
                    Err(error) => {
                        tracing::warn!(%error, "configuration watcher reported an error");
                        dirty.send_replace(());
                    }
                }
            })
            .map_err(|error| config_error(&directory, error))?;
        watcher
            .watch(&directory, RecursiveMode::Recursive)
            .map_err(|error| config_error(&directory, error))?;
        Ok(watcher)
    })
    .await
    .map_err(|error| PcsError::Config(format!("start config watcher: {error}")))??;

    let (request, mut requests) = mpsc::channel::<ConfigCommand>(16);
    let worker = tokio::spawn(async move {
        let _watcher = watcher;
        let result = async {
            let mut deadline = None;
            let mut published = initial;
            let mut version = 0;
            loop {
                let reply = tokio::select! {
                    biased;
                    () = shutdown.cancelled() => return Ok(()),
                    Some(command) = requests.recv() => match command {
                        ConfigCommand::Reload(reply) => Some(reply),
                        ConfigCommand::Inspect(request, reply) => {
                            if !reply.is_closed() {
                                let answer = manage_config(request, &manager, &locked, &mut published, &mut version, &mut writer, &bus).await;
                                let _ = reply.send(answer);
                            }
                            continue;
                        }
                    },
                    changed = changes.changed() => {
                        if changed.is_err() {
                            return Err(PcsError::Config("config watcher disconnected".into()));
                        }
                        deadline = Some(Instant::now() + DEBOUNCE);
                        continue;
                    }
                    () = wait_until(deadline) => { deadline = None; None }
                };
                if reply.as_ref().is_some_and(ReloadReply::is_closed) {
                    continue;
                }
                if reply.is_some() {
                    // Validate the currently saved bundle immediately. Detect
                    // events that arrive during these reads rather than waiting
                    // out the ordinary editor-event debounce window.
                    changes.borrow_and_update();
                }
                let snapshot = tokio::select! {
                    biased;
                    () = shutdown.cancelled() => {
                        if let Some(reply) = reply { let _ = reply.send(Err(reload_cancelled())); }
                        return Ok(());
                    }
                    result = load_bundle(&manager, None) => result,
                };
                let result = if changes.has_changed().unwrap_or(false) {
                    if reply.is_none() {
                        continue;
                    }
                    Err(PcsError::Config(
                        "configuration changed during reload; retry after saving".into(),
                    ))
                } else {
                    snapshot.and_then(|bundle| {
                        validate_locked(&locked, &bundle.snapshot.config)?;
                        if reply.is_some() || bundle.files != published.files {
                            version = writer.publish(bundle.snapshot.clone());
                            published = bundle;
                            bus.publish(ControlEvent::SystemReloaded { version })?;
                        }
                        deadline = None;
                        Ok(version)
                    })
                };
                match reply {
                    Some(reply) => {
                        let _ = reply.send(result);
                    }
                    None => match result {
                        Ok(_) => {}
                        Err(error @ PcsError::Bus(_)) => return Err(error),
                        Err(error) => tracing::warn!(%error, "configuration reload rejected"),
                    },
                }
            }
        }
        .await;
        requests.close();
        while let Ok(command) = requests.try_recv() {
            match command {
                ConfigCommand::Reload(reply) => {
                    let _ = reply.send(Err(reload_cancelled()));
                }
                ConfigCommand::Inspect(_, reply) => {
                    let _ = reply.send(Err(ConfigControlError::Backend(reload_cancelled())));
                }
            }
        }
        result
    });
    Ok((ConfigReloadHandle(request), worker))
}

async fn wait_until(deadline: Option<Instant>) {
    if let Some(deadline) = deadline {
        tokio::time::sleep_until(deadline).await;
    } else {
        std::future::pending::<()>().await;
    }
}

fn config_error(path: &Path, error: impl std::fmt::Display) -> PcsError {
    PcsError::Config(format!("{}: {error}", path.display()))
}

async fn read_document<T: DeserializeOwned>(
    files: &mut BTreeMap<Target, ConfigFile>,
    target: Target,
    path: PathBuf,
    edit: Option<(Target, &str)>,
) -> Result<T, PcsError> {
    let text = match edit {
        Some((selected, text)) if selected == target => text.to_owned(),
        _ => tokio::fs::read_to_string(&path)
            .await
            .map_err(|error| config_error(&path, error))?,
    };
    let parsed = toml::from_str(&text).map_err(|error| {
        if matches!(target, Target::Runtime | Target::Models) {
            // Parser diagnostics can quote a malformed credential.
            let mut message = String::from("invalid TOML or configuration fields");
            if let Some(span) = error.span() {
                let line = text.as_bytes()[..span.start.min(text.len())]
                    .iter()
                    .filter(|&&byte| byte == b'\n')
                    .count()
                    + 1;
                message.push_str(&format!(" near line {line}"));
            }
            config_error(&path, message)
        } else {
            config_error(&path, error.message())
        }
    })?;
    files.insert(target, ConfigFile { path, text });
    Ok(parsed)
}

fn protected_component(path: &Path) -> bool {
    path.components().any(|part| {
        let name = part.as_os_str().to_string_lossy();
        let name = name.trim_end_matches([' ', '.']);
        ["control-auth.d", "extensions-private.d"]
            .iter()
            .any(|p| name.eq_ignore_ascii_case(p))
    })
}

async fn managed_path(root: &Path, relative: &Path) -> Result<PathBuf, PcsError> {
    if protected_component(relative)
        || !relative
            .components()
            .all(|part| matches!(part, Component::CurDir | Component::Normal(_)))
    {
        return Err(config_error(
            relative,
            "expected a path inside the config directory",
        ));
    }
    let path = root.join(relative);
    let resolved = tokio::fs::canonicalize(&path)
        .await
        .map_err(|error| config_error(&path, error))?;
    if !matches!(resolved.strip_prefix(root), Ok(path) if !protected_component(path)) {
        return Err(config_error(
            &path,
            "path resolves outside the config directory",
        ));
    }
    Ok(resolved)
}

fn validate_runtime(config: &RuntimeConfig) -> Result<(), String> {
    if config.schema_version != "0.4" {
        return Err("unsupported schema_version".into());
    }
    if config.config_debounce_ms != 100 {
        return Err("config_debounce_ms must be 100".into());
    }
    if config.sqlite_path.as_os_str().is_empty() {
        return Err("sqlite_path must not be empty".into());
    }
    if config.control_plane.enabled && !config.control_plane.bind_addr.ip().is_loopback() {
        return Err("control_plane.bind_addr must be loopback".into());
    }
    if !(1..=tokio::sync::Semaphore::MAX_PERMITS).contains(&config.qos.max_concurrent_requests) {
        return Err("qos.max_concurrent_requests is out of range".into());
    }
    let wait = Duration::from_millis(config.qos.preempt_wait_ms);
    if Instant::now().checked_add(wait).is_none() {
        return Err("qos.preempt_wait_ms is out of range".into());
    }
    let one = &config.system_one;
    if !unit(one.confidence_low)
        || !unit(one.confidence_high)
        || one.confidence_low > one.confidence_high
    {
        return Err("system_one confidence bounds must be ordered within [0, 1]".into());
    }
    if config.model_routing.is_empty() {
        if one.provider == SystemOneProvider::TypesafeJev {
            validate_endpoint(&one.endpoint, &one.model)?;
        }
        if let Some(two) = &config.system_two {
            for tier in [
                &two.tiers.deliberative,
                &two.tiers.expressive,
                &two.tiers.fast_utility,
            ] {
                validate_endpoint(&tier.endpoint, &tier.model)?;
            }
        }
        if let Some(embed) = &config.embedding {
            if embed.dimension == 0 {
                return Err("embedding.dimension must be positive".into());
            }
            if embed.provider == EmbeddingProvider::OpenaiCompat {
                validate_endpoint(&embed.endpoint, &embed.model)?;
            }
        }
    }
    crate::model_router::compile_routing_config(config).map_err(|err| err.to_string())?;
    Ok(())
}

fn validate_endpoint(endpoint: &str, model: &str) -> Result<(), &'static str> {
    let url = reqwest::Url::parse(endpoint).map_err(|_| "invalid inference endpoint")?;
    if !matches!(url.scheme(), "http" | "https")
        || url.host().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
    {
        return Err("inference endpoint must be an HTTP(S) URL without embedded credentials");
    }
    if model.trim().is_empty() {
        return Err("inference model must not be empty");
    }
    Ok(())
}

fn unit(value: f64) -> bool {
    (0.0..=1.0).contains(&value)
}

fn validate_persona(persona: &PersonaManifest) -> Result<(), &'static str> {
    if [
        persona.persona_id.as_str(),
        &persona.display_name,
        &persona.identity_summary,
    ]
    .iter()
    .any(|field| field.trim().is_empty())
    {
        return Err("persona identity fields must not be empty");
    }
    if persona
        .dynamics_prior
        .motivation
        .as_ref()
        .is_some_and(|m| !m.valid())
    {
        return Err("invalid motivation parameters");
    }
    let DynamicsPrior {
        motivation: _,
        eps_min,
        eps_max,
        gamma_0,
        alpha_cbf,
        dmn_idle_threshold_ms,
        dmn_private_only: _,
        metabolic_token_cost_scale,
        external_metabolic_cap_per_min,
        external_energy_floor,
        stress_sensitivity,
        setpoints,
        recovery_rates,
    } = persona.dynamics_prior;
    if !(0.0 < eps_min && eps_min < eps_max && eps_max < 1.0) {
        return Err("dynamics_prior must satisfy 0 < eps_min < eps_max < 1");
    }
    if !unit(gamma_0)
        || gamma_0 == 0.0
        || gamma_0 == 1.0
        || !alpha_cbf.is_finite()
        || alpha_cbf <= 0.0
        || dmn_idle_threshold_ms == 0
    {
        return Err("invalid DCBF or DMN parameters");
    }
    if !metabolic_token_cost_scale.is_finite()
        || metabolic_token_cost_scale < 0.0
        || !unit(external_metabolic_cap_per_min)
        || !(eps_min..=eps_max).contains(&external_energy_floor)
        || !unit(stress_sensitivity)
    {
        return Err("invalid metabolic or stress parameters");
    }
    if !<[f64; 4]>::from(setpoints)
        .iter()
        .all(|x| eps_min < *x && *x < eps_max)
        || !<[f64; 4]>::from(recovery_rates)
            .iter()
            .all(|x| x.is_finite() && *x > 0.0)
    {
        return Err("invalid drive setpoints or recovery rates");
    }
    Ok(())
}

fn validate_seeds(seeds: &SeedLoreFile) -> Result<(), &'static str> {
    let mut ids = HashSet::new();
    for entity in &seeds.seed_entities {
        if entity.seed_id.trim().is_empty()
            || !ids.insert(entity.seed_id.as_str())
            || entity.canonical_name.trim().is_empty()
            || !(-1.0..=1.0).contains(&entity.trust)
            || !(-1.0..=1.0).contains(&entity.warmth)
        {
            return Err("invalid or duplicate seed entity");
        }
    }
    let entities = ids.clone();
    for episode in &seeds.seed_episodes {
        if episode.seed_id.trim().is_empty()
            || !ids.insert(episode.seed_id.as_str())
            || !unit(episode.salience)
            || episode
                .linked_seed_entities
                .iter()
                .any(|id| !entities.contains(id.as_str()))
        {
            return Err("invalid or duplicate seed episode");
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use super::*;
    use pcs_core::{
        bus::{SubscriberMailbox, TelemetryBroadcast},
        state::create_state_slot,
    };

    const RUNTIME: &str = include_str!("../../../config/runtime.toml");
    const MODELS: &str = include_str!("../../../config/models.toml");
    const PERSONA: &str = include_str!("../../../config/personas/default.toml");
    const SEEDS: &str = include_str!("../../../config/personas/default_seeds.toml");

    #[test]
    fn fatigue_configuration_is_opt_in_and_validated() -> Result<(), Box<dyn std::error::Error>> {
        for template in [
            PERSONA,
            include_str!("../../../config/bootstrap/personas/default.toml"),
        ] {
            let mut persona: PersonaManifest = toml::from_str(template)?;
            validate_persona(&persona)?;
            let cfg = persona
                .dynamics_prior
                .motivation
                .as_mut()
                .ok_or("missing motivation")?;
            assert_eq!(cfg.slow_fatigue_weight, 0.0);
            assert!(cfg.assess_reception);
            cfg.slow_fatigue_weight = 0.25;
            assert!(cfg.valid());
            for (weight, seconds) in [
                (-0.1, 1800.0),
                (1.1, 1800.0),
                (f64::NAN, 1800.0),
                (0.25, 0.0),
                (0.25, f64::INFINITY),
                (0.25, cfg.half_life_seconds[0]),
            ] {
                cfg.slow_fatigue_weight = weight;
                cfg.slow_half_life_seconds = seconds;
                assert!(!cfg.valid());
            }
            assert!(validate_persona(&persona).is_err());
            let legacy: PersonaManifest = toml::from_str(
                &template
                    .lines()
                    .filter(|s| !s.starts_with("slow_") && !s.starts_with("assess_reception"))
                    .collect::<Vec<_>>()
                    .join("\n"),
            )?;
            validate_persona(&legacy)?;
            let legacy = legacy
                .dynamics_prior
                .motivation
                .ok_or("missing motivation")?;
            assert_eq!(legacy.slow_fatigue_weight, 0.0);
            assert!(!legacy.assess_reception);
        }
        Ok(())
    }

    fn replace(path: &Path, body: &str) -> Result<(), Box<dyn std::error::Error>> {
        let parent = path.parent().ok_or("missing parent")?;
        let mut temp = tempfile::NamedTempFile::new_in(parent)?;
        temp.write_all(body.as_bytes())?;
        temp.persist(path)?;
        Ok(())
    }

    async fn reloaded(mailbox: &SubscriberMailbox) -> Result<u64, Box<dyn std::error::Error>> {
        let event = tokio::time::timeout(Duration::from_secs(4), mailbox.recv()).await?;
        match event.as_deref() {
            Some(ControlEvent::SystemReloaded { version }) => Ok(*version),
            _ => Err("expected SystemReloaded".into()),
        }
    }

    async fn assert_no_reload(mailbox: &SubscriberMailbox) {
        assert!(
            tokio::time::timeout(Duration::from_millis(450), mailbox.recv())
                .await
                .is_err()
        );
    }

    struct Harness {
        _dir: tempfile::TempDir,
        handle: ConfigReloadHandle,
        _stop: tokio_util::sync::DropGuard,
    }

    async fn harness() -> Result<Harness, Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        std::fs::create_dir(dir.path().join("personas"))?;
        std::fs::write(dir.path().join("runtime.toml"), RUNTIME)?;
        std::fs::write(dir.path().join("models.toml"), MODELS)?;
        std::fs::write(dir.path().join("personas/default.toml"), PERSONA)?;
        std::fs::write(dir.path().join("personas/default_seeds.toml"), SEEDS)?;
        let manager = ConfigManager::new(dir.path());
        let (_reader, writer) = create_state_slot(load_initial_snapshot(&manager).await?);
        let bus = ReliableControlBus::new(TelemetryBroadcast::new());
        let stop = CancellationToken::new();
        let (handle, _worker) = spawn_config_watcher(manager, writer, bus, stop.clone()).await?;
        Ok(Harness {
            _dir: dir,
            handle,
            _stop: stop.drop_guard(),
        })
    }

    async fn validate(
        harness: &Harness,
        structured: Value,
    ) -> Result<Value, Box<dyn std::error::Error>> {
        Ok(harness
            .handle
            .config(ConfigRequest::Validate {
                target: "models".into(),
                toml: None,
                structured: Some(structured),
            })
            .await
            .map_err(|error| format!("{error:?}"))?)
    }

    #[tokio::test]
    async fn protected_assets_cannot_be_opened_as_config() -> Result<(), Box<dyn std::error::Error>>
    {
        let tmp = tempfile::tempdir()?;
        let root = tmp.path().canonicalize()?;
        for name in ["control-auth.d", "Extensions-Private.D"] {
            std::fs::create_dir(root.join(name))?;
            let relative = Path::new(name).join("settings.toml");
            std::fs::write(root.join(&relative), "valid = true")?;
            assert!(managed_path(&root, &relative).await.is_err());
        }
        Ok(())
    }

    #[tokio::test]
    async fn bundle_exposes_rich_presets_model_schema_and_effective_kinds(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let harness = harness().await?;
        let bundle = harness
            .handle
            .config(ConfigRequest::Bundle)
            .await
            .map_err(|error| format!("{error:?}"))?;
        assert_eq!(bundle["presets"].as_array().map(Vec::len), Some(20));
        assert_eq!(bundle["presets"][0]["title"], "OpenAI");
        let schema = &bundle["model_schema"];
        assert_eq!(schema["embedding_dimension"], 1536);
        assert_eq!(schema["kinds"][0]["kind"], "chat");
        assert_eq!(
            schema["kinds"][2],
            json!({"kind":"judge","protocols":["typesafe_jev","mock"]})
        );
        let roles = schema["roles"].as_array().ok_or("roles")?;
        assert_eq!(roles.len(), 8);
        assert_eq!(
            roles[0],
            json!({"role":"attention_judge","accepts":["judge","chat"],"shared_dimension":false})
        );
        assert_eq!(roles[6]["role"], "memory_embedder");
        assert_eq!(roles[6]["accepts"], json!(["embedding"]));
        assert_eq!(roles[6]["shared_dimension"], true);
        let models = bundle["parsed"]["models"]["models"]
            .as_array()
            .ok_or("models")?;
        let kind_of = |id: &str| {
            models
                .iter()
                .find(|model| model["id"] == id)
                .map(|model| model["effective_kind"].clone())
        };
        assert_eq!(kind_of("gpt4o"), Some(json!("chat")));
        assert_eq!(kind_of("jev_latest"), Some(json!("judge")));
        assert_eq!(kind_of("openai_embed_small"), Some(json!("embedding")));

        // The read-only projection must be accepted back unchanged and never be stored.
        let echoed = validate(&harness, bundle["parsed"]["models"].clone()).await?;
        assert_eq!(echoed["valid"], true, "{echoed}");
        assert!(!echoed["normalized_toml"]
            .as_str()
            .ok_or("normalized")?
            .contains("effective_kind"));
        Ok(())
    }

    #[tokio::test]
    async fn validation_surfaces_routing_errors_and_scrubs_credentials(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let harness = harness().await?;
        let bundle = harness
            .handle
            .config(ConfigRequest::Bundle)
            .await
            .map_err(|error| format!("{error:?}"))?;

        let mut routed = bundle["parsed"]["models"].clone();
        routed["routes"]["memory_embedder"]["models"] = json!(["gpt4o"]);
        let result = validate(&harness, routed).await?;
        assert_eq!(result["valid"], false);
        assert!(
            result["errors"][0]
                .as_str()
                .ok_or("error")?
                .contains("route 'memory_embedder' accepts embedding, model 'gpt4o' is chat"),
            "{result}"
        );

        let mut kinds = bundle["parsed"]["models"].clone();
        kinds["models"][0]["kind"] = json!("embedding");
        let result = validate(&harness, kinds).await?;
        assert!(result["errors"][0]
            .as_str()
            .ok_or("error")?
            .contains("embedding model 'gpt4o' must specify a positive dimension"));

        // A credential that leaks into an id-bearing error message is replaced.
        let leaked = json!({
            "providers": [
                {"id":"sk-test-secret-123","preset":"mock"},
                {"id":"sk-test-secret-123","preset":"mock","api_key":"sk-test-secret-123"}
            ],
            "models": [], "routes": {}
        });
        let result = validate(&harness, leaked).await?;
        let message = result["errors"][0].as_str().ok_or("error")?;
        assert!(
            message.contains("duplicate provider id '[redacted]'"),
            "{message}"
        );
        assert!(!message.contains("sk-test-secret-123"));

        // Parser-level failures never quote the neighbouring inline credential.
        let result = harness
            .handle
            .config(ConfigRequest::Validate {
                target: "models".into(),
                toml: Some(
                    "[[providers]]\nid = \"p\"\napi_key = \"sk-inline-secret-456\"\nauth_required = \"sk-inline-secret-456\"\n"
                        .into(),
                ),
                structured: None,
            })
            .await
            .map_err(|error| format!("{error:?}"))?;
        let message = result["errors"][0].as_str().ok_or("error")?;
        assert!(message.contains("near line"), "{message}");
        assert!(!result.to_string().contains("sk-inline-secret-456"));

        let long = "x".repeat(900);
        let scrubbed = scrub(&long, &[]);
        assert_eq!(scrubbed.chars().count(), 500);
        assert_eq!(scrub("a sk-1 b", &["sk-1".into()]), "a [redacted] b");
        Ok(())
    }

    #[tokio::test]
    async fn test_corrupted_toml_and_atomic_rename_reload_safety(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let runtime = dir.path().join("runtime.toml");
        let models = dir.path().join("models.toml");
        let persona = dir.path().join("personas/default.toml");
        std::fs::create_dir(dir.path().join("personas"))?;
        std::fs::write(&runtime, RUNTIME)?;
        std::fs::write(&models, MODELS)?;
        std::fs::write(&persona, PERSONA)?;
        std::fs::write(dir.path().join("personas/default_seeds.toml"), SEEDS)?;
        let manager = ConfigManager::new(dir.path());
        std::fs::write(
            &models,
            "[[providers]]\nid = \"bad-provider\"\nauth_required = \"credential-test-sentinel\"\n",
        )?;
        let bad = load_initial_snapshot(&manager).await;
        assert!(matches!(bad, Err(PcsError::Config(message))
            if message.contains("near line") && !message.contains("credential-test-sentinel")));
        std::fs::write(&models, MODELS)?;
        let (reader, writer) = create_state_slot(load_initial_snapshot(&manager).await?);
        let before = reader.load();
        let bus = ReliableControlBus::new(TelemetryBroadcast::new());
        let mailbox = bus.subscribe("config-test")?;
        let stop = CancellationToken::new();
        let _cleanup = stop.clone().drop_guard();
        let (reload, watcher) = spawn_config_watcher(manager, writer, bus, stop.clone()).await?;

        replace(&runtime, "this is not TOML [")?;
        assert_no_reload(&mailbox).await;
        assert!(std::sync::Arc::ptr_eq(&before, &reader.load()));

        replace(
            &runtime,
            &RUNTIME.replace("max_concurrent_requests = 4", "max_concurrent_requests = 0"),
        )?;
        assert_no_reload(&mailbox).await;
        assert!(std::sync::Arc::ptr_eq(&before, &reader.load()));

        replace(
            &runtime,
            &RUNTIME.replace("max_concurrent_requests = 4", "max_concurrent_requests = 5"),
        )?;
        assert_eq!(reloaded(&mailbox).await?, 1);
        assert_eq!(reader.load().config.qos.max_concurrent_requests, 5);

        let valid = reader.load();
        replace(&persona, "[invalid")?;
        assert_no_reload(&mailbox).await;
        assert!(std::sync::Arc::ptr_eq(&valid, &reader.load()));

        replace(
            &persona,
            &toml::to_string(&PersonaManifest {
                display_name: "新名称".into(),
                ..toml::from_str(PERSONA)?
            })?,
        )?;
        assert_eq!(reloaded(&mailbox).await?, 2);
        assert_eq!(reader.load().persona.display_name, "新名称");
        assert_eq!(reader.load().config.qos.max_concurrent_requests, 5);

        // Changing embedding dimension during hot reload must be rejected.
        replace(
            &models,
            &MODELS.replace("dimension = 1536", "dimension = 3072"),
        )?;
        assert_no_reload(&mailbox).await;
        assert_eq!(
            reader.load().config.effective_embedding_dimension(),
            Some(1536)
        );

        // Changing a non-embedding route in models.toml hot reloads cleanly.
        replace(
            &models,
            &MODELS.replace(
                "models = [\"gpt4o\", \"claude_sonnet\", \"deepseek_chat\"]",
                "models = [\"claude_sonnet\", \"gpt4o\"]",
            ),
        )?;
        assert_eq!(reloaded(&mailbox).await?, 3);
        let route = reader
            .load()
            .config
            .model_routing
            .routes
            .get("executive_planner")
            .ok_or("missing executive_planner route")?
            .clone();
        assert_eq!(route.models, vec!["claude_sonnet", "gpt4o"]);

        let (queued, reply) = oneshot::channel();
        reload.0.try_send(ConfigCommand::Reload(queued))?;
        stop.cancel();
        watcher.await??;
        assert!(matches!(reply.await?, Err(PcsError::Cancelled(_))));
        assert!(matches!(reload.reload().await, Err(PcsError::Cancelled(_))));
        Ok(())
    }
}

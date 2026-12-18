//! Loopback REST and per-connection telemetry over Axum 0.8.

mod auth;

use std::{collections::BTreeMap, net::SocketAddr, sync::Arc, time::Duration};

use axum::{
    body::{Body, Bytes},
    extract::{
        rejection::JsonRejection, DefaultBodyLimit, Extension, Path, RawQuery, Request, State,
    },
    http::{header, HeaderMap, HeaderName, HeaderValue, Method, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use pcs_core::{
    bus::{TelemetryBroadcast, TelemetryEvent},
    clock::TimeSource,
    error::PcsError,
    future::BoxFuture,
    ports::AdapterHostContext,
    schema::{ControlPlaneConfig, Disclosure, Percept, PerceptOriginClass, TrackId},
    security::{ArenaKey, ConfidentialityScope, IntegrityLevel, SecurityLabel},
    state::WorldState,
};
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::{
    io::{self, AsyncWriteExt},
    net::TcpListener,
    sync::broadcast,
};
use tokio_util::{io::ReaderStream, sync::CancellationToken};
use uuid::Uuid;

pub use auth::{secure_directory, LocalAuth};

type CancelTask = dyn Fn(Uuid) -> BoxFuture<'static, Result<bool, PcsError>> + Send + Sync;
type ReloadConfig = dyn Fn() -> BoxFuture<'static, Result<u64, PcsError>> + Send + Sync;
type QueryControl =
    dyn Fn(ControlRequest) -> BoxFuture<'static, Result<Value, ControlFailure>> + Send + Sync;

pub struct ConfigInput {
    pub toml: Option<String>,
    pub structured: Option<Value>,
}

/// Closed dispatch table. Request data cannot select another operation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Operation {
    Instances,
    PortStatus,
    PortLogin,
    PortPoll,
    PortRespond,
    PortEnd,
    PortAccess,
    Settings,
    Validate,
    Save,
    Credential,
    Resource,
    Graph,
    Create,
    Revise,
    History,
    Retention,
    SetRetention,
    Rates,
    SetRates,
    Billing,
}

pub enum ControlRequest {
    Extended {
        operation: Operation,
        id: String,
        body: Value,
    },
    ConfigBundle,
    ConfigValidate {
        target: String,
        input: ConfigInput,
    },
    ConfigApply {
        target: String,
        plugin_confirmation: Option<String>,
        expected_version: u64,
        input: ConfigInput,
    },
    ConfigProviderTest {
        provider_id: String,
        structured: Option<Value>,
        model_hint: Option<String>,
    },
    ConfigProviderModels {
        provider_id: String,
        structured: Option<Value>,
    },
    MemoryOverview,
    MemoryRecall {
        attachments: Vec<pcs_core::schema::MediaUpload>,
        arena_key: ArenaKey,
        clearance: ConfidentialityScope,
        query: String,
        limit: usize,
        include_invalidated: bool,
        /// Inspect what the agent would see under the MC-1 release rules.
        as_agent: bool,
        /// Viewer integrity for `as_agent` inspection.
        viewer_integrity: IntegrityLevel,
    },
    MemoryEpisodeInvalidate {
        episode_id: Uuid,
        reason: Option<String>,
    },
    MemoryEpisodeDisclosure {
        episode_id: Uuid,
        tier: Disclosure,
    },
    MemoryReleases {
        limit: usize,
    },
    MemoryEntityUpsert {
        entity_id: String,
        payload: MemoryEntityPayload,
    },
}

pub enum ControlFailure {
    Conflict,
    Invalid(Vec<String>),
    NotFound(String),
    Backend(PcsError),
}

pub struct ControlHooks {
    pub media: Option<Arc<dyn pcs_core::ports::MediaIngress>>,
    pub reload: Arc<ReloadConfig>,
    pub cancel_task: Arc<CancelTask>,
    pub query: Arc<QueryControl>,
    pub model_routing: Arc<dyn Fn() -> Value + Send + Sync>,
    pub usage_summary: Arc<dyn Fn() -> Value + Send + Sync>,
}

pub struct ControlSettings {
    bind: SocketAddr,
    bearer: Option<String>,
    totp: Option<auth::AuthService>,
    debug_bind: Option<SocketAddr>,
    allow_unauthenticated_write: bool,
}

impl ControlSettings {
    pub fn from_config(config: &ControlPlaneConfig) -> Result<Self, PcsError> {
        let token = std::env::var(&config.auth_token_env)
            .ok()
            .filter(|s| !s.trim().is_empty());
        Self::new(
            config.bind_addr,
            token,
            config.allow_unauthenticated_local_control,
        )
    }

    pub fn new(
        bind: SocketAddr,
        bearer: Option<String>,
        allow_unauthenticated_write: bool,
    ) -> Result<Self, PcsError> {
        if !bind.ip().is_loopback()
            || bearer
                .as_ref()
                .is_some_and(|s| s.is_empty() || !s.bytes().all(|b| b.is_ascii_graphic()))
        {
            return Err(PcsError::Config(
                "control plane requires a loopback bind and a valid Bearer token".into(),
            ));
        }
        Ok(Self {
            bind,
            bearer,
            totp: None,
            debug_bind: None,
            allow_unauthenticated_write,
        })
    }

    pub fn with_local_auth(
        config: &ControlPlaneConfig,
        local: &LocalAuth,
    ) -> Result<Option<Self>, PcsError> {
        let auth = local.verifier().map_err(control_error)?;
        auth.map(|totp| {
            let mut settings = Self::new(
                config.bind_addr,
                None,
                config.allow_unauthenticated_local_control,
            )?;
            settings.totp = Some(totp);
            Ok(settings)
        })
        .transpose()
    }

    pub fn local_debug(config: &ControlPlaneConfig, port: u16) -> Result<Self, PcsError> {
        let mut settings = Self::new(
            config.bind_addr,
            None,
            config.allow_unauthenticated_local_control,
        )?;
        settings.debug_bind = Some(SocketAddr::from(([127, 0, 0, 1], port)));
        Ok(settings)
    }

    fn verifier(&self) -> Option<&auth::AuthService> {
        self.totp.as_ref()
    }

    pub fn bind_addr(&self) -> SocketAddr {
        self.bind
    }

    pub fn has_bearer(&self) -> bool {
        self.bearer.is_some()
    }

    pub fn is_local_debug(&self) -> bool {
        self.debug_bind.is_some()
    }
}

struct ControlState {
    world: WorldState,
    host: AdapterHostContext,
    clock: Arc<dyn TimeSource>,
    telemetry: TelemetryBroadcast,
    settings: ControlSettings,
    hooks: ControlHooks,
    stop_intake: CancellationToken,
    stop_server: CancellationToken,
}

pub struct ControlPlaneServer(Arc<ControlState>);

impl ControlPlaneServer {
    pub fn new(
        world: WorldState,
        host: AdapterHostContext,
        clock: Arc<dyn TimeSource>,
        telemetry: TelemetryBroadcast,
        settings: ControlSettings,
        hooks: ControlHooks,
        stop_intake: CancellationToken,
    ) -> Self {
        Self(Arc::new(ControlState {
            world,
            host,
            clock,
            telemetry,
            settings,
            hooks,
            stop_intake,
            stop_server: CancellationToken::new(),
        }))
    }

    pub async fn serve(
        self,
        listener: TcpListener,
        shutdown: CancellationToken,
    ) -> Result<(), PcsError> {
        let address = listener.local_addr().map_err(control_error)?;
        if !address.ip().is_loopback() {
            return Err(control_error("listener must be bound to loopback"));
        }
        let Some(debug_bind) = self.0.settings.debug_bind else {
            return self.serve_listener(listener, shutdown, false).await;
        };
        let debug = TcpListener::bind(debug_bind).await.map_err(control_error)?;
        tokio::try_join!(
            self.serve_listener(listener, shutdown.clone(), false),
            self.serve_listener(debug, shutdown, true),
        )?;
        Ok(())
    }

    async fn serve_listener(
        &self,
        listener: TcpListener,
        shutdown: CancellationToken,
        debug: bool,
    ) -> Result<(), PcsError> {
        let stream_shutdown = self.0.stop_server.clone();
        let signal = async move {
            shutdown.cancelled().await;
            stream_shutdown.cancel();
        };
        let router = if debug {
            control_router(self, true)
        } else {
            build_control_router(self)
        };
        axum::serve(listener, router)
            .with_graceful_shutdown(signal)
            .await
            .map_err(control_error)
    }
}

pub fn build_control_router(server: &ControlPlaneServer) -> Router {
    control_router(server, false)
}

fn control_router(server: &ControlPlaneServer, debug: bool) -> Router {
    let state = server.0.clone();
    use Operation::*;
    let read = |op| get(extended).layer(Extension(op));
    let write = |op| post(extended).layer(Extension(op));
    let update = |op| axum::routing::put(extended).layer(Extension(op));
    Router::new()
        .route("/api/v1/health", get(health))
        .route("/api/v1/plugins/instances", read(Instances))
        .route(
            "/api/v1/plugins/instances/{instance}/status",
            read(PortStatus),
        )
        .route(
            "/api/v1/plugins/instances/{instance}/access",
            update(PortAccess),
        )
        .route(
            "/api/v1/plugins/instances/{instance}/interactions",
            write(PortLogin),
        )
        .route(
            "/api/v1/plugins/instances/{instance}/interactions/{session}",
            read(PortPoll).merge(axum::routing::delete(extended).layer(Extension(PortEnd))),
        )
        .route(
            "/api/v1/plugins/instances/{instance}/interactions/{session}/respond",
            write(PortRespond),
        )
        .route(
            "/api/v1/plugins/instances/{instance}/settings",
            read(Settings).merge(update(Save)),
        )
        .route(
            "/api/v1/plugins/instances/{instance}/settings/validate",
            write(Validate),
        )
        .route(
            "/api/v1/plugins/instances/{instance}/credentials",
            write(Credential),
        )
        .route("/api/v1/memory/graph", write(Graph))
        .route("/api/v1/memory/episodes", write(Create))
        .route(
            "/api/v1/memory/episodes/{episode_id}/revisions",
            write(Revise),
        )
        .route("/api/v1/telemetry/query", write(History))
        .route(
            "/api/v1/telemetry/settings",
            read(Retention).merge(update(SetRetention)),
        )
        .route("/api/v1/billing/rates", read(Rates).merge(update(SetRates)))
        .route("/api/v1/billing/query", write(Billing))
        .route("/api/v1/state", get(snapshot))
        .route("/api/v1/events/stream", get(events))
        .route("/api/v1/config/bundle", get(config_bundle))
        .route("/api/v1/config/validate", post(config_validate))
        .route("/api/v1/config/{target}", axum::routing::put(config_apply))
        .route("/api/v1/config/providers/test", post(config_provider_test))
        .route(
            "/api/v1/config/providers/models",
            post(config_provider_models),
        )
        .route("/api/v1/memory/overview", get(memory_overview))
        .route(
            "/api/v1/memory/episodes/{episode_id}/invalidate",
            post(memory_episode_invalidate),
        )
        .route(
            "/api/v1/memory/episodes/{episode_id}/disclosure",
            axum::routing::put(memory_episode_disclosure),
        )
        .route("/api/v1/memory/releases", get(memory_releases))
        .route(
            "/api/v1/memory/entities/",
            axum::routing::put(|| async { invalid_entity_id() }),
        )
        .route(
            "/api/v1/memory/entities/{entity_id}",
            axum::routing::put(memory_entity_upsert),
        )
        .route("/api/v1/control/feedback", axum::routing::put(feedback))
        .route(
            "/api/v1/control/goals/evidence",
            axum::routing::put(goal_evidence),
        )
        .route("/api/v1/control/reload", post(reload))
        .route("/api/v1/control/interrupt", post(interrupt_body))
        .route(
            "/api/v1/control/interrupt/{arena_key}/{track_id}",
            post(interrupt_path),
        )
        .route("/api/v1/control/tasks/{task_id}/cancel", post(cancel_task))
        .layer(DefaultBodyLimit::max(128 * 1024))
        .route(
            "/api/v1/plugins/instances/{instance}/resources",
            write(Resource).layer(DefaultBodyLimit::max(14 * 1024 * 1024)),
        )
        .route(
            "/api/v1/control/percept",
            post(percept).layer(DefaultBodyLimit::max(14 * 1024 * 1024)),
        )
        .route(
            "/api/v1/memory/recall",
            post(memory_recall).layer(DefaultBodyLimit::max(14 * 1024 * 1024)),
        )
        .merge(
            Router::new()
                .route("/api/v1/auth/status", get(auth_status))
                .route("/api/v1/auth/pair/begin", post(auth::begin))
                .route("/api/v1/auth/pair/confirm", post(auth::confirm))
                .route("/api/v1/auth/login", post(auth::login))
                .route("/api/v1/auth/logout", post(auth::logout))
                .layer(DefaultBodyLimit::max(4 * 1024)),
        )
        .layer(middleware::from_fn_with_state(
            (state.clone(), debug),
            guard,
        ))
        .with_state(state)
}

#[derive(Clone)]
struct Access {
    principal: bool,
    debug: bool,
    session: Option<auth::SessionLease>,
}

async fn auth_status(
    State(state): State<Arc<ControlState>>,
    Extension(access): Extension<Access>,
) -> Json<Value> {
    let (mode, bound) = if let Some(auth) = state.settings.verifier() {
        ("totp", auth.bound())
    } else if access.debug {
        ("local_debug", false)
    } else if state.settings.debug_bind.is_some() {
        ("public", false)
    } else {
        ("legacy", false)
    };
    Json(json!({"mode":mode,"bound":bound,"authenticated":access.principal}))
}

async fn guard(
    State((state, debug)): State<(Arc<ControlState>, bool)>,
    mut request: Request,
    next: Next,
) -> Response {
    let private = [
        "/api/v1/auth/",
        "/api/v1/plugins/",
        "/api/v1/telemetry/",
        "/api/v1/billing/",
        "/api/v1/memory/",
    ]
    .iter()
    .any(|prefix| request.uri().path().starts_with(prefix));
    let mut response = match authorize_request(&state, debug, &mut request) {
        Err(status) => reject(request, status).await,
        Ok(true) => tokio::select! {
            biased;
            () = state.stop_intake.cancelled() => StatusCode::SERVICE_UNAVAILABLE.into_response(),
            response = next.run(request) => response,
        },
        Ok(false) => next.run(request).await,
    };
    if private {
        response
            .headers_mut()
            .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    }
    response
}

// With HTTP/1.1 the headers and body can arrive in separate writes.
// Closing on the headers alone can reset the client's connection before
// it reads the rejection on Windows. Discard small, already announced
// bodies only. Never ask for a payload or parse it after rejection.
async fn reject(request: Request, status: StatusCode) -> Response {
    const LIMIT: usize = 4096;
    let headers = request.headers();
    if request.version() == axum::http::Version::HTTP_11
        && !headers.contains_key(header::EXPECT)
        && !headers.contains_key(header::TRANSFER_ENCODING)
        && single_header(headers, header::CONTENT_LENGTH)
            .and_then(|s| s.parse::<usize>().ok())
            .is_some_and(|bytes| (1..=LIMIT).contains(&bytes))
    {
        let _ = tokio::time::timeout(
            Duration::from_millis(100),
            axum::body::to_bytes(request.into_body(), LIMIT),
        )
        .await;
    }
    status.into_response()
}

fn authorize_request(
    state: &ControlState,
    debug: bool,
    request: &mut Request,
) -> Result<bool, StatusCode> {
    let headers = request.headers();
    let Some(host) = single_header(headers, header::HOST).filter(|host| loopback_host(host)) else {
        return Err(StatusCode::FORBIDDEN);
    };
    if headers.contains_key(header::ORIGIN)
        && !single_header(headers, header::ORIGIN)
            .and_then(|value| value.strip_prefix("http://"))
            .is_some_and(|origin| origin.eq_ignore_ascii_case(host))
    {
        return Err(StatusCode::FORBIDDEN);
    }
    let bearer = single_header(headers, header::AUTHORIZATION)
        .and_then(|value| value.split_once(' '))
        .filter(|(kind, _)| kind.eq_ignore_ascii_case("bearer"))
        .map(|(_, token)| token);
    let verifier = state.settings.verifier();
    let session = bearer.and_then(|token| verifier?.authorize(token));
    let principal = debug
        || session.is_some()
        || state
            .settings
            .bearer
            .as_deref()
            .zip(bearer)
            .is_some_and(|(expected, token)| token_matches(token, expected));
    let path = request.uri().path();
    let auth_write = matches!(
        path,
        "/api/v1/auth/pair/begin"
            | "/api/v1/auth/pair/confirm"
            | "/api/v1/auth/login"
            | "/api/v1/auth/logout"
    );
    if auth_write && verifier.is_none() {
        return Err(StatusCode::NOT_FOUND);
    }
    let principal_only = request.method() == Method::PUT
        || path.starts_with("/api/v1/config/")
        || path.starts_with("/api/v1/plugins/")
        || path.starts_with("/api/v1/telemetry/")
        || path.starts_with("/api/v1/billing/")
        || path.starts_with("/api/v1/memory/")
        || path == "/api/v1/auth/logout";
    if principal_only && !principal {
        return Err(StatusCode::UNAUTHORIZED);
    }
    if verifier.is_some()
        && !principal
        && headers.contains_key(header::AUTHORIZATION)
        && path != "/api/v1/auth/status"
    {
        return Err(StatusCode::UNAUTHORIZED);
    }
    let is_write = matches!(
        *request.method(),
        Method::POST | Method::PUT | Method::DELETE
    );
    if is_write {
        if !single_header(headers, header::CONTENT_TYPE)
            .and_then(|value| value.split(';').next())
            .is_some_and(|mime| mime.trim().eq_ignore_ascii_case("application/json"))
        {
            return Err(StatusCode::UNSUPPORTED_MEDIA_TYPE);
        }
        if !auth_write
            && !principal
            && (!state.settings.allow_unauthenticated_write
                || headers.contains_key(header::AUTHORIZATION))
        {
            return Err(StatusCode::UNAUTHORIZED);
        }
        if state.stop_intake.is_cancelled() {
            return Err(StatusCode::SERVICE_UNAVAILABLE);
        }
    }
    request.extensions_mut().insert(Access {
        principal,
        debug,
        session,
    });
    Ok(is_write || principal_only)
}

fn single_header(headers: &HeaderMap, name: HeaderName) -> Option<&str> {
    let values = headers.get_all(name);
    let mut values = values.iter();
    let value = values.next()?.to_str().ok()?;
    values.next().is_none().then_some(value)
}

fn loopback_host(host: &str) -> bool {
    let host = host.to_ascii_lowercase();
    ["localhost", "127.0.0.1", "[::1]"]
        .into_iter()
        .any(|allowed| {
            host == allowed
                || host
                    .strip_prefix(allowed)
                    .and_then(|rest| rest.strip_prefix(':'))
                    .is_some_and(|port| {
                        !port.is_empty()
                            && port.bytes().all(|b| b.is_ascii_digit())
                            && port.parse::<u16>().is_ok()
                    })
        })
}

fn token_matches(candidate: &str, expected: &str) -> bool {
    candidate.len() == expected.len()
        && candidate
            .bytes()
            .zip(expected.bytes())
            .fold(0, |diff, (a, b)| diff | (a ^ b))
            == 0
}

async fn health() -> Json<Value> {
    Json(json!({"status":"ok"}))
}

async fn snapshot(
    State(state): State<Arc<ControlState>>,
    Extension(access): Extension<Access>,
) -> Json<Value> {
    let contexts = state.world.contexts.load();
    let execution = state.world.execution.load();
    let config = state.world.config.load();
    if !access.principal {
        let public_turns: usize = contexts
            .values()
            .map(|arena| {
                arena
                    .frozen_turns
                    .iter()
                    .filter(|turn| turn.label.can_flow_to(&ConfidentialityScope::Public))
                    .count()
            })
            .sum();
        return Json(
            json!({"schema_version":config.config.schema_version,"public_turns":public_turns}),
        );
    }
    let arenas = contexts
        .iter()
        .map(|(key, value)| {
            let clearance = state
                .host
                .arena_registrar
                .get_active_cap(key)
                .map(|cap| cap.clearance().clone())
                .or_else(|| {
                    value
                        .frozen_turns
                        .iter()
                        .map(|turn| turn.label.confidentiality.clone())
                        .reduce(|left, right| left.join(&right))
                });
            let start = value.frozen_turns.len().saturating_sub(12);
            json!({"arena_key":key,"arena_seq":value.arena_seq,"turns":value.frozen_turns.len(),
            "recent_turns":&value.frozen_turns[start..],"clearance":clearance})
        })
        .collect::<Vec<_>>();
    let tasks = execution.running_tasks.values().map(|task| json!({"task_id":task.task_id,"arena_key":task.arena_key,"action_id":task.action_id,"track_id":task.track_id,"label":task.label,"started_mono_ms":task.started_mono_ms,"activity":task.activity})).collect::<Vec<_>>();
    let action_space = execution.action_space.iter().map(|(key, actions)| (key.to_string(), Value::Array(actions.iter().map(|action| json!({
        "action_id": action.action_id, "description": action.description, "min_integrity": action.min_integrity, "track_id": action.track_id,
    })).collect()))).collect::<serde_json::Map<_,_>>();
    let version = *state.world.config.subscribe().borrow();
    Json(
        json!({"runtime":{"schema_version":config.config.schema_version,"persona":config.persona.persona_id,
        "config_version":version,"display_name":config.persona.display_name,"identity_summary":config.persona.identity_summary,
        "dynamics_prior":config.persona.dynamics_prior,"qos":config.config.qos},
        "mind":mind_view(&state.world.mind.load(),state.clock.unix_now()),"contexts":arenas,"running_tasks":tasks,"action_space":action_space,
        "model_routing":(state.hooks.model_routing)(),"usage_summary":(state.hooks.usage_summary)()}),
    )
}

// The checkpoint contains deduplication rings, private contact keys and stable
// method fingerprints. None of them belongs to the polling API.
fn mind_view(mind: &pcs_core::schema::MindState, now: pcs_core::clock::UnixMs) -> Value {
    let agency = &mind.agency;
    let concerns=agency.concerns.iter().rev().filter(|c| c.visible(&c.arena,&c.label,now)).map(|c|json!({
        "id":c.id,"arena":c.arena,"label":c.label,"topic":c.topic,"note":c.note,"need":c.need,
        "updated":c.updated,"revision":c.revision,"reviewed":c.reviewed,
        "samples":c.samples.len(),"outcomes":c.results.len(),
        "preference":c.preference(now),"prospects":c.prospects(now),
    })).collect::<Vec<_>>();
    let trials = &agency.practice.trials;
    let recent = trials
        .iter()
        .rev()
        .take(16)
        .map(|t| {
            json!({
                "task_id":t.task,"arena":t.arena,"label":t.label,"at":t.at,
                "prior":t.prior,"returned":t.returned
            })
        })
        .collect::<Vec<_>>();
    json!({
        "root_drives":mind.root_drives, "modulators":mind.modulators,
        "slow_fatigue":mind.slow_fatigue, "emotion_traces":mind.emotion_traces,
        "temporal_goals":mind.temporal_goals, "interactions":mind.interactions,
        "updated_mono_ms":mind.updated_mono_ms,
        "agency":{"concerns":concerns,"recent_decisions":agency.recent_decisions(now).collect::<Vec<_>>(),
            "practice":{"retained":trials.len(),"recent":recent}}
    })
}

async fn control_query(state: &ControlState, request: ControlRequest) -> Response {
    let conflict = if matches!(&request, ControlRequest::MemoryEntityUpsert { .. }) {
        "entity hard anchor conflict"
    } else {
        "configuration version conflict"
    };
    match (state.hooks.query)(request).await {
        Ok(body) => Json(body).into_response(),
        Err(ControlFailure::Conflict) => {
            (StatusCode::CONFLICT, Json(json!({"errors":[conflict]}))).into_response()
        }
        Err(ControlFailure::Invalid(errors)) => (
            StatusCode::UNPROCESSABLE_ENTITY,
            Json(json!({"errors":errors})),
        )
            .into_response(),
        Err(ControlFailure::NotFound(message)) => {
            (StatusCode::NOT_FOUND, Json(json!({"errors":[message]}))).into_response()
        }
        Err(ControlFailure::Backend(error)) => http_error(error).into_response(),
    }
}

async fn extended(
    State(state): State<Arc<ControlState>>,
    Extension(access): Extension<Access>,
    Extension(operation): Extension<Operation>,
    Path(params): Path<BTreeMap<String, String>>,
    RawQuery(query): RawQuery,
    method: Method,
    bytes: Bytes,
) -> Response {
    if !access.principal {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    if query.is_some() {
        return memory_error(StatusCode::BAD_REQUEST, "unexpected query");
    }
    let id = params
        .get("instance")
        .or(params.get("episode_id"))
        .cloned()
        .unwrap_or_default();
    if !id.is_empty()
        && (id.len() > 128
            || !id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
            || id == "."
            || id == "..")
    {
        return memory_error(StatusCode::BAD_REQUEST, "invalid identifier");
    }
    if operation == Operation::Revise && Uuid::parse_str(&id).map_or(true, |u| u.to_string() != id)
    {
        return memory_error(StatusCode::BAD_REQUEST, "invalid episode id");
    }
    let mut body =
        if matches!(method, Method::GET | Method::HEAD | Method::DELETE) && bytes.is_empty() {
            json!({})
        } else {
            match serde_json::from_slice::<Value>(&bytes) {
                Ok(value) if value.is_object() => value,
                _ => return memory_error(StatusCode::UNPROCESSABLE_ENTITY, "expected JSON object"),
            }
        };
    if let Some(session) = params.get("session") {
        if Uuid::parse_str(session).map_or(true, |u| &u.to_string() != session) {
            return memory_error(StatusCode::BAD_REQUEST, "invalid interaction");
        }
        body["session"] = json!(session);
    }
    control_query(
        &state,
        ControlRequest::Extended {
            operation,
            id,
            body,
        },
    )
    .await
}

async fn config_bundle(State(state): State<Arc<ControlState>>) -> Response {
    control_query(&state, ControlRequest::ConfigBundle).await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ValidateRequest {
    target: String,
    toml: Option<String>,
    structured: Option<Value>,
}

async fn config_validate(
    State(state): State<Arc<ControlState>>,
    Json(body): Json<ValidateRequest>,
) -> Response {
    control_query(
        &state,
        ControlRequest::ConfigValidate {
            target: body.target,
            input: ConfigInput {
                toml: body.toml,
                structured: body.structured,
            },
        },
    )
    .await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ApplyRequest {
    plugin_confirmation: Option<String>,
    expected_version: u64,
    toml: Option<String>,
    structured: Option<Value>,
}

async fn config_apply(
    State(state): State<Arc<ControlState>>,
    Path(target): Path<String>,
    Json(body): Json<ApplyRequest>,
) -> Response {
    control_query(
        &state,
        ControlRequest::ConfigApply {
            target,
            expected_version: body.expected_version,
            plugin_confirmation: body.plugin_confirmation,
            input: ConfigInput {
                toml: body.toml,
                structured: body.structured,
            },
        },
    )
    .await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ProviderTestRequest {
    provider_id: String,
    structured: Option<Value>,
    model_hint: Option<String>,
}

async fn config_provider_test(
    State(state): State<Arc<ControlState>>,
    Json(body): Json<ProviderTestRequest>,
) -> Response {
    control_query(
        &state,
        ControlRequest::ConfigProviderTest {
            provider_id: body.provider_id,
            structured: body.structured,
            model_hint: body.model_hint,
        },
    )
    .await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ProviderModelsRequest {
    provider_id: String,
    structured: Option<Value>,
}

async fn config_provider_models(
    State(state): State<Arc<ControlState>>,
    Json(body): Json<ProviderModelsRequest>,
) -> Response {
    control_query(
        &state,
        ControlRequest::ConfigProviderModels {
            provider_id: body.provider_id,
            structured: body.structured,
        },
    )
    .await
}

async fn memory_overview(State(state): State<Arc<ControlState>>) -> Response {
    control_query(&state, ControlRequest::MemoryOverview).await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RecallRequest {
    #[serde(default)]
    attachments: Vec<pcs_core::schema::MediaUpload>,
    arena_key: String,
    query: String,
    limit: Option<usize>,
    #[serde(default)]
    include_invalidated: bool,
    #[serde(default)]
    as_agent: bool,
    viewer_integrity: Option<IntegrityLevel>,
}

fn memory_error(status: StatusCode, message: impl Into<String>) -> Response {
    (status, Json(json!({"errors": [message.into()]}))).into_response()
}

fn invalid_entity_id() -> Response {
    memory_error(
        StatusCode::UNPROCESSABLE_ENTITY,
        "entity_id must be nonempty and contain no whitespace or control characters",
    )
}

async fn memory_recall(
    State(state): State<Arc<ControlState>>,
    input: Result<Json<RecallRequest>, JsonRejection>,
) -> Response {
    let Json(body) = match input {
        Ok(input) => input,
        Err(error) => return memory_error(error.status(), error.body_text()),
    };
    if body.query.len() > 16_384 {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let arena_key = ArenaKey::from(body.arena_key.as_str());
    let Some(cap) = state.host.arena_registrar.get_active_cap(&arena_key) else {
        return memory_error(StatusCode::NOT_FOUND, "unknown arena");
    };
    control_query(
        &state,
        ControlRequest::MemoryRecall {
            attachments: body.attachments,
            arena_key,
            clearance: cap.clearance().clone(),
            query: body.query,
            limit: body.limit.unwrap_or(12).min(100),
            include_invalidated: body.include_invalidated,
            as_agent: body.as_agent,
            viewer_integrity: body.viewer_integrity.unwrap_or(IntegrityLevel::TrustedPeer),
        },
    )
    .await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DisclosureRequest {
    tier: Disclosure,
}

async fn memory_episode_disclosure(
    State(state): State<Arc<ControlState>>,
    Path(episode_id): Path<Uuid>,
    input: Result<Json<DisclosureRequest>, JsonRejection>,
) -> Response {
    let Json(body) = match input {
        Ok(body) => body,
        Err(error)
            if matches!(
                error.status(),
                StatusCode::BAD_REQUEST | StatusCode::UNPROCESSABLE_ENTITY
            ) =>
        {
            return memory_error(StatusCode::UNPROCESSABLE_ENTITY, error.body_text());
        }
        Err(error) => return error.into_response(),
    };
    control_query(
        &state,
        ControlRequest::MemoryEpisodeDisclosure {
            episode_id,
            tier: body.tier,
        },
    )
    .await
}

const RELEASES_DEFAULT: usize = 50;
const RELEASES_MAX: usize = 500;

async fn memory_releases(
    State(state): State<Arc<ControlState>>,
    RawQuery(query): RawQuery,
) -> Response {
    let mut limit = RELEASES_DEFAULT;
    for pair in query.as_deref().unwrap_or_default().split('&') {
        let Some(value) = pair.strip_prefix("limit=") else {
            continue;
        };
        match value.parse::<usize>() {
            Ok(value) => limit = value.min(RELEASES_MAX),
            Err(_) => {
                return memory_error(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "limit must be a nonnegative integer",
                )
            }
        }
    }
    control_query(&state, ControlRequest::MemoryReleases { limit }).await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EpisodeInvalidateRequest {
    reason: Option<String>,
}

async fn memory_episode_invalidate(
    State(state): State<Arc<ControlState>>,
    Path(episode_id): Path<Uuid>,
    body: Bytes,
) -> Response {
    // The guard still requires application/json when the optional body is omitted.
    let reason = if body.is_empty() {
        None
    } else {
        match Json::<EpisodeInvalidateRequest>::from_bytes(&body) {
            Ok(Json(payload)) => payload.reason,
            Err(error) => return memory_error(error.status(), error.body_text()),
        }
    };
    if reason.as_ref().is_some_and(|v| v.len() > 1024) {
        return memory_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "reason exceeds 1024 bytes",
        );
    }
    control_query(
        &state,
        ControlRequest::MemoryEpisodeInvalidate { episode_id, reason },
    )
    .await
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemoryEntityPayload {
    pub canonical_name: String,
    pub aliases: Vec<String>,
    pub hard_anchors: BTreeMap<String, String>,
    pub baseline_style: String,
    pub public_profile: String,
    pub scoped_facets: Vec<MemoryEntityFacetInput>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemoryEntityFacetInput {
    pub confidentiality: ConfidentialityScope,
    pub trust: f64,
    pub warmth: f64,
    pub facet_summary: String,
}

async fn memory_entity_upsert(
    State(state): State<Arc<ControlState>>,
    Path(entity_id): Path<String>,
    input: Result<Json<MemoryEntityPayload>, JsonRejection>,
) -> Response {
    let Json(payload) = match input {
        Ok(payload) => payload,
        Err(error)
            if matches!(
                error.status(),
                StatusCode::BAD_REQUEST | StatusCode::UNPROCESSABLE_ENTITY
            ) =>
        {
            return memory_error(StatusCode::UNPROCESSABLE_ENTITY, error.body_text());
        }
        Err(error) => return error.into_response(),
    };
    if entity_id.is_empty()
        || entity_id
            .chars()
            .any(|ch| ch.is_whitespace() || ch.is_control())
    {
        return invalid_entity_id();
    }
    if payload.canonical_name.trim().is_empty() {
        return memory_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "canonical_name must not be blank",
        );
    }
    for facet in &payload.scoped_facets {
        for (field, value) in [("trust", facet.trust), ("warmth", facet.warmth)] {
            if !(-1.0..=1.0).contains(&value) {
                return memory_error(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    format!("scoped_facets.{field} must be a finite number in [-1, 1]"),
                );
            }
        }
    }
    control_query(
        &state,
        ControlRequest::MemoryEntityUpsert { entity_id, payload },
    )
    .await
}

fn check_write(
    state: &ControlState,
    access: &Access,
    requires_principal: bool,
) -> Result<(), StatusCode> {
    if requires_principal && !access.principal {
        return Err(StatusCode::UNAUTHORIZED);
    }
    if state.stop_intake.is_cancelled() {
        return Err(StatusCode::SERVICE_UNAVAILABLE);
    }
    Ok(())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FeedbackRequest {
    id: Uuid,
    task_id: Uuid,
    revision: u64,
    // Require an explicit JSON null for a withdrawal, never a missing field.
    #[serde(deserialize_with = "Deserialize::deserialize")]
    reception: Option<pcs_core::schema::Reception>,
    defer_until: Option<pcs_core::clock::UnixMs>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct GoalRequest {
    id: Uuid,
    goal: Uuid,
    revision: u64,
    task_id: Option<Uuid>,
    result: pcs_core::schema::GoalChange,
}

// The bus acknowledges admission, not the mind writer's decision. Read the
// published revision even if a concurrent update won before we subscribed.
async fn confirmation(
    state: &ControlState,
    id: Uuid,
    expected: u64,
    current: impl Fn(&pcs_core::schema::MindState) -> Option<(u64, Option<Uuid>)>,
) -> Result<Response, StatusCode> {
    let mut changed = state.world.mind.subscribe();
    let check = async {
        loop {
            let (revision, evidence) =
                current(&state.world.mind.load()).ok_or(StatusCode::CONFLICT)?;
            if revision != expected {
                return if evidence == Some(id) && expected.checked_add(1) == Some(revision) {
                    Ok(Json(json!({"id":id,"revision":revision})).into_response())
                } else {
                    Err(StatusCode::CONFLICT)
                };
            }
            changed
                .changed()
                .await
                .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
        }
    };
    tokio::time::timeout(std::time::Duration::from_secs(2), check)
        .await
        .unwrap_or_else(|_| {
            Ok((StatusCode::ACCEPTED, Json(json!({"id":id,"pending":true}))).into_response())
        })
}

async fn feedback(
    State(state): State<Arc<ControlState>>,
    Extension(access): Extension<Access>,
    Json(input): Json<FeedbackRequest>,
) -> Result<Response, StatusCode> {
    use pcs_core::feedback::{Assessment, EvidenceSource, Feedback};
    check_write(&state, &access, true)?;
    if state
        .world
        .config
        .load()
        .persona
        .dynamics_prior
        .motivation
        .is_none()
    {
        return Err(StatusCode::CONFLICT);
    }
    let mind = state.world.mind.load();
    let a = mind
        .interactions
        .get(input.task_id)
        .ok_or(StatusCode::NOT_FOUND)?;
    let cap = state
        .host
        .arena_registrar
        .get_active_cap(&a.arena)
        .ok_or(StatusCode::NOT_FOUND)?;
    let report = Feedback {
        task_id: input.task_id,
        revision: input.revision,
        arena: a.arena.clone(),
        label: a.label.clone(),
        sender: a.sender.clone().ok_or(StatusCode::CONFLICT)?,
        assessment: Assessment {
            id: input.id,
            at: state.clock.unix_now(),
            source: EvidenceSource::Report,
            reception: input.reception,
            defer_until: input.defer_until,
        },
    };
    if !mind.interactions.as_ref().clone().apply(&report) {
        return Err(StatusCode::CONFLICT);
    }
    state
        .host
        .percept_router
        .feedback(&cap, report)
        .map_err(http_error)?;
    confirmation(&state, input.id, input.revision, |s| {
        s.interactions
            .get(input.task_id)
            .map(|a| (a.revision, a.assessment.as_ref().map(|r| r.id)))
    })
    .await
}

async fn goal_evidence(
    State(state): State<Arc<ControlState>>,
    Extension(access): Extension<Access>,
    Json(input): Json<GoalRequest>,
) -> Result<Response, StatusCode> {
    check_write(&state, &access, true)?;
    if state
        .world
        .config
        .load()
        .persona
        .dynamics_prior
        .motivation
        .is_none()
    {
        return Err(StatusCode::CONFLICT);
    }
    let mind = state.world.mind.load();
    let goal = mind
        .temporal_goals
        .iter()
        .find(|g| g.progress.id == input.goal)
        .ok_or(StatusCode::NOT_FOUND)?;
    let arena = goal.progress.arena.clone().ok_or(StatusCode::CONFLICT)?;
    let cap = state
        .host
        .arena_registrar
        .get_active_cap(&arena)
        .ok_or(StatusCode::NOT_FOUND)?;
    let e = pcs_core::schema::GoalEvidence {
        goal: input.goal,
        revision: input.revision,
        id: input.id,
        task_id: input.task_id,
        arena,
        label: goal.origin_label.clone(),
        result: input.result,
        at: state.clock.unix_now(),
    };
    if !goal
        .clone()
        .apply(&e, &mind.interactions, &mut mind.agency.as_ref().clone())
    {
        return Err(StatusCode::CONFLICT);
    }
    state
        .host
        .percept_router
        .confirm_goal(&cap, e)
        .map_err(http_error)?;
    confirmation(&state, input.id, input.revision, |s| {
        s.temporal_goals
            .iter()
            .find(|g| g.progress.id == input.goal)
            .map(|g| (g.progress.revision, g.progress.evidence))
    })
    .await
}

async fn reload(
    State(state): State<Arc<ControlState>>,
    Extension(access): Extension<Access>,
) -> Response {
    if let Err(status) = check_write(&state, &access, false) {
        return status.into_response();
    }
    match (state.hooks.reload)().await {
        Ok(version) => Json(json!({"version":version})).into_response(),
        Err(PcsError::Config(_)) => (
            StatusCode::UNPROCESSABLE_ENTITY,
            Json(json!({"error":"configuration validation failed"})),
        )
            .into_response(),
        Err(error) => http_error(error).into_response(),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PerceptRequest {
    #[serde(default)]
    attachments: Vec<pcs_core::schema::MediaUpload>,
    arena_key: String,
    content: String,
    #[serde(default)]
    sender_anchor: Option<String>,
    #[serde(default)]
    as_integrity: Option<IntegrityLevel>,
}

async fn percept(
    State(state): State<Arc<ControlState>>,
    Extension(access): Extension<Access>,
    Json(input): Json<PerceptRequest>,
) -> Result<impl IntoResponse, StatusCode> {
    check_write(&state, &access, false)?;
    if !access.principal && input.as_integrity == Some(IntegrityLevel::PrincipalVerified) {
        return Err(StatusCode::FORBIDDEN);
    }
    if (input.content.trim().is_empty() && input.attachments.is_empty())
        || input.content.len() > 16_384
    {
        return Err(StatusCode::BAD_REQUEST);
    }
    let sender_anchor = if access.principal {
        match input.sender_anchor {
            Some(anchor) if anchor.chars().count() > 256 => return Err(StatusCode::BAD_REQUEST),
            Some(anchor) if !anchor.trim().is_empty() => Some(anchor),
            _ => Some("control:principal".into()),
        }
    } else {
        None
    };
    let cap = state
        .host
        .arena_registrar
        .get_active_cap(&ArenaKey::from(input.arena_key.as_str()))
        .ok_or(StatusCode::NOT_FOUND)?;
    // Lab writes can only target the public arena and never mint principal input.
    if !access.principal && cap.clearance() != &ConfidentialityScope::Public {
        return Err(StatusCode::FORBIDDEN);
    }
    let label = SecurityLabel {
        confidentiality: cap.clearance().clone(),
        integrity: input.as_integrity.unwrap_or(if access.principal {
            IntegrityLevel::PrincipalVerified
        } else {
            IntegrityLevel::TrustedPeer
        }),
    };
    let media = state.hooks.media.as_deref();
    let attachments = if input.attachments.is_empty() {
        Vec::new()
    } else {
        let store = media.ok_or(StatusCode::SERVICE_UNAVAILABLE)?;
        store
            .save(input.attachments)
            .await
            .map_err(|error| match error {
                PcsError::Config(_) => StatusCode::UNPROCESSABLE_ENTITY,
                _ => StatusCode::INTERNAL_SERVER_ERROR,
            })?
    };
    let stamped = state.host.percept_router.route(
        &cap,
        Percept {
            attachments: attachments.clone(),
            percept_id: Uuid::now_v7(),
            sender_anchor,
            origin_class: PerceptOriginClass::External,
            label,
            content: input.content,
            mono_ts: state.clock.mono_now(),
            unix_ts: state.clock.unix_now(),
        },
    );
    let stamped = match stamped {
        Ok(frame) => frame,
        Err(error) => {
            if let Some(store) = media {
                store.discard(&attachments).await;
            }
            return Err(http_error(error));
        }
    };
    Ok((
        StatusCode::ACCEPTED,
        Json(json!({"arena_seq":stamped.arena_seq})),
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct InterruptRequest {
    arena_key: String,
    track_id: String,
}

async fn interrupt_body(
    State(state): State<Arc<ControlState>>,
    Extension(access): Extension<Access>,
    Json(input): Json<InterruptRequest>,
) -> Result<StatusCode, StatusCode> {
    interrupt(&state, access, &input.arena_key, &input.track_id)
}

async fn interrupt_path(
    State(state): State<Arc<ControlState>>,
    Extension(access): Extension<Access>,
    Path((arena, track)): Path<(String, String)>,
) -> Result<StatusCode, StatusCode> {
    interrupt(&state, access, &arena, &track)
}

fn interrupt(
    state: &ControlState,
    access: Access,
    arena: &str,
    track: &str,
) -> Result<StatusCode, StatusCode> {
    check_write(state, &access, true)?;
    let cap = state
        .host
        .arena_registrar
        .get_active_cap(&ArenaKey::from(arena))
        .ok_or(StatusCode::NOT_FOUND)?;
    state
        .host
        .track_interrupts
        .interrupt(
            &cap,
            &TrackId::from(track),
            IntegrityLevel::PrincipalVerified,
        )
        .map_err(http_error)?;
    Ok(StatusCode::NO_CONTENT)
}

async fn cancel_task(
    State(state): State<Arc<ControlState>>,
    Extension(access): Extension<Access>,
    Path(id): Path<Uuid>,
) -> Result<StatusCode, StatusCode> {
    check_write(&state, &access, true)?;
    if (state.hooks.cancel_task)(id).await.map_err(http_error)? {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(StatusCode::NOT_FOUND)
    }
}

async fn events(
    State(state): State<Arc<ControlState>>,
    Extension(access): Extension<Access>,
) -> Response {
    stream_events(
        state.telemetry.stamped(),
        state.stop_server.clone(),
        access.principal,
        access.session,
    )
}

fn event_json(event: &TelemetryEvent, principal: bool) -> Option<Value> {
    if principal {
        return Some(json!(event));
    }
    match event {
        TelemetryEvent::SubscriberHighWater { .. }
        | TelemetryEvent::SubscriberOverloaded { .. }
        | TelemetryEvent::SystemReloaded { .. } => Some(json!(event)),
        TelemetryEvent::PerceptStamped {
            confidentiality: ConfidentialityScope::Public,
            ..
        }
        | TelemetryEvent::SpeechSegmentDelivered {
            confidentiality: ConfidentialityScope::Public,
            ..
        }
        | TelemetryEvent::AttentionAssessed {
            confidentiality: ConfidentialityScope::Public,
            ..
        }
        | TelemetryEvent::ConsciousWaveBroadcast {
            confidentiality: ConfidentialityScope::Public,
            ..
        }
        | TelemetryEvent::TaskStateChanged {
            confidentiality: ConfidentialityScope::Public,
            ..
        } => Some(json!(event)),
        TelemetryEvent::OutcomeVerified {
            confidentiality: ConfidentialityScope::Public,
            ..
        } => {
            let mut event = json!(event);
            if let Some(fields) = event["OutcomeVerified"].as_object_mut() {
                fields.remove("summary_preview");
            }
            Some(event)
        }
        _ => None,
    }
}

fn stream_events(
    mut receiver: broadcast::Receiver<Arc<pcs_core::bus::StampedTelemetry>>,
    shutdown: CancellationToken,
    principal: bool,
    session: Option<auth::SessionLease>,
) -> Response {
    let (input, mut output) = io::duplex(4096);
    tokio::spawn(async move {
        let session_closed = async {
            if let Some(session) = session {
                session.closed().await;
            } else {
                std::future::pending::<()>().await;
            }
        };
        tokio::pin!(session_closed);
        let mut heartbeat = tokio::time::interval(Duration::from_secs(15));
        heartbeat.tick().await;
        loop {
            let frame = tokio::select! {
                biased;
                () = shutdown.cancelled() => break,
                () = &mut session_closed => break,
                event = receiver.recv() => match event {
                    Ok(event) => match event_json(&event.event, principal) {
                        Some(body) if principal => format!("id: {}\nevent: telemetry\ndata: {body}\n\n",event.event_id),
                        Some(body) => format!("event: telemetry\ndata: {body}\n\n"),
                        None => continue,
                    },
                    Err(broadcast::error::RecvError::Lagged(n)) if principal => format!("event: lagged\ndata: {}\n\n", json!({"skipped":n})),
                    Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(broadcast::error::RecvError::Closed) => break,
                },
                _ = heartbeat.tick() => ": keep-alive\n\n".into(),
            };
            let written = tokio::select! {
                biased;
                () = shutdown.cancelled() => break,
                () = &mut session_closed => break,
                result = output.write_all(frame.as_bytes()) => result,
            };
            if written.is_err() {
                break;
            }
        }
    });
    let mut response = Response::new(Body::from_stream(ReaderStream::new(input)));
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/event-stream"),
    );
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    response
}

fn control_error(error: impl std::fmt::Display) -> PcsError {
    PcsError::Config(format!("control plane: {error}"))
}

fn http_error(error: PcsError) -> StatusCode {
    match error {
        PcsError::Security(_) => StatusCode::FORBIDDEN,
        PcsError::Access(_) => StatusCode::NOT_FOUND,
        PcsError::Cancelled(_) | PcsError::Bus(_) => StatusCode::SERVICE_UNAVAILABLE,
        _ => {
            tracing::warn!(%error, "control request failed");
            StatusCode::INTERNAL_SERVER_ERROR
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pcs_core::{
        bus::{ControlEvent, PerceptRouter, ReliableControlBus, TrackInterruptRegistry},
        clock::{MonoMs, TokioWallClock},
        schema::{ExecutionState, MindState, RuntimeSnapshot, SeedLoreFile},
        security::create_arena_registry,
        state::create_state_slot,
    };
    use std::{
        collections::BTreeMap,
        num::NonZeroUsize,
        sync::{Mutex, PoisonError},
    };
    use tokio::{io::AsyncReadExt, net::TcpStream};

    #[test]
    fn mind_view_shows_recent_outcomes_without_contact_or_method_keys(
    ) -> Result<(), Box<dyn std::error::Error>> {
        use pcs_core::{
            agency::{Deliberation, Encounter, HORIZON_MS},
            clock::UnixMs,
            practice::Trial,
        };
        let mut mind = (*world()?.mind.load()).clone();
        let agency = Arc::make_mut(&mut mind.agency);
        let arena = ArenaKey::from("room");
        let label = SecurityLabel {
            confidentiality: ConfidentialityScope::PrincipalPrivate,
            integrity: IntegrityLevel::PrincipalVerified,
        };
        let observation = Uuid::now_v7();
        assert!(agency.consider(
            Encounter {
                arena: &arena,
                label: &label,
                wave: Uuid::now_v7(),
                now: UnixMs(20),
                may_initiate: false,
                acted: false,
                sender: Some("private-contact-id"),
            },
            &Deliberation {
                reflection: serde_json::from_value(json!({
                    "topic":"voices","note":"note-text","need":"affiliation","lean":"avoid"
                }))?,
                observation: Some(observation)
            },
            &mut Vec::new()
        ));
        for at in 0..20 {
            Arc::make_mut(&mut agency.practice)
                .trials
                .push_back(Arc::new(Trial {
                    task: Uuid::now_v7(),
                    arena: arena.clone(),
                    label: label.clone(),
                    method: "private-fingerprint".into(),
                    at: UnixMs(at),
                    prior: 0.5,
                    returned: at % 2 == 0,
                }));
        }
        let view = mind_view(&mind, UnixMs(20));
        let v = &view["agency"];
        assert_eq!(v["recent_decisions"][0]["note"], v["concerns"][0]["note"]);
        let trace = TelemetryEvent::AgencyDecision(pcs_core::agency::Decision::new(
            &"private".into(),
            2,
            None,
            &[],
        ));
        assert!(event_json(&trace, false).is_none());
        assert!(event_json(&trace, true).is_some());
        assert_eq!(v["concerns"][0]["samples"], 1);
        assert_eq!(v["concerns"][0]["outcomes"], 0);
        assert_eq!(v["concerns"][0]["prospects"], 0.5);
        assert!(v["concerns"][0]["preference"]
            .as_f64()
            .is_some_and(|p| p < 0.));
        assert_eq!(v["practice"]["retained"], 20);
        let recent = v["practice"]["recent"].as_array().ok_or("recent")?;
        assert_eq!(recent.len(), 16);
        assert_eq!(recent[0]["at"], 19);
        assert_eq!(recent[0]["returned"], false);
        assert_eq!(recent[15]["at"], 4);
        let text = view.to_string();
        for key in [
            "private-fingerprint",
            "private-contact-id",
            &observation.to_string(),
        ] {
            assert!(!text.contains(key));
        }
        let expired = mind_view(&mind, UnixMs(20 + HORIZON_MS));
        assert_eq!(expired["agency"]["concerns"], json!([]));
        assert_eq!(expired["agency"]["recent_decisions"], json!([]));
        Ok(())
    }

    #[test]
    fn telemetry_projection_omits_private_and_redacts_public_previews(
    ) -> Result<(), serde_json::Error> {
        let event = |confidentiality| TelemetryEvent::OutcomeVerified {
            wave_id: Uuid::nil(),
            task_id: Uuid::nil(),
            arena_key: "test".into(),
            succeeded: false,
            interrupted: true,
            delivered_chars: 10,
            summary_preview: Some("discard in public".into()),
            confidentiality,
        };
        let public = event(ConfidentialityScope::Public);
        let private = event(ConfidentialityScope::PrincipalPrivate);
        let projection = event_json(&public, false).unwrap_or(Value::Null);
        assert!(projection["OutcomeVerified"]
            .get("summary_preview")
            .is_none());
        assert_eq!(projection["OutcomeVerified"]["delivered_chars"], 10);
        assert!(event_json(&private, false).is_none());
        assert_eq!(
            event_json(&private, true).unwrap_or(Value::Null)["OutcomeVerified"]["summary_preview"],
            "discard in public"
        );
        assert!(event_json(
            &TelemetryEvent::ModelCallTrace {
                attempt_id: Uuid::nil(),
                started_at_ms: 0,
                usage_details: json!({}),
                logical_id: Uuid::nil(),
                arena_key: None,
                trigger_seq: None,
                task_id: None,
                model_kind: None,
                wave_id: None,
                task_role: "speaker".into(),
                provider_id: None,
                model_id: None,
                protocol: pcs_core::schema::ProviderProtocol::Mock,
                qos: pcs_core::schema::QoSClass::Realtime,
                fallback_index: 0,
                latency_ms: 1,
                usage_tokens: None,
                ok: true
            },
            false
        )
        .is_none());
        assert_eq!(
            serde_json::to_value(&TelemetryEvent::SystemReloaded { version: 3 })?,
            event_json(&TelemetryEvent::SystemReloaded { version: 3 }, false)
                .unwrap_or(Value::Null)
        );
        Ok(())
    }

    #[test]
    fn delivered_segment_sse_respects_clearance() {
        for clearance in [
            ConfidentialityScope::Public,
            ConfidentialityScope::ArenaScoped("room".into()),
            ConfidentialityScope::PrincipalPrivate,
        ] {
            let event = TelemetryEvent::SpeechSegmentDelivered {
                arena_key: "room".into(),
                task_id: Uuid::nil(),
                arena_seq: 6,
                segment_index: 2,
                text: "物理交付".into(),
                confidentiality: clearance.clone(),
            };
            let principal = event_json(&event, true);
            assert_eq!(
                event_json(&event, false),
                if clearance == ConfidentialityScope::Public {
                    principal.clone()
                } else {
                    None
                }
            );
            assert_eq!(
                principal.unwrap_or(Value::Null)["SpeechSegmentDelivered"]["text"],
                "物理交付"
            );
        }
    }

    fn world() -> Result<WorldState, serde_json::Error> {
        let tier = json!({"endpoint":"","model":"test","api_key_env":""});
        let drives = json!({"energy":0.5,"certainty":0.5,"competence":0.5,"affiliation":0.5});
        let config = RuntimeSnapshot {
            config: serde_json::from_value(json!({
                "schema_version":"0.4","active_persona":"persona.toml","seed_lore_file":"seeds.toml",
                "sqlite_path":"test.sqlite3","config_debounce_ms":100,
                "control_plane":{"enabled":false,"bind_addr":"127.0.0.1:8787","auth_token_env":"","allow_unauthenticated_local_control":false},
                "qos":{"max_concurrent_requests":1,"realtime_reserved_slots":1,"preempt_wait_ms":80},
                "system_one":{"provider":"mock","endpoint":"","api_key_env":"","model":"test","confidence_low":0.35,"confidence_high":0.8},
                "system_two":{"tiers":{"deliberative":tier,"expressive":tier,"fast_utility":tier}},
                "embedding":{"provider":"mock","endpoint":"","api_key_env":"","model":"test","dimension":2}
            }))?,
            persona: serde_json::from_value(json!({
                "persona_id":"test","display_name":"test","identity_summary":"test","core_values":[],"speaking_style":"direct","dialogue_examples":[],
                "dynamics_prior":{"eps_min":0.02,"eps_max":0.98,"gamma_0":0.35,"alpha_cbf":0.05,"dmn_idle_threshold_ms":180000,
                    "metabolic_token_cost_scale":0.00002,"external_metabolic_cap_per_min":0.08,"external_energy_floor":0.30,
                    "stress_sensitivity":0.40,"setpoints":drives,"recovery_rates":drives}
            }))?,
            seeds: SeedLoreFile::default(),
        };
        let mind = MindState {
            slow_fatigue: 0.0,
            agency: Default::default(),
            interactions: Default::default(),
            root_drives: [0.5; 4].into(),
            modulators: serde_json::from_value(
                json!({"arousal":0.5,"selection_threshold":0.5,"resolution_level":0.5}),
            )?,
            emotion_traces: Arc::from([]),
            temporal_goals: Arc::from([]),
            updated_mono_ms: MonoMs(0),
        };
        Ok(WorldState {
            config: create_state_slot(config).0,
            mind: create_state_slot(mind).0,
            contexts: create_state_slot(BTreeMap::new()).0,
            execution: create_state_slot(ExecutionState::default()).0,
        })
    }

    async fn request(
        address: SocketAddr,
        method: &str,
        path: &str,
        headers: &str,
        body: &str,
    ) -> Result<String, Box<dyn std::error::Error>> {
        let mut client = TcpStream::connect(address).await?;
        client.write_all(format!("{method} {path} HTTP/1.1\r\n{headers}Content-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).as_bytes()).await?;
        let mut response = String::new();
        tokio::time::timeout(Duration::from_secs(3), client.read_to_string(&mut response))
            .await??;
        Ok(response)
    }

    const ANON_JSON: &str = "Host: localhost\r\nContent-Type: application/json\r\n";
    const AUTH_JSON: &str =
        "Host: localhost\r\nAuthorization: Bearer local-test-key\r\nContent-Type: application/json\r\n";

    #[tokio::test]
    async fn extension_routes_are_closed_to_public_even_when_public_input_is_enabled(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (address, _, _stop) = wave2_server(Arc::new(|q| {
            Box::pin(async move {
                let ControlRequest::Extended {
                    operation,
                    id,
                    body,
                } = q
                else {
                    return Err(ControlFailure::Conflict);
                };
                Ok(json!({"method":format!("{operation:?}"),"id":id,"session":body.get("session")}))
            })
        }))
        .await?;
        for (method, path, operation) in [
            ("GET", "plugins/instances", "Instances"),
            ("GET", "plugins/instances/scope/status", "PortStatus"),
            ("PUT", "plugins/instances/scope/access", "PortAccess"),
            ("POST", "plugins/instances/scope/interactions", "PortLogin"),
            (
                "GET",
                "plugins/instances/scope/interactions/00000000-0000-4000-8000-000000000abc",
                "PortPoll",
            ),
            (
                "POST",
                "plugins/instances/scope/interactions/00000000-0000-4000-8000-000000000abc/respond",
                "PortRespond",
            ),
            (
                "DELETE",
                "plugins/instances/scope/interactions/00000000-0000-4000-8000-000000000abc",
                "PortEnd",
            ),
            ("GET", "plugins/instances/scope/settings", "Settings"),
            ("PUT", "plugins/instances/scope/settings", "Save"),
            (
                "POST",
                "plugins/instances/scope/settings/validate",
                "Validate",
            ),
            ("POST", "plugins/instances/scope/credentials", "Credential"),
            ("POST", "plugins/instances/scope/resources", "Resource"),
            ("POST", "telemetry/query", "History"),
            ("GET", "telemetry/settings", "Retention"),
            ("PUT", "telemetry/settings", "SetRetention"),
            ("GET", "billing/rates", "Rates"),
            ("PUT", "billing/rates", "SetRates"),
            ("POST", "billing/query", "Billing"),
            ("POST", "memory/graph", "Graph"),
            ("POST", "memory/episodes", "Create"),
            (
                "POST",
                "memory/episodes/00000000-0000-4000-8000-000000000000/revisions",
                "Revise",
            ),
        ] {
            let url = format!("/api/v1/{path}");
            let body = match (method, operation) {
                ("GET", _) => "",
                (_, "PortRespond" | "PortEnd") => {
                    r#"{"session":"00000000-0000-4000-8000-000000000def"}"#
                }
                _ => "{}",
            };
            let denied = request(address, method, &url, ANON_JSON, body).await?;
            assert!(denied.starts_with("HTTP/1.1 401"), "{path} {denied}");
            let ok = request(address, method, &url, AUTH_JSON, body).await?;
            assert!(
                ok.starts_with("HTTP/1.1 200") && ok.contains(operation) && ok.contains("no-store"),
                "{path} {ok}"
            );
            if matches!(operation, "PortPoll" | "PortRespond" | "PortEnd") {
                let (_, payload) = ok.split_once("\r\n\r\n").ok_or("missing body")?;
                let dispatch: Value = serde_json::from_str(payload)?;
                assert_eq!(dispatch["id"], "scope");
                assert_eq!(dispatch["session"], "00000000-0000-4000-8000-000000000abc");
            }
        }
        let interaction = "/api/v1/plugins/instances/scope/interactions";
        for id in ["invalid", "00000000-0000-4000-8000-000000000ABC"] {
            let path = format!("{interaction}/{id}");
            let response = request(address, "DELETE", &path, AUTH_JSON, "{}").await?;
            assert!(response.starts_with("HTTP/1.1 400"), "{response}");
        }
        let path = format!("{interaction}/00000000-0000-4000-8000-000000000abc");
        let missing_json = request(
            address,
            "DELETE",
            &path,
            "Host: localhost\r\nAuthorization: Bearer local-test-key\r\n",
            "",
        )
        .await?;
        assert!(missing_json.starts_with("HTTP/1.1 415"), "{missing_json}");
        let empty = request(address, "DELETE", &path, AUTH_JSON, "").await?;
        assert!(empty.starts_with("HTTP/1.1 200") && empty.contains("PortEnd"));
        let malformed = request(
            address,
            "POST",
            "/api/v1/plugins/instances/scope/credentials",
            AUTH_JSON,
            "{PRIVATE_KEY}",
        )
        .await?;
        assert!(malformed.starts_with("HTTP/1.1 422") && !malformed.contains("PRIVATE_KEY"));
        Ok(())
    }

    async fn wave2_server(
        query: Arc<QueryControl>,
    ) -> Result<(SocketAddr, PerceptRouter, tokio_util::sync::DropGuard), Box<dyn std::error::Error>>
    {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let (registrar, verifier) = create_arena_registry();
        registrar.mint_or_rotate("lobby".into(), ConfidentialityScope::Public)?;
        registrar.mint_or_rotate("private".into(), ConfidentialityScope::PrincipalPrivate)?;
        let percept_router = PerceptRouter::new(verifier.clone(), NonZeroUsize::MIN, |_| {});
        let host = AdapterHostContext {
            arena_registrar: registrar,
            percept_router: percept_router.clone(),
            track_interrupts: TrackInterruptRegistry::new(verifier),
        };
        let server = ControlPlaneServer::new(
            world()?,
            host,
            Arc::new(TokioWallClock::new()),
            TelemetryBroadcast::new(),
            ControlSettings::new(address, Some("local-test-key".into()), true)?,
            ControlHooks {
                media: None,
                query,
                model_routing: Arc::new(|| json!({})),
                usage_summary: Arc::new(|| json!({})),
                reload: Arc::new(|| Box::pin(async { Ok(0) })),
                cancel_task: Arc::new(|_| Box::pin(async { Ok(false) })),
            },
            CancellationToken::new(),
        );
        let shutdown = CancellationToken::new();
        tokio::spawn(server.serve(listener, shutdown.clone()));
        Ok((address, percept_router, shutdown.drop_guard()))
    }

    fn unexpected_query(_: ControlRequest) -> BoxFuture<'static, Result<Value, ControlFailure>> {
        Box::pin(async {
            Err(ControlFailure::Backend(PcsError::Cancelled(
                "unexpected hook dispatch".into(),
            )))
        })
    }

    #[tokio::test]
    async fn provider_test_requires_bearer_and_json_and_maps_invalid_draft(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (address, _, _shutdown) = wave2_server(Arc::new(|query| {
            Box::pin(async move {
                let ControlRequest::ConfigProviderTest {
                    provider_id,
                    structured,
                    model_hint,
                } = query
                else {
                    return unexpected_query(query).await;
                };
                assert_eq!(provider_id, "demo");
                match structured {
                    Some(draft) if draft.is_object() => {
                        assert_eq!(draft, json!({"id":"demo","api_key":"[redacted]"}));
                        assert_eq!(model_hint.as_deref(), Some("demo-model"));
                        Ok(json!({"ok":true,"mode":"mock","latency_ms":0,"message":"ready"}))
                    }
                    None => {
                        assert!(model_hint.is_none());
                        Ok(json!({"ok":true,"mode":"offline","latency_ms":0,"message":"ready"}))
                    }
                    Some(_) => Err(ControlFailure::Invalid(vec![
                        "invalid provider draft".into()
                    ])),
                }
            })
        }))
        .await?;
        let path = "/api/v1/config/providers/test";
        let cases = [
            (ANON_JSON, r#"{"provider_id":"demo"}"#, 401),
            ("Host: localhost\r\nAuthorization: Bearer local-test-key\r\nContent-Type: text/plain\r\n", r#"{"provider_id":"demo"}"#, 415),
            (AUTH_JSON, r#"{"provider_id":"demo","unknown":true}"#, 422),
            (AUTH_JSON, r#"{"provider_id":"demo","structured":[]}"#, 422),
        ];
        for (headers, body, status) in cases {
            let response = request(address, "POST", path, headers, body).await?;
            assert!(
                response.starts_with(&format!("HTTP/1.1 {status}")),
                "{response}"
            );
            if body.contains("structured") {
                assert!(response.contains("invalid provider draft"), "{response}");
            }
        }
        let response = request(address, "POST", path, AUTH_JSON,
            r#"{"provider_id":"demo","structured":{"id":"demo","api_key":"[redacted]"},"model_hint":"demo-model"}"#).await?;
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        assert!(response.contains(r#""mode":"mock""#) && response.contains(r#""latency_ms":0"#));
        let response = request(
            address,
            "POST",
            path,
            AUTH_JSON,
            r#"{"provider_id":"demo"}"#,
        )
        .await?;
        assert!(response.starts_with("HTTP/1.1 200") && response.contains(r#""mode":"offline""#));
        Ok(())
    }

    #[tokio::test]
    async fn provider_models_requires_bearer_and_json_and_rejects_unknown_fields(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (address, _, _shutdown) = wave2_server(Arc::new(|query| {
            Box::pin(async move {
                let ControlRequest::ConfigProviderModels {
                    provider_id,
                    structured,
                } = query
                else {
                    return unexpected_query(query).await;
                };
                assert_eq!(provider_id, "demo");
                match structured {
                    Some(draft) if draft.is_object() => {
                        assert_eq!(draft, json!({"id":"demo","preset":"mock"}));
                        Ok(json!({"ok":true,"mode":"mock","models":[]}))
                    }
                    None => Ok(json!({"ok":true,"mode":"offline","models":[]})),
                    Some(_) => Err(ControlFailure::Invalid(vec![
                        "invalid provider draft".into()
                    ])),
                }
            })
        }))
        .await?;
        let path = "/api/v1/config/providers/models";
        let cases = [
            (ANON_JSON, r#"{"provider_id":"demo"}"#, 401),
            ("Host: localhost\r\nAuthorization: Bearer local-test-key\r\nContent-Type: text/plain\r\n", r#"{"provider_id":"demo"}"#, 415),
            (AUTH_JSON, r#"{"provider_id":"demo","unknown":true}"#, 422),
            (AUTH_JSON, r#"{"provider_id":"demo","model_hint":"x"}"#, 422),
            (AUTH_JSON, r#"{"provider_id":"demo","structured":[]}"#, 422),
        ];
        for (headers, body, status) in cases {
            let response = request(address, "POST", path, headers, body).await?;
            assert!(
                response.starts_with(&format!("HTTP/1.1 {status}")),
                "{response}"
            );
        }
        let response = request(
            address,
            "POST",
            path,
            AUTH_JSON,
            r#"{"provider_id":"demo","structured":{"id":"demo","preset":"mock"}}"#,
        )
        .await?;
        assert!(response.starts_with("HTTP/1.1 200") && response.contains(r#""mode":"mock""#));
        let response = request(
            address,
            "POST",
            path,
            AUTH_JSON,
            r#"{"provider_id":"demo"}"#,
        )
        .await?;
        assert!(response.starts_with("HTTP/1.1 200") && response.contains(r#""mode":"offline""#));
        Ok(())
    }

    #[tokio::test]
    async fn memory_episode_invalidate_returns_404_or_200_and_accepts_optional_reason(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let found = Uuid::new_v4();
        let (address, _, _shutdown) = wave2_server(Arc::new(move |query| {
            Box::pin(async move {
                let ControlRequest::MemoryEpisodeInvalidate { episode_id, reason } = query else {
                    return unexpected_query(query).await;
                };
                if episode_id != found {
                    return Err(ControlFailure::NotFound("episode not found".into()));
                }
                let valid_until = match reason.as_deref() {
                    None => 100,
                    Some("corrected") => 101,
                    Some(_) => return Err(ControlFailure::Invalid(vec!["unexpected reason".into()])),
                };
                Ok(json!({"episode_id":episode_id,"invalidated":true,"valid_until_unix_ms":valid_until}))
            })
        }))
        .await?;
        let unknown_arena = request(
            address,
            "POST",
            "/api/v1/memory/recall",
            AUTH_JSON,
            r#"{"arena_key":"missing","query":"example"}"#,
        )
        .await?;
        assert!(
            unknown_arena.starts_with("HTTP/1.1 404")
                && unknown_arena.contains(r#"{"errors":["unknown arena"]}"#)
        );
        let path = |id| format!("/api/v1/memory/episodes/{id}/invalidate");
        let missing = request(address, "POST", &path(Uuid::nil()), AUTH_JSON, "{}").await?;
        assert!(missing.starts_with("HTTP/1.1 404") && missing.contains("episode not found"));
        let anonymous = request(address, "POST", &path(found), ANON_JSON, "{}").await?;
        assert!(anonymous.starts_with("HTTP/1.1 401"));
        for (body, valid_until) in [("", 100), ("{}", 100), (r#"{"reason":"corrected"}"#, 101)] {
            let response = request(address, "POST", &path(found), AUTH_JSON, body).await?;
            assert!(response.starts_with("HTTP/1.1 200"), "{response}");
            assert!(
                response.contains(&found.to_string()) && response.contains(r#""invalidated":true"#)
            );
            assert!(response.contains(&format!(r#""valid_until_unix_ms":{valid_until}"#)));
        }
        Ok(())
    }

    #[tokio::test]
    async fn memory_disclosure_put_maps_success_missing_invalid_and_anonymous(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let found = Uuid::new_v4();
        let (address, _, _shutdown) = wave2_server(Arc::new(move |query| {
            Box::pin(async move {
                let ControlRequest::MemoryEpisodeDisclosure { episode_id, tier } = query else {
                    return unexpected_query(query).await;
                };
                if episode_id != found {
                    return Err(ControlFailure::NotFound("episode not found".into()));
                }
                Ok(json!({"episode_id":episode_id,"tier":tier.as_str(),"decided_by":"principal","updated_unix_ms":7}))
            })
        }))
        .await?;
        let path = |id| format!("/api/v1/memory/episodes/{id}/disclosure");
        for tier in ["shareable", "discretionary", "sealed"] {
            let body = format!(r#"{{"tier":"{tier}"}}"#);
            let response = request(address, "PUT", &path(found), AUTH_JSON, &body).await?;
            assert!(response.starts_with("HTTP/1.1 200"), "{response}");
            let (_, payload) = response.split_once("\r\n\r\n").ok_or("missing body")?;
            assert_eq!(
                serde_json::from_str::<Value>(payload)?,
                json!({"episode_id":found,"tier":tier,"decided_by":"principal","updated_unix_ms":7})
            );
        }
        let missing = request(
            address,
            "PUT",
            &path(Uuid::nil()),
            AUTH_JSON,
            r#"{"tier":"sealed"}"#,
        )
        .await?;
        assert!(missing.starts_with("HTTP/1.1 404"), "{missing}");
        assert!(missing.contains(r#"{"errors":["episode not found"]}"#));
        for body in [
            r#"{"tier":"secret"}"#,
            r#"{"tier":"sealed","decided_by":"judge"}"#,
            "{}",
            "not json",
        ] {
            let response = request(address, "PUT", &path(found), AUTH_JSON, body).await?;
            assert!(response.starts_with("HTTP/1.1 422"), "{body}: {response}");
            assert!(response.contains(r#"{"errors":["#), "{response}");
        }
        let anonymous = request(
            address,
            "PUT",
            &path(found),
            ANON_JSON,
            r#"{"tier":"sealed"}"#,
        )
        .await?;
        assert!(anonymous.starts_with("HTTP/1.1 401"), "{anonymous}");
        Ok(())
    }

    #[tokio::test]
    async fn memory_releases_are_principal_only_with_bounded_limit(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (address, _, _shutdown) = wave2_server(Arc::new(|query| {
            Box::pin(async move {
                let ControlRequest::MemoryReleases { limit } = query else {
                    return unexpected_query(query).await;
                };
                Ok(json!({"releases":[],"limit":limit}))
            })
        }))
        .await?;
        const AUTH_GET: &str = "Host: localhost\r\nAuthorization: Bearer local-test-key\r\n";
        for (query, limit) in [
            ("", 50),
            ("?limit=7", 7),
            ("?limit=9999", 500),
            ("?other=1&limit=0", 0),
        ] {
            let response = request(
                address,
                "GET",
                &format!("/api/v1/memory/releases{query}"),
                AUTH_GET,
                "",
            )
            .await?;
            assert!(response.starts_with("HTTP/1.1 200"), "{response}");
            assert!(
                response.contains(&format!(r#""limit":{limit}"#)),
                "{response}"
            );
        }
        let invalid = request(
            address,
            "GET",
            "/api/v1/memory/releases?limit=-1",
            AUTH_GET,
            "",
        )
        .await?;
        assert!(invalid.starts_with("HTTP/1.1 422"), "{invalid}");
        let anonymous = request(
            address,
            "GET",
            "/api/v1/memory/releases",
            "Host: localhost\r\n",
            "",
        )
        .await?;
        assert!(anonymous.starts_with("HTTP/1.1 401"), "{anonymous}");
        Ok(())
    }

    #[tokio::test]
    async fn memory_recall_forwards_agent_view_and_viewer_integrity(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (address, _, _shutdown) = wave2_server(Arc::new(|query| {
            Box::pin(async move {
                let ControlRequest::MemoryRecall {
                    as_agent,
                    viewer_integrity,
                    clearance,
                    ..
                } = query
                else {
                    return unexpected_query(query).await;
                };
                Ok(json!({"as_agent":as_agent,"viewer_integrity":viewer_integrity,"clearance":clearance}))
            })
        }))
        .await?;
        let path = "/api/v1/memory/recall";
        for (body, expected) in [
            (
                r#"{"arena_key":"lobby","query":"x"}"#,
                json!({"as_agent":false,"viewer_integrity":"TrustedPeer","clearance":"Public"}),
            ),
            (
                r#"{"arena_key":"private","query":"x","as_agent":true,"viewer_integrity":"UntrustedExternal"}"#,
                json!({"as_agent":true,"viewer_integrity":"UntrustedExternal","clearance":"PrincipalPrivate"}),
            ),
        ] {
            let response = request(address, "POST", path, AUTH_JSON, body).await?;
            assert!(response.starts_with("HTTP/1.1 200"), "{response}");
            let (_, payload) = response.split_once("\r\n\r\n").ok_or("missing body")?;
            assert_eq!(serde_json::from_str::<Value>(payload)?, expected);
        }
        let invalid = request(
            address,
            "POST",
            path,
            AUTH_JSON,
            r#"{"arena_key":"lobby","query":"x","as_agent":true,"viewer_integrity":"Root"}"#,
        )
        .await?;
        assert!(invalid.starts_with("HTTP/1.1 422"), "{invalid}");
        Ok(())
    }

    const ENTITY_JSON: &str = r#"{"canonical_name":"Demo","aliases":["D"],"hard_anchors":{"cli":"cli:demo"},"baseline_style":"direct","public_profile":"example","scoped_facets":[{"confidentiality":"Public","trust":-1.0,"warmth":1.0,"facet_summary":"public"}]}"#;

    #[tokio::test]
    async fn memory_entity_upsert_rejects_invalid_identity_and_trust_warmth(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (address, _, _shutdown) = wave2_server(Arc::new(unexpected_query)).await?;
        let path = "/api/v1/memory/entities/demo";
        let anonymous = request(address, "PUT", path, ANON_JSON, ENTITY_JSON).await?;
        assert!(anonymous.starts_with("HTTP/1.1 401"));
        let error_message = |response: &str| -> Result<String, Box<dyn std::error::Error>> {
            assert!(response.starts_with("HTTP/1.1 422"), "{response}");
            let (_, body) = response.split_once("\r\n\r\n").ok_or("missing body")?;
            let body: Value = serde_json::from_str(body)?;
            Ok(body["errors"][0]
                .as_str()
                .filter(|message| !message.is_empty())
                .ok_or("missing error explanation")?
                .to_owned())
        };
        for (field, value) in [
            (r#""trust":-1.0"#, r#""trust":-1.01"#),
            (r#""warmth":1.0"#, r#""warmth":1.01"#),
            (r#""warmth":1.0"#, r#""warmth":1e999"#),
            (r#""canonical_name":"Demo""#, r#""canonical_name":" ""#),
            (
                r#""facet_summary":"public""#,
                r#""facet_summary":"public","typo":true"#,
            ),
        ] {
            let body = ENTITY_JSON.replace(field, value);
            let response = request(address, "PUT", path, AUTH_JSON, &body).await?;
            let message = error_message(&response)?;
            if value.contains("1.01") || value.contains("canonical_name") {
                assert!(message.contains(field.split('"').nth(1).ok_or("missing field name")?));
            }
        }
        for entity_id in ["", "dem%20o", "demo%0A"] {
            let response = request(
                address,
                "PUT",
                &format!("/api/v1/memory/entities/{entity_id}"),
                AUTH_JSON,
                ENTITY_JSON,
            )
            .await?;
            assert!(error_message(&response)?.contains("entity_id"));
        }
        Ok(())
    }

    #[tokio::test]
    async fn memory_entity_upsert_delegates_typed_payload_and_maps_anchor_conflict(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (address, _, _shutdown) = wave2_server(Arc::new(|query| {
            Box::pin(async move {
                let ControlRequest::MemoryEntityUpsert { entity_id, payload } = query else {
                    return unexpected_query(query).await;
                };
                assert_eq!(payload.canonical_name, "Demo");
                assert_eq!(payload.aliases, ["D"]);
                assert_eq!(payload.hard_anchors["cli"], "cli:demo");
                assert!(matches!(payload.scoped_facets.as_slice(), [facet] if
                    facet.confidentiality == ConfidentialityScope::Public
                    && facet.trust == -1.0 && facet.warmth == 1.0));
                if entity_id == "conflict" {
                    Err(ControlFailure::Conflict)
                } else {
                    Ok(json!({"entity_id":entity_id,"canonical_name":payload.canonical_name}))
                }
            })
        }))
        .await?;
        for (id, status) in [("demo", 200), ("conflict", 409)] {
            let response = request(
                address,
                "PUT",
                &format!("/api/v1/memory/entities/{id}"),
                AUTH_JSON,
                ENTITY_JSON,
            )
            .await?;
            assert!(
                response.starts_with(&format!("HTTP/1.1 {status}")),
                "{response}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn percept_refuses_anonymous_principal_impersonation_and_non_public_arena(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (address, router, _shutdown) = wave2_server(Arc::new(unexpected_query)).await?;
        let path = "/api/v1/control/percept";
        for body in [
            r#"{"arena_key":"unknown","content":"","as_integrity":"PrincipalVerified"}"#,
            r#"{"arena_key":"private","content":"test"}"#,
        ] {
            let response = request(address, "POST", path, ANON_JSON, body).await?;
            assert!(response.starts_with("HTTP/1.1 403"), "{response}");
        }
        assert!(router.arena_keys().is_empty());

        for (body, integrity) in [
            (
                r#"{"arena_key":"lobby","content":"default"}"#,
                IntegrityLevel::TrustedPeer,
            ),
            (
                r#"{"arena_key":"lobby","content":"simulated","as_integrity":"UntrustedExternal","sender_anchor":"cli:unverified"}"#,
                IntegrityLevel::UntrustedExternal,
            ),
        ] {
            let response = request(address, "POST", path, ANON_JSON, body).await?;
            assert!(response.starts_with("HTTP/1.1 202"), "{response}");
            let frames = router.drain_attention(&"lobby".into());
            assert!(
                matches!(frames.as_slice(), [frame] if frame.latest.label.integrity == integrity
                && frame.latest.label.confidentiality == ConfidentialityScope::Public
                && frame.latest.sender_anchor.is_none())
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn percept_bearer_can_simulate_untrusted_external_with_sender_anchor(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (address, router, _shutdown) = wave2_server(Arc::new(unexpected_query)).await?;
        let path = "/api/v1/control/percept";
        let body = r#"{"arena_key":"private","content":"hello","as_integrity":"UntrustedExternal","sender_anchor":"cli:visitor"}"#;
        let response = request(address, "POST", path, AUTH_JSON, body).await?;
        assert!(response.starts_with("HTTP/1.1 202"), "{response}");
        let frames = router.drain_attention(&"private".into());
        assert!(matches!(frames.as_slice(), [frame]
            if frame.latest.sender_anchor.as_deref() == Some("cli:visitor")
                && frame.latest.origin_class == PerceptOriginClass::External
                && frame.latest.label.integrity == IntegrityLevel::UntrustedExternal
                && frame.latest.label.confidentiality == ConfidentialityScope::PrincipalPrivate));

        let oversized =
            json!({"arena_key":"lobby","content":"hello","sender_anchor":"字".repeat(257)});
        let response = request(address, "POST", path, AUTH_JSON, &oversized.to_string()).await?;
        assert!(response.starts_with("HTTP/1.1 400"), "{response}");
        assert!(router.drain_attention(&"lobby".into()).is_empty());

        let body = r#"{"arena_key":"lobby","content":"hello","sender_anchor":" "}"#;
        let response = request(address, "POST", path, AUTH_JSON, body).await?;
        assert!(response.starts_with("HTTP/1.1 202"), "{response}");
        let frames = router.drain_attention(&"lobby".into());
        assert!(matches!(frames.as_slice(), [frame]
            if frame.latest.sender_anchor.as_deref() == Some("control:principal")
                && frame.latest.label.integrity == IntegrityLevel::PrincipalVerified));
        Ok(())
    }

    #[tokio::test]
    async fn test_control_plane_axum08_routing_host_auth_and_sse_lag_isolation(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (registrar, verifier) = create_arena_registry();
        let cap = registrar.mint_or_rotate("lobby".into(), ConfidentialityScope::Public)?;
        let tracks = TrackInterruptRegistry::new(verifier.clone());
        let active = CancellationToken::new();
        let _track = tracks.register(
            &cap,
            "speech".into(),
            IntegrityLevel::PrincipalVerified,
            active.clone(),
        )?;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let telemetry = TelemetryBroadcast::new();
        let cancels = Arc::new(Mutex::new(Vec::new()));
        let hooks = ControlHooks {
            media: None,
            query: Arc::new(|_| Box::pin(async { Ok(json!({})) })),
            model_routing: Arc::new(|| json!({})),
            usage_summary: Arc::new(|| json!({})),
            reload: Arc::new(|| Box::pin(async { Ok(17) })),
            cancel_task: {
                let cancels = cancels.clone();
                Arc::new(move |id| {
                    cancels
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .push(id);
                    Box::pin(async { Ok(true) })
                })
            },
        };
        let host = AdapterHostContext {
            arena_registrar: registrar,
            percept_router: PerceptRouter::new(verifier, NonZeroUsize::MIN, |_| {}),
            track_interrupts: tracks,
        };
        let stop = CancellationToken::new();
        let intake = CancellationToken::new();
        let server = ControlPlaneServer::new(
            world()?,
            host,
            Arc::new(TokioWallClock::new()),
            telemetry.clone(),
            ControlSettings::new(address, Some("local-test-key".into()), false)?,
            hooks,
            intake.clone(),
        );
        let server_task = tokio::spawn(server.serve(listener, stop.clone()));
        let endpoint = "/api/v1/control/interrupt/lobby/speech";
        let auth = "Host: localhost:1234\r\nAuthorization: Bearer local-test-key\r\nContent-Type: application/json\r\n";
        let cases = [
            ("Host: rebinding.example\r\nAuthorization: Bearer local-test-key\r\nContent-Type: application/json\r\n", 403),
            ("Host: localhost:abc\r\nAuthorization: Bearer local-test-key\r\nContent-Type: application/json\r\n", 403),
            ("Host: localhost\r\nOrigin: http://other.example\r\nAuthorization: Bearer local-test-key\r\nContent-Type: application/json\r\n", 403),
            ("Host: 127.0.0.1\r\nContent-Type: application/json\r\n", 401),
            ("Host: [::1]:8787\r\nAuthorization: Bearer wrong\r\nContent-Type: application/json\r\n", 401),
            ("Host: localhost\r\nAuthorization: Bearer local-test-key\r\nContent-Type: text/plain\r\n", 415),
        ];
        for (headers, status) in cases {
            let response = request(address, "POST", endpoint, headers, "{}").await?;
            assert!(
                response.starts_with(&format!("HTTP/1.1 {status}")),
                "{response}"
            );
            assert!(!active.is_cancelled());
        }
        let response = request(address, "POST", endpoint, auth, "{}").await?;
        assert!(response.starts_with("HTTP/1.1 204"));
        assert!(active.is_cancelled());
        let task = Uuid::now_v7();
        let response = request(
            address,
            "POST",
            &format!("/api/v1/control/tasks/{task}/cancel"),
            auth,
            "{}",
        )
        .await?;
        assert!(response.starts_with("HTTP/1.1 204"));
        assert_eq!(
            *cancels.lock().unwrap_or_else(PoisonError::into_inner),
            [task]
        );
        let redacted = request(address, "GET", "/api/v1/state", "Host: localhost\r\n", "").await?;
        assert!(redacted.contains("public_turns") && !redacted.contains("running_tasks"));
        intake.cancel();
        let response = request(address, "POST", "/api/v1/control/reload", auth, "{}").await?;
        assert!(response.starts_with("HTTP/1.1 503"));

        let slow = telemetry.stamped();
        let mut fast = telemetry.subscribe();
        let control = ReliableControlBus::new(telemetry.clone());
        let mailbox = control.subscribe("fast-control")?;
        for version in 1..=556 {
            telemetry.publish(TelemetryEvent::SubscriberHighWater {
                subscriber: "test",
                queued: version,
            });
            assert!(
                matches!(fast.try_recv()?.as_ref(), TelemetryEvent::SubscriberHighWater { queued, .. } if *queued == version)
            );
        }
        control.publish(ControlEvent::SystemReloaded { version: 556 })?;
        assert!(matches!(
            mailbox.try_recv().as_deref(),
            Some(ControlEvent::SystemReloaded { version: 556 })
        ));
        let lagged = stream_events(slow, CancellationToken::new(), true, None);
        assert_eq!(lagged.headers()[header::CONTENT_TYPE], "text/event-stream");
        drop(control);
        stop.cancel();
        server_task.await??;
        drop(telemetry);
        let frames = tokio::time::timeout(
            Duration::from_secs(3),
            axum::body::to_bytes(lagged.into_body(), 128 * 1024),
        )
        .await??;
        let frames = std::str::from_utf8(&frames)?;
        assert!(frames.starts_with("event: lagged\ndata: {\"skipped\":45}\n\n"));
        assert_eq!(frames.matches("event: lagged").count(), 1);
        assert_eq!(frames.matches("event: telemetry").count(), 512);
        Ok(())
    }
}

//! Shared HTTP transport, authentication, SSE lease and sentence framing.

pub mod anthropic;
pub(crate) mod dashscope;
pub mod discovery;
pub mod gemini;
pub mod jev;
pub mod openai;

use std::{
    future::{poll_fn, Future},
    pin::Pin,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    task::{Context, Poll},
    time::Duration,
};

use eventsource_stream::{Event, EventStreamError, Eventsource};
use futures_core::Stream;
use pcs_core::{
    bus::{ControlEvent, MetabolicUsage, ReliableControlBus},
    error::PcsError,
    future::BoxFuture,
    ports::{GenerationOutput, GeneratorInput, SegmentSource, SegmentStream},
    schema::{
        AuthScheme, ModelSpec, OpenAiApiMode, PerformativeSegment, ProviderProtocol, QoSClass,
        TaskRouteSpec,
    },
    security::IntegrityLevel,
};
use reqwest::{Client, Method, RequestBuilder, StatusCode, Url};
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::{
    presets::{ResolvedProvider, DEFAULT_ANTHROPIC_VERSION},
    qos_limiter::{QoSPermitGuard, TieredQoSLimiter},
};

#[derive(Deserialize)]
enum WireTurnRole {
    User,
    Assistant,
    Tool,
    #[serde(alias = "SystemSummary")]
    Summary,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ParsedWireTurn {
    role: WireTurnRole,
    sender: Option<String>,
    trust: Option<String>,
    #[serde(default)]
    interrupted: bool,
    content: String,
}

impl ParsedWireTurn {
    fn into_message(self, assistant_role: &'static str) -> (&'static str, String) {
        let Self {
            role,
            sender,
            trust,
            interrupted,
            content,
        } = self;
        let prefix = match (sender.filter(|_| matches!(role, WireTurnRole::User)), trust) {
            (Some(sender), Some(level)) => format!("[{sender}|{level}] "),
            (Some(sender), None) => format!("[{sender}] "),
            (None, Some(level)) => format!("[{level}] "),
            (None, None) => String::new(),
        };
        let content = if prefix.is_empty() {
            content
        } else {
            prefix + &content
        };
        match role {
            WireTurnRole::User => ("user", content),
            WireTurnRole::Tool => ("user", format!("[工具观测] {content}")),
            WireTurnRole::Summary => ("user", format!("[前情摘要] {content}")),
            WireTurnRole::Assistant if interrupted => {
                (assistant_role, format!("{content} [话语中断]"))
            }
            WireTurnRole::Assistant => (assistant_role, content),
        }
    }
}

pub(super) fn parse_wire_turns(frozen_turns: &str) -> Option<Vec<ParsedWireTurn>> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Line {
        Object(ParsedWireTurn),
        Legacy(WireTurnRole, String),
    }

    frozen_turns
        .lines()
        .map(|line| match serde_json::from_str(line).ok()? {
            Line::Object(turn) => Some(turn),
            Line::Legacy(role, content) => Some(ParsedWireTurn {
                role,
                sender: None,
                trust: None,
                interrupted: false,
                content,
            }),
        })
        .collect()
}

fn push_turn_block<T>(messages: &mut Vec<(&'static str, Vec<T>)>, role: &'static str, block: T) {
    match messages.last_mut() {
        Some((previous, blocks)) if *previous == role => blocks.push(block),
        _ => messages.push((role, vec![block])),
    }
}

const HISTORY_PREAMBLE: &str = "以下是此前对话。";

pub(crate) fn inference(message: impl Into<String>, retriable: bool) -> PcsError {
    PcsError::Inference {
        message: message.into(),
        retriable,
    }
}

pub(crate) fn http_error(error: reqwest::Error) -> PcsError {
    let retriable = error.status().map_or_else(
        || error.is_connect() || error.is_timeout() || error.is_body() || error.is_request(),
        |status| status.is_server_error() || matches!(status.as_u16(), 408 | 429),
    );
    inference(error.without_url().to_string(), retriable)
}

#[derive(Clone)]
pub struct UsageReporter {
    meter: Option<crate::billing::Meter>,
    physical_only: bool,
    bus: ReliableControlBus,
    integrity: IntegrityLevel,
    observed: Option<std::sync::Arc<std::sync::Mutex<Option<u64>>>>,
}

impl UsageReporter {
    pub fn new(bus: ReliableControlBus) -> Self {
        Self::with_origin(bus, IntegrityLevel::UntrustedExternal)
    }

    pub fn with_origin(bus: ReliableControlBus, integrity: IntegrityLevel) -> Self {
        Self {
            bus,
            integrity,
            meter: None,
            observed: None,
            physical_only: false,
        }
    }

    pub(crate) fn telemetry(&self) -> pcs_core::bus::TelemetryBroadcast {
        self.bus.telemetry()
    }

    pub(crate) fn trusted_origin(&self) -> bool {
        self.integrity != IntegrityLevel::UntrustedExternal
    }

    pub(crate) fn activity(&self, integrity: IntegrityLevel, units: u64, scale: f64) {
        let event = ControlEvent::CognitiveWork {
            units: MetabolicUsage::from_tokens(integrity, units),
            scale,
        };
        if let Err(error) = self.bus.publish(event) {
            tracing::warn!(%error,"activity accounting unavailable");
        }
    }
    pub(crate) fn observing(
        &self,
        observed: std::sync::Arc<std::sync::Mutex<Option<u64>>>,
        physical_only: bool,
    ) -> Self {
        Self {
            observed: Some(observed),
            physical_only,
            ..self.clone()
        }
    }

    pub(crate) fn metered(mut self, meter: crate::billing::Meter) -> Self {
        self.meter = Some(meter);
        self
    }

    // Send after acquiring the physical permit. Preserve early cancellation and
    // the existing error/retry contract; never retain the URL or headers.
    pub(crate) async fn send(
        &self,
        request: RequestBuilder,
    ) -> Result<reqwest::Response, PcsError> {
        if let Some(meter) = &self.meter {
            meter.sending();
        }
        let response = request.send().await.map_err(http_error)?;
        if let Some(meter) = &self.meter {
            meter.response(response.url(), response.status().as_u16());
        }
        response.error_for_status().map_err(http_error)
    }

    pub(crate) async fn decode<T: serde::de::DeserializeOwned>(
        &self,
        response: reqwest::Response,
    ) -> Result<T, PcsError> {
        let bytes = response.bytes().await.map_err(http_error)?;
        if let Some(meter) = &self.meter {
            meter.capture(&bytes, false);
        }
        serde_json::from_slice(&bytes)
            .map_err(|_| inference("invalid provider JSON response", false))
    }

    pub(crate) fn record(&self, usage: Option<u64>) {
        if let Some(tokens) = usage {
            if let Some(observed) = &self.observed {
                let mut value = observed
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                *value = Some(value.unwrap_or(0).saturating_add(tokens));
            }
            if self.physical_only {
                return;
            }
            let event =
                ControlEvent::MetabolicUsage(MetabolicUsage::from_tokens(self.integrity, tokens));
            if let Err(error) = self.bus.publish(event) {
                tracing::warn!(%error, "could not publish provider token usage");
            }
        }
    }
}

#[derive(Deserialize)]
pub(crate) struct ProviderUsage {
    pub(crate) total_tokens: u64,
}

pub(crate) fn build_url(
    base: &str,
    segments: &[&str],
    query_pairs: &[(&str, &str)],
) -> Result<Url, PcsError> {
    let mut url =
        Url::parse(base).map_err(|_| PcsError::Config("invalid inference base URL".into()))?;
    if !segments.is_empty() {
        url.path_segments_mut()
            .map_err(|()| PcsError::Config("invalid inference base URL".into()))?
            .pop_if_empty()
            .extend(segments.iter().copied());
    }
    if !query_pairs.is_empty() {
        let mut query = url.query_pairs_mut();
        for (k, v) in query_pairs {
            query.append_pair(k, v);
        }
    }
    Ok(url)
}

pub(crate) fn post_with_provider(
    client: &Client,
    url: Url,
    provider: &ResolvedProvider,
    key: Option<&str>,
) -> Result<RequestBuilder, PcsError> {
    request_with_provider(client, Method::POST, url, provider, key)
}

fn request_with_provider(
    client: &Client,
    method: Method,
    url: Url,
    provider: &ResolvedProvider,
    key: Option<&str>,
) -> Result<RequestBuilder, PcsError> {
    let sensitive = |value: &str| {
        let mut value = reqwest::header::HeaderValue::from_str(value)
            .map_err(|_| PcsError::Config("invalid provider header value".into()))?;
        value.set_sensitive(true);
        Ok::<_, PcsError>(value)
    };
    let mut request = client
        .request(method, url)
        .timeout(Duration::from_millis(provider.timeout_ms));
    if let Some(key) = key {
        match provider.auth_scheme {
            AuthScheme::Bearer => request = request.bearer_auth(key),
            AuthScheme::ApiKeyHeader => request = request.header("api-key", sensitive(key)?),
            AuthScheme::XApiKey => request = request.header("x-api-key", sensitive(key)?),
            AuthScheme::XGoogApiKey => request = request.header("x-goog-api-key", sensitive(key)?),
            AuthScheme::None => {}
        }
    }
    for (name, value) in &provider.extra_headers {
        request = request.header(name.as_str(), sensitive(value)?);
    }
    if provider.protocol == ProviderProtocol::Anthropic {
        let version = provider
            .api_version
            .as_deref()
            .filter(|version| !version.is_empty())
            .unwrap_or(DEFAULT_ANTHROPIC_VERSION);
        request = request.header("anthropic-version", version);
    }
    Ok(request)
}

const PROBE_TIMEOUT: Duration = Duration::from_secs(5);
const PROBE_TIMED_OUT: &str = "供应商探活超时（5 秒）";
const INVALID_PROBE_REQUEST: &str = "供应商探活请求配置无效";

#[derive(Debug, Clone, serde::Serialize)]
pub struct ProviderProbeOutcome {
    pub ok: bool,
    pub mode: &'static str,
    pub latency_ms: u64,
    pub message: String,
}

/// Check a resolved provider without persisting credentials or reading response bodies.
pub async fn probe_provider_connectivity(
    client: &Client,
    provider: &ResolvedProvider,
    model_hint: Option<&str>,
    offline: bool,
) -> ProviderProbeOutcome {
    if offline {
        return ProviderProbeOutcome {
            ok: true,
            mode: "offline",
            latency_ms: 0,
            message: "实例运行在强制离线模式，配置语法与端点格式校验通过".into(),
        };
    }
    if provider.protocol == ProviderProtocol::Mock {
        return ProviderProbeOutcome {
            ok: true,
            mode: "mock",
            latency_ms: 0,
            message: "本地 Mock 驱动就绪".into(),
        };
    }
    let key = provider.resolve_api_key();
    if provider.auth_required && key.is_none() {
        return ProviderProbeOutcome {
            ok: false,
            mode: "live",
            latency_ms: 0,
            message: "缺少有效凭证（环境变量未设置且无本地 API Key）".into(),
        };
    }

    let start = Instant::now();
    let model_hint = model_hint.map(str::trim).filter(|model| !model.is_empty());
    // The same deadline covers the model-list request and any generation fallback.
    let status = tokio::time::timeout(
        PROBE_TIMEOUT,
        probe_http(client, provider, key.as_deref(), model_hint),
    )
    .await
    .unwrap_or(Err(PROBE_TIMED_OUT));
    let (ok, message) = match status {
        Ok(status) => {
            let code = status.as_u16();
            match status {
                status if status.is_success() => (true, format!("连接成功（HTTP {code}）")),
                StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => {
                    (false, format!("供应商拒绝鉴权（HTTP {code}）"))
                }
                StatusCode::NOT_FOUND | StatusCode::METHOD_NOT_ALLOWED if model_hint.is_none() => (
                    false,
                    format!("模型列表端点不可用（HTTP {code}），可指定模型后重试"),
                ),
                _ => (false, format!("供应商返回 HTTP {code}")),
            }
        }
        Err(message) => (false, message.into()),
    };
    ProviderProbeOutcome {
        ok,
        mode: "live",
        latency_ms: start.elapsed().as_millis() as u64,
        message,
    }
}

async fn probe_http(
    client: &Client,
    provider: &ResolvedProvider,
    key: Option<&str>,
    model_hint: Option<&str>,
) -> Result<StatusCode, &'static str> {
    if provider.protocol == ProviderProtocol::TypesafeJev {
        let url = jev::models_url(&provider.endpoint).map_err(|_| INVALID_PROBE_REQUEST)?;
        let request = request_with_provider(client, Method::GET, url, provider, key)
            .map_err(|_| INVALID_PROBE_REQUEST)?;
        return probe_status(request).await;
    }

    let query = if provider.protocol == ProviderProtocol::OpenAiCompat {
        openai::query_for_provider(provider)
    } else {
        Vec::new()
    };
    let url =
        build_url(&provider.endpoint, &["models"], &query).map_err(|_| INVALID_PROBE_REQUEST)?;
    let request = request_with_provider(client, Method::GET, url, provider, key)
        .map_err(|_| INVALID_PROBE_REQUEST)?;
    let status = probe_status(request).await?;
    if matches!(
        status,
        StatusCode::NOT_FOUND | StatusCode::METHOD_NOT_ALLOWED
    ) {
        if let Some(model) = model_hint {
            let (url, body) = probe_generation_request(provider, model, &query)
                .map_err(|_| INVALID_PROBE_REQUEST)?;
            let request = post_with_provider(client, url, provider, key)
                .map_err(|_| INVALID_PROBE_REQUEST)?;
            return probe_status(request.json(&body)).await;
        }
    }
    Ok(status)
}

fn probe_generation_request(
    provider: &ResolvedProvider,
    model: &str,
    query: &[(&str, &str)],
) -> Result<(Url, Value), PcsError> {
    const PROBE_PROMPT: &str = "Hi";
    let endpoint = &provider.endpoint;
    let (url, body) = match provider.protocol {
        ProviderProtocol::OpenAiCompat => match provider.dialect.api_mode {
            OpenAiApiMode::ChatCompletions => {
                let url = build_url(endpoint, &["chat", "completions"], query)?;
                let mut body = json!({
                    "model": model,
                    "messages": [{"role": "user", "content": PROBE_PROMPT}]
                });
                body[openai::chat_token_field(provider)] = json!(1);
                (url, body)
            }
            OpenAiApiMode::Responses => (
                build_url(endpoint, &["responses"], query)?,
                json!({"model": model, "input": PROBE_PROMPT, "max_output_tokens": 1}),
            ),
        },
        ProviderProtocol::Anthropic => (
            build_url(endpoint, &["messages"], &[])?,
            json!({
                "model": model, "max_tokens": 1,
                "messages": [{"role": "user", "content": PROBE_PROMPT}]
            }),
        ),
        ProviderProtocol::Gemini => {
            let model = model.strip_prefix("models/").unwrap_or(model);
            let action = format!("{model}:generateContent");
            (
                build_url(endpoint, &["models", &action], &[])?,
                json!({
                    "contents": [{"role": "user", "parts": [{"text": PROBE_PROMPT}]}],
                    "generationConfig": {"maxOutputTokens": 1}
                }),
            )
        }
        _ => return Err(PcsError::Config(INVALID_PROBE_REQUEST.into())),
    };
    Ok((url, body))
}

async fn probe_status(request: RequestBuilder) -> Result<StatusCode, &'static str> {
    request
        .timeout(PROBE_TIMEOUT)
        .send()
        .await
        .map(|response| response.status())
        .map_err(|error| {
            // Reqwest errors can carry the request URL, and providers may echo secrets.
            if error.is_timeout() {
                PROBE_TIMED_OUT
            } else if error.is_connect() {
                "供应商网络不可达或连接失败"
            } else if error.is_builder() {
                INVALID_PROBE_REQUEST
            } else {
                "供应商未返回有效 HTTP 响应"
            }
        })
}

pub(crate) async fn run_request<T>(
    permit: &QoSPermitGuard,
    cancel: &CancellationToken,
    operation: impl Future<Output = Result<T, PcsError>>,
) -> Result<T, PcsError> {
    let preempt = permit.preempt_token();
    tokio::select! {
        biased;
        () = cancel.cancelled() => Err(StopReason::Cancelled.into_error()),
        () = preempt.cancelled() => Err(StopReason::Preempted.into_error()),
        result = operation => result,
    }
}

#[derive(Clone, Copy)]
enum StopReason {
    Cancelled,
    Preempted,
    TimedOut,
}

impl StopReason {
    fn into_error(self) -> PcsError {
        PcsError::Cancelled(
            match self {
                Self::Cancelled => "inference request cancelled",
                Self::Preempted => "inference request preempted by realtime work",
                Self::TimedOut => "inference stream timed out",
            }
            .into(),
        )
    }
}

struct LiveResource<T> {
    value: T,
    // Field order ensures that the transport is dropped before releasing the permit.
    _permit: Option<QoSPermitGuard>,
}

struct RequestState<T> {
    live: Option<LiveResource<T>>,
    reason: Option<StopReason>,
}

struct RequestShared<T> {
    state: Mutex<RequestState<T>>,
    closed: CancellationToken,
}

impl<T> RequestShared<T> {
    fn lock(&self) -> MutexGuard<'_, RequestState<T>> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn finish(&self, reason: Option<StopReason>) {
        let mut state = self.lock();
        if state.live.is_some() {
            state.reason = reason;
            let live = state.live.take();
            drop(state);
            drop(live);
            self.closed.cancel();
        }
    }
}

/// The consumer owns the body and its permit. Even an unpolled stream releases
/// both on cancellation, preemption or timeout.
pub(crate) struct ResponseLease<T> {
    shared: Arc<RequestShared<T>>,
}

impl<T: Send + 'static> ResponseLease<T> {
    pub(crate) fn new(
        value: T,
        permit: Option<QoSPermitGuard>,
        cancel: CancellationToken,
        deadline: Option<Instant>,
    ) -> Self {
        let preempt = permit.as_ref().map(QoSPermitGuard::preempt_token);
        let shared = Arc::new(RequestShared {
            state: Mutex::new(RequestState {
                live: Some(LiveResource {
                    value,
                    _permit: permit,
                }),
                reason: None,
            }),
            closed: CancellationToken::new(),
        });
        let weak = Arc::downgrade(&shared);
        let closed = shared.closed.clone();
        tokio::spawn(async move {
            let reason = tokio::select! {
                biased;
                () = closed.cancelled() => return,
                () = cancel.cancelled() => StopReason::Cancelled,
                () = wait_for_preempt(preempt) => StopReason::Preempted,
                () = wait_for_timeout(deadline) => StopReason::TimedOut,
            };
            if let Some(shared) = weak.upgrade() {
                shared.finish(Some(reason));
            }
        });
        Self { shared }
    }

    pub(crate) fn apply<R>(&self, poll: impl FnOnce(&mut T) -> R) -> Result<Option<R>, PcsError> {
        let mut state = self.shared.lock();
        match &mut state.live {
            Some(resource) => Ok(Some(poll(&mut resource.value))),
            None => match state.reason {
                Some(reason) => Err(reason.into_error()),
                None => Ok(None),
            },
        }
    }

    pub(crate) fn finish(&self) {
        self.shared.finish(None);
    }

    pub(crate) async fn closed(&self) {
        self.shared.closed.cancelled().await;
    }
}

impl<T> Drop for ResponseLease<T> {
    fn drop(&mut self) {
        self.shared.finish(None);
    }
}

async fn wait_for_preempt(preempt: Option<CancellationToken>) {
    if let Some(token) = preempt {
        token.cancelled().await;
    } else {
        std::future::pending().await
    }
}

async fn wait_for_timeout(deadline: Option<Instant>) {
    if let Some(deadline) = deadline {
        tokio::time::sleep_until(deadline).await;
    } else {
        std::future::pending().await
    }
}

/// Strip an optional initial UTF-8 BOM before handing bytes to the SSE parser.
pub(crate) struct BodyStart<S> {
    pub(crate) source: Pin<Box<S>>,
    pub(crate) prefix: Option<Vec<u8>>,
}

pub(crate) enum ChunkBytes<B> {
    Original(B),
    Prefix(Vec<u8>),
}

impl<B: AsRef<[u8]>> AsRef<[u8]> for ChunkBytes<B> {
    fn as_ref(&self) -> &[u8] {
        match self {
            Self::Original(bytes) => bytes.as_ref(),
            Self::Prefix(bytes) => bytes,
        }
    }
}

impl<S, B, E> Stream for BodyStart<S>
where
    S: Stream<Item = Result<B, E>>,
    B: AsRef<[u8]>,
{
    type Item = Result<ChunkBytes<B>, E>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        const BOM: &[u8] = b"\xef\xbb\xbf";
        let this = self.get_mut();
        loop {
            let Some(mut prefix) = this.prefix.take() else {
                return this
                    .source
                    .as_mut()
                    .poll_next(cx)
                    .map(|next| next.map(|item| item.map(ChunkBytes::Original)));
            };
            match this.source.as_mut().poll_next(cx) {
                Poll::Pending => {
                    this.prefix = Some(prefix);
                    return Poll::Pending;
                }
                Poll::Ready(None) if prefix.is_empty() => return Poll::Ready(None),
                Poll::Ready(None) => return Poll::Ready(Some(Ok(ChunkBytes::Prefix(prefix)))),
                Poll::Ready(Some(Err(error))) => return Poll::Ready(Some(Err(error))),
                Poll::Ready(Some(Ok(bytes))) => {
                    let incoming = bytes.as_ref();
                    if prefix.is_empty() && !incoming.is_empty() && !incoming.starts_with(&BOM[..1])
                    {
                        return Poll::Ready(Some(Ok(ChunkBytes::Original(bytes))));
                    }
                    prefix.extend_from_slice(incoming);
                    let mut start = 0;
                    while prefix[start..].starts_with(BOM) {
                        start += BOM.len();
                    }
                    if start != 0 {
                        drop(prefix.drain(..start));
                    }
                    if prefix.len() < BOM.len() && BOM.starts_with(&prefix) {
                        this.prefix = Some(prefix);
                        continue;
                    }
                    return Poll::Ready(Some(Ok(ChunkBytes::Prefix(prefix))));
                }
            }
        }
    }
}

pub(crate) struct UsageReceipt {
    pub(crate) reporter: UsageReporter,
    pub(crate) total: Option<u64>,
}

impl Drop for UsageReceipt {
    fn drop(&mut self) {
        self.reporter.record(self.total);
    }
}

#[derive(Default)]
pub(crate) struct StreamStep {
    pub(crate) text: Option<String>,
    pub(crate) finished: bool,
    pub(crate) done: bool,
    pub(crate) usage_tokens: Option<u64>,
}

pub(crate) trait SseDecoder: Send + 'static {
    fn decode(&mut self, event: Event) -> Result<StreamStep, PcsError>;
}

type EventBody =
    Pin<Box<dyn Stream<Item = Result<Event, EventStreamError<reqwest::Error>>> + Send>>;

enum Frame {
    End,
    Eof,
    Chunk {
        text: Option<String>,
        finished: bool,
    },
}

struct ProtocolSseBody<D> {
    events: EventBody,
    decoder: D,
    receipt: UsageReceipt,
}

impl<D: SseDecoder> ProtocolSseBody<D> {
    fn poll_frame(&mut self, cx: &mut Context<'_>) -> Poll<Result<Frame, PcsError>> {
        let event = match self.events.as_mut().poll_next(cx) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(None) => return Poll::Ready(Ok(Frame::Eof)),
            Poll::Ready(Some(Err(EventStreamError::Transport(error)))) => {
                return Poll::Ready(Err(http_error(error)))
            }
            Poll::Ready(Some(Err(_))) => {
                return Poll::Ready(Err(inference("invalid SSE frame", false)))
            }
            Poll::Ready(Some(Ok(event))) => event,
        };
        if let Some(meter) = &self.receipt.reporter.meter {
            if event.data.contains("\"usage\"") || event.data.contains("\"usageMetadata\"") {
                meter.capture(event.data.as_bytes(), true);
            }
        }
        let step = self.decoder.decode(event)?;
        if let Some(tokens) = step.usage_tokens {
            self.receipt.total = Some(tokens);
        }
        if step.done {
            return Poll::Ready(Ok(Frame::End));
        }
        Poll::Ready(Ok(Frame::Chunk {
            text: step.text,
            finished: step.finished,
        }))
    }
}

struct ProtocolSseSource<D: SseDecoder> {
    lease: ResponseLease<ProtocolSseBody<D>>,
    pending: String,
    code_fence: CodeFence,
    saw_finish_reason: bool,
    completed: bool,
}

#[derive(Clone, Copy)]
enum CodeFence {
    Outside,
    Inside,
    ClosingLine,
}

const MAX_SEGMENT_BYTES: usize = 32 * 1024;

fn follows_terminal(ch: char) -> bool {
    matches!(
        ch,
        '。' | '！'
            | '？'
            | '!'
            | '?'
            | '.'
            | '…'
            | '~'
            | '～'
            | '”'
            | '"'
            | '』'
            | '」'
            | '）'
            | ')'
            | '】'
            | ']'
            | '’'
            | '\''
    )
}

pub(crate) fn into_segment_stream<D: SseDecoder>(
    response: reqwest::Response,
    decoder: D,
    reporter: UsageReporter,
    permit: Option<QoSPermitGuard>,
    cancel: CancellationToken,
    deadline: Option<Instant>,
) -> SegmentStream {
    let events = BodyStart {
        source: Box::pin(response.bytes_stream()),
        prefix: Some(Vec::new()),
    }
    .eventsource();
    let body = ProtocolSseBody {
        events: Box::pin(events),
        decoder,
        receipt: UsageReceipt {
            reporter,
            total: None,
        },
    };
    Box::new(ProtocolSseSource {
        lease: ResponseLease::new(body, permit, cancel, deadline),
        pending: String::new(),
        code_fence: CodeFence::Outside,
        saw_finish_reason: false,
        completed: false,
    })
}

impl<D: SseDecoder> ProtocolSseSource<D> {
    async fn read_frame(&self) -> Result<Frame, PcsError> {
        let read = poll_fn(|cx| match self.lease.apply(|body| body.poll_frame(cx)) {
            Ok(Some(frame)) => frame,
            Ok(None) => Poll::Ready(Ok(Frame::Eof)),
            Err(error) => Poll::Ready(Err(error)),
        });
        tokio::select! {
            biased;
            () = self.lease.closed() => {
                let _ = self.lease.apply(|_| ())?;
                Ok(Frame::Eof)
            }
            result = read => result,
        }
    }

    fn sentence(&mut self) -> Option<PerformativeSegment> {
        let mut chars = self.pending.char_indices().peekable();
        let mut code_fence = self.code_fence;
        let mut boundary = None;
        while let Some((offset, ch)) = chars.next() {
            let end = offset + ch.len_utf8();
            if end > MAX_SEGMENT_BYTES {
                boundary = Some(offset);
                break;
            }
            if ch == '\x60'
                && !self.completed
                && self.pending.len() >= MAX_SEGMENT_BYTES
                && matches!(&self.pending[offset..], "\x60" | "\x60\x60")
            {
                boundary = Some(offset);
                break;
            }
            if ch == '`' && self.pending[offset..].starts_with("```") {
                if offset + 3 > MAX_SEGMENT_BYTES {
                    boundary = Some(offset);
                    break;
                }
                code_fence = match code_fence {
                    CodeFence::Outside => CodeFence::Inside,
                    CodeFence::Inside => CodeFence::ClosingLine,
                    CodeFence::ClosingLine => CodeFence::ClosingLine,
                };
                chars.next();
                chars.next();
                continue;
            }
            match code_fence {
                CodeFence::ClosingLine if ch == '\n' => {
                    code_fence = CodeFence::Outside;
                    boundary = Some(end);
                    break;
                }
                CodeFence::Inside | CodeFence::ClosingLine => continue,
                CodeFence::Outside => {}
            }
            if ch == '\n' {
                boundary = Some(end);
                break;
            }
            let terminal = match ch {
                '。' | '！' | '？' | '!' | '?' | '…' => true,
                '.' => chars.peek().map_or(self.completed, |(_, next)| {
                    next.is_whitespace() || follows_terminal(*next)
                }),
                _ => false,
            };
            if terminal {
                let mut end = end;
                while let Some(&(offset, next)) = chars.peek() {
                    let next_end = offset + next.len_utf8();
                    if next_end > MAX_SEGMENT_BYTES || !(next == '\n' || follows_terminal(next)) {
                        break;
                    }
                    end = next_end;
                    chars.next();
                    if next == '\n' {
                        break;
                    }
                }
                // A subsequent SSE delta may start with another terminal or closing quote.
                if end == self.pending.len()
                    && !self.completed
                    && end < MAX_SEGMENT_BYTES
                    && !self.pending[..end].ends_with('\n')
                {
                    return None;
                }
                boundary = Some(end);
                break;
            }
        }
        let end = boundary.or_else(|| {
            (self.completed || self.pending.len() == MAX_SEGMENT_BYTES)
                .then_some(self.pending.len())
        })?;
        if end == 0 {
            return None;
        }
        let text = self.pending.drain(..end).collect::<String>();
        self.code_fence = code_fence;
        Some(PerformativeSegment {
            text,
            affect_tag: None,
        })
    }

    async fn consume(&mut self) -> Result<Option<PerformativeSegment>, PcsError> {
        loop {
            if !self.completed {
                if let Err(error) = self.lease.apply(|_| ()) {
                    self.pending.clear();
                    self.completed = true;
                    return Err(error);
                }
            }
            if let Some(segment) = self.sentence() {
                if !segment.text.trim().is_empty() {
                    return Ok(Some(segment));
                }
                continue;
            }
            if self.completed {
                return Ok(None);
            }
            match self.read_frame().await {
                Ok(Frame::Chunk { text, finished }) => {
                    self.saw_finish_reason |= finished;
                    if let Some(text) = text {
                        self.pending.push_str(&text);
                    }
                }
                Ok(Frame::End) => {
                    self.lease.finish();
                    self.completed = true;
                }
                Ok(Frame::Eof) if self.saw_finish_reason => {
                    self.lease.finish();
                    self.completed = true;
                }
                Ok(Frame::Eof) => {
                    self.lease.finish();
                    self.pending.clear();
                    self.completed = true;
                    return Err(inference("SSE connection ended before completion", true));
                }
                Err(error) => {
                    self.lease.finish();
                    self.pending.clear();
                    self.completed = true;
                    return Err(error);
                }
            }
        }
    }
}

impl<D: SseDecoder> SegmentSource for ProtocolSseSource<D> {
    fn next(&mut self) -> BoxFuture<'_, Result<Option<PerformativeSegment>, PcsError>> {
        Box::pin(self.consume())
    }
}

#[derive(Clone, Copy)]
pub(crate) struct GenerationOptions {
    pub(crate) temperature: Option<f64>,
    pub(crate) max_output_tokens: Option<u32>,
}

impl GenerationOptions {
    pub(crate) fn resolve(model: &ModelSpec, route: &TaskRouteSpec) -> Self {
        Self {
            temperature: route.temperature.or(model.temperature),
            max_output_tokens: route.max_output_tokens.or(model.max_output_tokens),
        }
    }
}

pub(crate) fn strip_json_fences(raw: &str) -> &str {
    let trimmed = raw.trim();
    if let Some(rest) = trimmed.strip_prefix("```") {
        let body = rest
            .strip_prefix("json")
            .or_else(|| rest.strip_prefix("JSON"))
            .unwrap_or(rest)
            .trim_start_matches(['\r', '\n']);
        if let Some(end) = body.rfind("```") {
            return body[..end].trim();
        }
    }
    trimmed
}

#[derive(Clone, Copy)]
pub(crate) struct ProtocolTransport<'a> {
    pub(crate) media: Option<&'a dyn pcs_core::ports::MediaResolver>,
    pub(crate) client: &'a Client,
    pub(crate) limiter: &'a TieredQoSLimiter,
    pub(crate) usage: &'a UsageReporter,
}

#[derive(Clone, Copy)]
pub(crate) enum Operation {
    Judge,
    Generate,
    Embed,
}

/// Transport capabilities are authoritative; catalog metadata can be descriptive only.
pub(crate) fn accepts_media(
    provider: &ResolvedProvider,
    model: &ModelSpec,
    op: Operation,
    media: impl IntoIterator<Item = pcs_core::schema::MediaRef>,
) -> bool {
    media.into_iter().all(|item| match op {
        Operation::Judge => {
            provider.protocol == ProviderProtocol::TypesafeJev
                && jev::supports_images(model)
                && matches!(item.media_type.as_str(), "image/png" | "image/jpeg")
        }
        Operation::Embed => {
            dashscope::is_vl(provider, model) && dashscope::accepts_image(&item.media_type)
        }
        Operation::Generate => false,
    })
}

pub(crate) async fn generate_with_provider(
    transport: ProtocolTransport<'_>,
    provider: &ResolvedProvider,
    model: &ModelSpec,
    options: GenerationOptions,
    input: &GeneratorInput<'_>,
    qos: QoSClass,
    cancel: CancellationToken,
) -> Result<GenerationOutput, PcsError> {
    if !accepts_media(
        provider,
        model,
        Operation::Generate,
        input.attachments.iter().cloned(),
    ) {
        return Err(inference(
            "generation adapter cannot consume the requested media",
            false,
        ));
    }
    let key = provider.resolve_api_key();
    match provider.protocol {
        ProviderProtocol::OpenAiCompat => {
            openai::generate(
                transport.client,
                provider,
                model,
                options,
                input,
                key.as_deref(),
                qos,
                transport.limiter,
                transport.usage,
                cancel,
            )
            .await
        }
        ProviderProtocol::Anthropic => {
            anthropic::generate(
                transport.client,
                provider,
                model,
                options,
                input,
                key.as_deref(),
                qos,
                transport.limiter,
                transport.usage,
                cancel,
            )
            .await
        }
        ProviderProtocol::Gemini => {
            gemini::generate(
                transport.client,
                provider,
                model,
                options,
                input,
                key.as_deref(),
                qos,
                transport.limiter,
                transport.usage,
                cancel,
            )
            .await
        }
        ProviderProtocol::TypesafeJev | ProviderProtocol::Mock => Err(inference(
            format!(
                "protocol '{}' does not support text generation",
                provider.id
            ),
            false,
        )),
    }
}

pub(crate) async fn stream_with_provider(
    transport: ProtocolTransport<'_>,
    provider: &ResolvedProvider,
    model: &ModelSpec,
    options: GenerationOptions,
    input: &GeneratorInput<'_>,
    qos: QoSClass,
    cancel: CancellationToken,
) -> Result<SegmentStream, PcsError> {
    if !accepts_media(
        provider,
        model,
        Operation::Generate,
        input.attachments.iter().cloned(),
    ) {
        return Err(inference(
            "generation adapter cannot consume the requested media",
            false,
        ));
    }
    let key = provider.resolve_api_key();
    match provider.protocol {
        ProviderProtocol::OpenAiCompat => {
            openai::stream(
                transport.client,
                provider,
                model,
                options,
                input,
                key.as_deref(),
                qos,
                transport.limiter,
                transport.usage,
                cancel,
            )
            .await
        }
        ProviderProtocol::Anthropic => {
            anthropic::stream(
                transport.client,
                provider,
                model,
                options,
                input,
                key.as_deref(),
                qos,
                transport.limiter,
                transport.usage,
                cancel,
            )
            .await
        }
        ProviderProtocol::Gemini => {
            gemini::stream(
                transport.client,
                provider,
                model,
                options,
                input,
                key.as_deref(),
                qos,
                transport.limiter,
                transport.usage,
                cancel,
            )
            .await
        }
        ProviderProtocol::TypesafeJev | ProviderProtocol::Mock => Err(inference(
            format!("protocol '{}' does not support streaming", provider.id),
            false,
        )),
    }
}

pub(crate) async fn embed_with_provider(
    transport: ProtocolTransport<'_>,
    provider: &ResolvedProvider,
    model: &ModelSpec,
    expected_dimension: usize,
    input: (&str, &[pcs_core::schema::MediaRef]),
    qos: QoSClass,
    cancel: CancellationToken,
) -> Result<Vec<f32>, PcsError> {
    let (text, attachments) = input;
    if dashscope::is_vl(provider, model) {
        return dashscope::embed(
            transport,
            provider,
            model,
            expected_dimension,
            input,
            qos,
            cancel,
        )
        .await;
    }
    if !attachments.is_empty() {
        return Err(inference("embedding adapter cannot consume media", false));
    }
    let key = provider.resolve_api_key();
    match provider.protocol {
        ProviderProtocol::OpenAiCompat => {
            openai::embed(
                transport.client,
                provider,
                &model.remote_name,
                expected_dimension,
                model.request_dimension == Some(true),
                text,
                key.as_deref(),
                qos,
                transport.limiter,
                transport.usage,
                cancel,
            )
            .await
        }
        ProviderProtocol::Gemini => {
            gemini::embed(
                transport.client,
                provider,
                &model.remote_name,
                expected_dimension,
                text,
                key.as_deref(),
                qos,
                transport.limiter,
                transport.usage,
                cancel,
            )
            .await
        }
        ProviderProtocol::Anthropic | ProviderProtocol::TypesafeJev | ProviderProtocol::Mock => {
            Err(inference(
                format!("protocol '{}' does not support embeddings", provider.id),
                false,
            ))
        }
    }
}

pub(crate) fn validate_vector(vector: Vec<f32>, dimension: usize) -> Result<Vec<f32>, PcsError> {
    if vector.len() != dimension {
        return Err(inference(
            format!(
                "embedding dimension {} does not match expected {dimension}",
                vector.len()
            ),
            false,
        ));
    }
    if !vector.iter().all(|v| v.is_finite()) {
        return Err(inference("embedding contains non-finite numbers", false));
    }
    Ok(vector)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::presets::resolve_provider;
    use pcs_core::{
        bus::TelemetryBroadcast,
        ports::PromptSegments,
        schema::{ModelTaskRole, OpenAiSystemRole, ProviderSpec},
    };

    const PROBE_TEST_KEY: &str = "fixture-only-provider-secret";
    const PROBE_TEST_URL_SECRET: &str = "fixture-only-url-secret";

    fn probe_fixture(
        preset: &str,
        endpoint: &str,
    ) -> Result<ResolvedProvider, Box<dyn std::error::Error>> {
        let spec = serde_json::from_value::<ProviderSpec>(json!({
            "id": "probe", "preset": preset, "endpoint": endpoint,
            "api_key_env": "", "api_key": PROBE_TEST_KEY,
        }))?;
        Ok(resolve_provider(&spec)?)
    }

    fn assert_probe_is_redacted(outcome: &ProviderProbeOutcome) -> Result<(), serde_json::Error> {
        let serialized = serde_json::to_string(outcome)?;
        assert!(!serialized.contains(PROBE_TEST_KEY));
        assert!(!serialized.contains(PROBE_TEST_URL_SECRET));
        assert!(!serialized.contains("127.0.0.1"));
        Ok(())
    }

    #[tokio::test]
    async fn openai_embeddings_send_dimensions_only_when_the_model_requests_it(
    ) -> Result<(), Box<dyn std::error::Error>> {
        for (flag, sent) in [(Some(true), true), (Some(false), false), (None, false)] {
            let (endpoint, request) =
                test_http::json(r#"{"data":[{"index":0,"embedding":[0.5,0.25]}]}"#)?;
            let provider = probe_fixture("openai", &format!("{endpoint}/v1"))?;
            let model = ModelSpec {
                id: "e".into(),
                provider: "probe".into(),
                remote_name: "text-embedding-3-small".into(),
                dimension: Some(2),
                request_dimension: flag,
                ..ModelSpec::default()
            };
            let client = Client::builder().no_proxy().build()?;
            let limiter = TieredQoSLimiter::new(1, 1, Duration::from_millis(80))?;
            let usage = UsageReporter::new(ReliableControlBus::new(TelemetryBroadcast::new()));
            let vector = embed_with_provider(
                ProtocolTransport {
                    media: None,
                    client: &client,
                    limiter: &limiter,
                    usage: &usage,
                },
                &provider,
                &model,
                2,
                ("hello", &[]),
                QoSClass::Background,
                CancellationToken::new(),
            )
            .await?;
            assert_eq!(vector, vec![0.5, 0.25]);
            let body: Value = serde_json::from_str(&request.await??.body)?;
            assert_eq!(body["model"], "text-embedding-3-small");
            assert_eq!(body.get("dimensions").is_some(), sent);
            if sent {
                assert_eq!(body["dimensions"], 2);
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn provider_probe_short_circuits_offline_mock_and_missing_credentials(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let listener = std::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))?;
        listener.set_nonblocking(true)?;
        let endpoint = format!("http://{}/v1", listener.local_addr()?);
        let client = Client::builder().no_proxy().build()?;
        let mut live = probe_fixture("openai", &endpoint)?;
        live.api_key = None;
        let offline = probe_provider_connectivity(&client, &live, Some("probe"), true).await;
        assert_eq!(
            (offline.ok, offline.mode, offline.latency_ms),
            (true, "offline", 0)
        );
        let mock = probe_fixture("mock", &endpoint)?;
        let ready = probe_provider_connectivity(&client, &mock, None, false).await;
        assert_eq!((ready.ok, ready.mode, ready.latency_ms), (true, "mock", 0));
        let missing = probe_provider_connectivity(&client, &live, None, false).await;
        assert_eq!(
            (missing.ok, missing.mode, missing.latency_ms),
            (false, "live", 0)
        );
        assert_eq!(
            missing.message,
            "缺少有效凭证（环境变量未设置且无本地 API Key）"
        );
        assert!(
            matches!(listener.accept(), Err(error) if error.kind() == std::io::ErrorKind::WouldBlock)
        );
        Ok(())
    }

    #[tokio::test]
    async fn provider_probe_openai_lists_models_with_the_configured_authorization(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (endpoint, request) = test_http::status(200, r#"{"data":[]}"#)?;
        let provider = probe_fixture("openai", &format!("{endpoint}/v1"))?;
        let client = Client::builder().no_proxy().build()?;
        let outcome: crate::ProviderProbeOutcome =
            crate::probe_provider_connectivity(&client, &provider, Some("unused"), false).await;
        assert_eq!((outcome.ok, outcome.mode), (true, "live"));
        assert_eq!(outcome.message, "连接成功（HTTP 200）");
        let request = request.await??;
        assert!(request.request_line.starts_with("GET /v1/models HTTP/"));
        assert!(request
            .headers
            .contains(&format!("authorization: Bearer {PROBE_TEST_KEY}")));
        assert!(request.body.is_empty());
        assert_probe_is_redacted(&outcome)?;
        Ok(())
    }

    #[tokio::test]
    async fn provider_probe_falls_back_to_protocol_specific_one_token_requests(
    ) -> Result<(), Box<dyn std::error::Error>> {
        use pcs_core::schema::OpenAiTokenField;

        let client = Client::builder().no_proxy().build()?;
        for (preset, status, model, query, path, auth, expected_body) in [
            (
                "openai",
                404,
                "hint",
                "",
                "/v1/chat/completions",
                "authorization: Bearer ",
                json!({"model":"hint","messages":[{"role":"user","content":"Hi"}],"max_tokens":1}),
            ),
            (
                "azure_openai",
                405,
                "hint",
                "?api-version=2024-10-21",
                "/v1/chat/completions",
                "api-key: ",
                json!({"model":"hint","messages":[{"role":"user","content":"Hi"}],"max_completion_tokens":1}),
            ),
            (
                "openai_responses",
                404,
                "hint",
                "",
                "/v1/responses",
                "authorization: Bearer ",
                json!({"model":"hint","input":"Hi","max_output_tokens":1}),
            ),
            (
                "anthropic",
                405,
                "hint",
                "",
                "/v1/messages",
                "x-api-key: ",
                json!({"model":"hint","messages":[{"role":"user","content":"Hi"}],"max_tokens":1}),
            ),
            (
                "gemini",
                404,
                "models/hint",
                "",
                "/v1/models/hint:generateContent",
                "x-goog-api-key: ",
                json!({"contents":[{"role":"user","parts":[{"text":"Hi"}]}],"generationConfig":{"maxOutputTokens":1}}),
            ),
        ] {
            let (endpoint, requests) = test_http::sequence(status, 200)?;
            let mut provider = probe_fixture(preset, &format!("{endpoint}/v1"))?;
            if preset == "openai" {
                provider.dialect.token_field = OpenAiTokenField::MaxTokens;
            }
            let outcome = probe_provider_connectivity(&client, &provider, Some(model), false).await;
            assert!(outcome.ok, "{preset}: {}", outcome.message);
            let [list, fallback] = requests.await??;
            assert!(list
                .request_line
                .starts_with(&format!("GET /v1/models{query} HTTP/")));
            assert!(fallback
                .request_line
                .starts_with(&format!("POST {path}{query} HTTP/")));
            for request in [list, fallback] {
                assert!(
                    request.headers.contains(&format!("{auth}{PROBE_TEST_KEY}")),
                    "{preset}"
                );
                if preset == "anthropic" {
                    assert!(request.headers.contains("anthropic-version: 2023-06-01"));
                }
                if request.request_line.starts_with("POST ") {
                    assert_eq!(
                        serde_json::from_str::<Value>(&request.body)?,
                        expected_body,
                        "{preset}"
                    );
                }
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn provider_probe_reports_authentication_rejection_without_echoing_the_response(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let client = Client::builder().no_proxy().build()?;
        for (preset, status) in [("openai", 401), ("typesafe_jev", 403)] {
            let (endpoint, request) = test_http::status(status, PROBE_TEST_KEY)?;
            let provider = probe_fixture(
                preset,
                &format!(
                    "{endpoint}/v1{}?key={PROBE_TEST_URL_SECRET}",
                    if preset == "typesafe_jev" {
                        "/systemone"
                    } else {
                        ""
                    }
                ),
            )?;
            let outcome =
                probe_provider_connectivity(&client, &provider, Some("hint"), false).await;
            assert!(!outcome.ok);
            assert_eq!(outcome.message, format!("供应商拒绝鉴权（HTTP {status}）"));
            assert_probe_is_redacted(&outcome)?;
            request.await??;
        }
        Ok(())
    }

    #[tokio::test]
    async fn jev_probe_checks_authenticated_model_list() -> Result<(), Box<dyn std::error::Error>> {
        let client = Client::builder().no_proxy().build()?;
        for status in [204, 400, 404, 405] {
            let (endpoint, request) = test_http::status(status, "")?;
            let provider = probe_fixture("typesafe_jev", &format!("{endpoint}/v1/systemone"))?;
            let outcome = probe_provider_connectivity(&client, &provider, None, false).await;
            assert_eq!(outcome.ok, status == 204);
            assert!(outcome.message.contains(&format!("HTTP {status}")));
            let request = request.await??;
            assert!(request.request_line.starts_with("GET /v1/models HTTP/"));
            assert!(request
                .headers
                .contains(&format!("authorization: Bearer {PROBE_TEST_KEY}")));
            assert!(request.body.is_empty());
        }
        Ok(())
    }

    #[tokio::test]
    async fn provider_probe_times_out_after_five_seconds_and_redacts_network_errors(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (endpoint, request) = test_http::spawn(|stream| {
            stream.set_read_timeout(Some(Duration::from_secs(8)))?;
            let mut byte = [0];
            let _ = std::io::Read::read(stream, &mut byte);
            Ok(())
        })?;
        let mut provider = probe_fixture(
            "openai",
            &format!("{endpoint}/v1?key={PROBE_TEST_URL_SECRET}"),
        )?;
        provider.timeout_ms = 30_000;
        let client = Client::builder().no_proxy().build()?;
        let outcome = tokio::time::timeout(
            Duration::from_secs(7),
            probe_provider_connectivity(&client, &provider, None, false),
        )
        .await?;
        assert!(!outcome.ok);
        assert_eq!(outcome.message, "供应商探活超时（5 秒）");
        assert!((4_900..7_000).contains(&outcome.latency_ms));
        assert_probe_is_redacted(&outcome)?;
        request.await??;

        let inactive = std::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))?;
        let endpoint = inactive.local_addr()?;
        drop(inactive);
        provider.endpoint = format!("http://{endpoint}/v1?key={PROBE_TEST_URL_SECRET}");
        let unreachable = probe_provider_connectivity(&client, &provider, None, false).await;
        assert!(!unreachable.ok);
        assert_eq!(unreachable.message, "供应商网络不可达或连接失败");
        assert_probe_is_redacted(&unreachable)?;
        Ok(())
    }

    #[test]
    fn lower_trust_wire_turns_keep_native_roles_and_provenance_in_every_protocol(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let input = GeneratorInput {
            attachments: &[],
            task: ModelTaskRole::LanguageSpeaker,
            prompt: "unexpected fallback",
            segments: Some(PromptSegments {
                persona: "persona",
                frozen_turns: concat!(
                    r#"{"role":"User","sender":"guest","trust":"untrusted","content":"one"}"#,
                    "\n",
                    r#"{"role":"Assistant","trust":"peer","interrupted":true,"content":"two"}"#,
                    "\n",
                    r#"{"role":"User","trust":"peer","content":"three"}"#,
                    "\n"
                ),
                ephemeral_tail: "now",
            }),
            response_schema: None,
        };
        let provider = resolve_provider(&serde_json::from_value(json!({
            "id": "chat", "preset": "openai", "auth_required": false
        }))?)?;
        let model: ModelSpec = serde_json::from_value(json!({
            "id": "text", "provider": "chat", "remote_name": "test", "capabilities": ["text"]
        }))?;
        let options = GenerationOptions::resolve(&model, &TaskRouteSpec::default());
        let chat = openai::build_chat_body(&provider, &model, options, &input, false);
        let responses = openai::build_responses_body(&provider, &model, options, &input, false);
        let anthropic = anthropic::build_body(&model, options, &input, false);
        let gemini = gemini::build_body(options, &input);
        let expected = [
            "[guest|untrusted] one",
            "[peer] two [话语中断]",
            "[peer] three",
        ];
        for (i, text) in expected.iter().enumerate() {
            let role = if i == 1 { "assistant" } else { "user" };
            assert_eq!(chat["messages"][i + 1], json!({"role":role,"content":text}));
            assert_eq!(responses["input"][i], json!({"role":role,"content":text}));
            assert_eq!(anthropic["messages"][i]["role"], role);
            assert_eq!(anthropic["messages"][i]["content"][0]["text"], *text);
            assert_eq!(
                gemini["contents"][i]["role"],
                if i == 1 { "model" } else { "user" }
            );
            assert_eq!(gemini["contents"][i]["parts"][0]["text"], *text);
        }
        Ok(())
    }

    #[test]
    fn protocols_map_frozen_turns_to_native_multiturn_messages_preserving_cache_breakpoints(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let persona = "stable persona";
        let history = concat!(
            r#"{"role":"Assistant","interrupted":true,"content":"第一句"}"#,
            "\n",
            r#"["Assistant","第二句"]"#,
            "\n",
            r#"{"role":"User","sender":"speaker-a","content":"用户输入"}"#,
            "\n",
            r#"["Tool","观测"]"#,
            "\n",
            r#"{"role":"Summary","content":"前情"}"#,
            "\n",
        );
        let input = GeneratorInput {
            attachments: &[],
            task: ModelTaskRole::LanguageSpeaker,
            prompt: "fallback",
            segments: Some(PromptSegments {
                persona,
                frozen_turns: history,
                ephemeral_tail: "当前输入",
            }),
            response_schema: None,
        };
        let provider_spec: ProviderSpec = serde_json::from_value(json!({
            "id": "chat", "preset": "openai", "auth_required": false
        }))?;
        let mut provider = resolve_provider(&provider_spec)?;
        let mut model: ModelSpec = serde_json::from_value(json!({
            "id": "model", "provider": "chat", "remote_name": "test",
            "capabilities": ["text", "prompt_cache_breakpoint"]
        }))?;
        let options = GenerationOptions::resolve(&model, &TaskRouteSpec::default());
        let expected = json!([
            {"role":"assistant","content":"第一句 [话语中断]"},
            {"role":"assistant","content":"第二句"},
            {"role":"user","content":"[speaker-a] 用户输入"},
            {"role":"user","content":"[工具观测] 观测"},
            {"role":"user","content":"[前情摘要] 前情"},
            {"role":"user","content":"当前输入"}
        ]);
        let chat = openai::build_chat_body(&provider, &model, options, &input, false);
        assert_eq!(
            chat["messages"][0],
            json!({"role":"system","content":persona})
        );
        assert_eq!(
            &chat["messages"].as_array().ok_or("missing Chat messages")?[1..],
            expected.as_array().ok_or("invalid expected messages")?
        );
        let responses = openai::build_responses_body(&provider, &model, options, &input, false);
        assert_eq!(responses["instructions"], persona);
        assert_eq!(responses["input"], expected);
        provider.dialect.system_role = OpenAiSystemRole::InlineUser;
        let inline = openai::build_chat_body(&provider, &model, options, &input, false);
        assert_eq!(
            inline["messages"],
            json!([{"role":"user","content":format!("{persona}{history}当前输入")}])
        );
        let inline_responses =
            openai::build_responses_body(&provider, &model, options, &input, false);
        assert_eq!(
            inline_responses["input"],
            json!([{"role":"user","content":format!("{history}当前输入")}])
        );

        let anthropic = anthropic::build_body(&model, options, &input, false);
        assert_eq!(
            anthropic["system"],
            json!([{"type":"text","text":persona,"cache_control":{"type":"ephemeral"}}])
        );
        assert_eq!(
            anthropic["messages"],
            json!([
                {"role":"user","content":[{"type":"text","text":HISTORY_PREAMBLE}]},
                {"role":"assistant","content":[
                    {"type":"text","text":"第一句 [话语中断]"}, {"type":"text","text":"第二句"}
                ]},
                {"role":"user","content":[
                    {"type":"text","text":"[speaker-a] 用户输入"},
                    {"type":"text","text":"[工具观测] 观测"},
                    {"type":"text","text":"[前情摘要] 前情","cache_control":{"type":"ephemeral"}},
                    {"type":"text","text":"当前输入"}
                ]}
            ])
        );
        model.capabilities.retain(|capability| {
            *capability != pcs_core::schema::ModelCapability::PromptCacheBreakpoint
        });
        let uncached = anthropic::build_body(&model, options, &input, false);
        assert!(!uncached.to_string().contains("cache_control"));
        let gemini = gemini::build_body(options, &input);
        assert_eq!(
            gemini["systemInstruction"],
            json!({"parts":[{"text":persona}]})
        );
        assert_eq!(
            gemini["contents"],
            json!([
                {"role":"user","parts":[{"text":HISTORY_PREAMBLE}]},
                {"role":"model","parts":[{"text":"第一句 [话语中断]"},{"text":"第二句"}]},
                {"role":"user","parts":[
                    {"text":"[speaker-a] 用户输入"}, {"text":"[工具观测] 观测"},
                    {"text":"[前情摘要] 前情"}, {"text":"当前输入"}
                ]}
            ])
        );
        assert!(parse_wire_turns("").is_some_and(|turns| turns.is_empty()));
        assert!(
            parse_wire_turns(r#"[{"role":"User","arena_seq":1,"content":"raw TurnEntry"}]"#)
                .is_none()
        );
        assert!(parse_wire_turns(&format!("{history}not a turn")).is_none());
        Ok(())
    }

    #[tokio::test]
    async fn sentence_splitter_coalesces_repeated_punctuation_and_preserves_fenced_code_blocks(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let fence = "\x60\x60\x60";
        let long_first_line = "字".repeat(MAX_SEGMENT_BYTES / 3);
        let long_code = format!("{fence}txt\n{long_first_line}。\n仍在代码！\n{fence}\n");
        let overflow_input = long_code.clone();
        let (endpoint, request) = test_http::spawn(move |socket| {
            test_http::start_sse(socket)?;
            for text in [
                "真的吗？",
                "！？”）",
                "\n\x60\x60",
                "\x60rust\nlet x = 3.14;\nprintln!(\"完成！\");\n\x60",
                "\x60\x60\n数值是 3.14. 再见。\n",
                &overflow_input,
                "末句…",
            ] {
                let packet = json!({"choices":[{"index":0,"delta":{"content":text}}]});
                test_http::sse_chunk(socket, format!("data: {packet}\n\n").as_bytes())?;
            }
            test_http::finish_sse(socket, b"data: [DONE]\n\n")
        })?;
        let provider_spec: ProviderSpec = serde_json::from_value(json!({
            "id": "chat", "preset": "openai", "endpoint": endpoint, "auth_required": false
        }))?;
        let provider = resolve_provider(&provider_spec)?;
        let model: ModelSpec = serde_json::from_value(json!({
            "id": "model", "provider": "chat", "remote_name": "test"
        }))?;
        let options = GenerationOptions::resolve(&model, &TaskRouteSpec::default());
        let client = Client::builder().no_proxy().build()?;
        let limiter = TieredQoSLimiter::new(1, 1, Duration::from_millis(80))?;
        let usage = UsageReporter::new(ReliableControlBus::new(TelemetryBroadcast::new()));
        let input = GeneratorInput {
            attachments: &[],
            task: ModelTaskRole::LanguageSpeaker,
            prompt: "stream",
            segments: None,
            response_schema: None,
        };
        let mut stream = stream_with_provider(
            ProtocolTransport {
                media: None,
                client: &client,
                limiter: &limiter,
                usage: &usage,
            },
            &provider,
            &model,
            options,
            &input,
            QoSClass::Realtime,
            CancellationToken::new(),
        )
        .await?;
        for expected in [
            "真的吗？！？”）\n",
            "\x60\x60\x60rust\nlet x = 3.14;\nprintln!(\"完成！\");\n\x60\x60\x60\n",
            "数值是 3.14.",
            " 再见。\n",
        ] {
            assert_eq!(
                stream.next().await?.ok_or("missing segment")?.text,
                expected
            );
        }
        let first = stream
            .next()
            .await?
            .ok_or("missing first fenced fragment")?
            .text;
        let second = stream
            .next()
            .await?
            .ok_or("missing remaining fenced fragment")?
            .text;
        assert!(first.len() <= MAX_SEGMENT_BYTES && second.len() <= MAX_SEGMENT_BYTES);
        assert_eq!(first + &second, long_code);
        assert_eq!(
            stream.next().await?.ok_or("missing final segment")?.text,
            "末句…"
        );
        assert!(stream.next().await?.is_none());
        let _: Value = serde_json::from_str(&request.await??.body)?;
        Ok(())
    }
}

#[cfg(test)]
pub(crate) mod test_http {
    use std::{
        io::{self, BufRead, BufReader, Read, Write},
        net::{TcpListener, TcpStream},
        time::{Duration, Instant},
    };

    use tokio::task::JoinHandle;

    pub(crate) struct RecordedRequest {
        pub(crate) request_line: String,
        pub(crate) headers: String,
        pub(crate) body: String,
    }

    pub(crate) fn spawn(
        respond: impl FnOnce(&mut TcpStream) -> io::Result<()> + Send + 'static,
    ) -> io::Result<(String, JoinHandle<io::Result<RecordedRequest>>)> {
        spawn_listener(move |listener| record_request(&listener, respond))
    }

    pub(super) fn sequence(
        first: u16,
        second: u16,
    ) -> io::Result<(String, JoinHandle<io::Result<[RecordedRequest; 2]>>)> {
        spawn_listener(move |listener| {
            let first = record_request(&listener, |stream| write_response(stream, first, ""))?;
            let second = record_request(&listener, |stream| write_response(stream, second, ""))?;
            Ok([first, second])
        })
    }

    fn spawn_listener<T: Send + 'static>(
        serve: impl FnOnce(TcpListener) -> io::Result<T> + Send + 'static,
    ) -> io::Result<(String, JoinHandle<io::Result<T>>)> {
        let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))?;
        let endpoint = format!("http://{}", listener.local_addr()?);
        listener.set_nonblocking(true)?;
        Ok((
            endpoint,
            tokio::task::spawn_blocking(move || serve(listener)),
        ))
    }

    fn record_request(
        listener: &TcpListener,
        respond: impl FnOnce(&mut TcpStream) -> io::Result<()>,
    ) -> io::Result<RecordedRequest> {
        let start = Instant::now();
        let stream = loop {
            match listener.accept() {
                Ok((stream, _)) => break stream,
                Err(error)
                    if error.kind() == io::ErrorKind::WouldBlock
                        && start.elapsed() < Duration::from_secs(5) =>
                {
                    std::thread::sleep(Duration::from_millis(2));
                }
                Err(error) => return Err(error),
            }
        };
        stream.set_nonblocking(false)?;
        stream.set_read_timeout(Some(Duration::from_secs(5)))?;
        stream.set_write_timeout(Some(Duration::from_secs(5)))?;
        let mut stream = BufReader::new(stream);
        let mut request_line = String::new();
        stream.read_line(&mut request_line)?;
        let mut headers = String::new();
        let mut len = 0;
        loop {
            let mut line = String::new();
            if stream.read_line(&mut line)? == 0 || line == "\r\n" {
                break;
            }
            if let Some((name, value)) = line.split_once(':') {
                if name.eq_ignore_ascii_case("content-length") {
                    len = value.trim().parse::<usize>().map_err(io::Error::other)?;
                }
            }
            headers.push_str(&line);
        }
        let mut body = vec![0; len];
        stream.read_exact(&mut body)?;
        respond(stream.get_mut())?;
        Ok(RecordedRequest {
            request_line,
            headers,
            body: String::from_utf8(body).map_err(io::Error::other)?,
        })
    }

    /// Serve one scripted `(status, body)` response per incoming request, in order.
    pub(crate) fn script(
        responses: Vec<(u16, String)>,
    ) -> io::Result<(String, JoinHandle<io::Result<Vec<RecordedRequest>>>)> {
        spawn_listener(move |listener| {
            let mut seen = Vec::new();
            for (code, body) in responses {
                seen.push(record_request(&listener, |stream| {
                    write_response(stream, code, &body)
                })?);
            }
            Ok(seen)
        })
    }

    pub(crate) fn json(
        body: &'static str,
    ) -> io::Result<(String, JoinHandle<io::Result<RecordedRequest>>)> {
        spawn(move |stream| {
            write!(
                stream,
                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                body.len(), body
            )
        })
    }

    pub(crate) fn status(
        code: u16,
        body: &'static str,
    ) -> io::Result<(String, JoinHandle<io::Result<RecordedRequest>>)> {
        spawn(move |stream| write_response(stream, code, body))
    }

    fn write_response(stream: &mut TcpStream, code: u16, body: &str) -> io::Result<()> {
        write!(
            stream,
            "HTTP/1.1 {code} Test\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
            body.len()
        )
    }

    pub(crate) fn start_sse(stream: &mut TcpStream) -> io::Result<()> {
        stream.write_all(b"HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ntransfer-encoding: chunked\r\nconnection: close\r\n\r\n")
    }

    // A successful consumer can close as soon as the terminal SSE event is
    // decoded. Do not leave the end of its chunk and the HTTP terminator for
    // separate writes after the peer has already received the event.
    pub(crate) fn finish_sse(stream: &mut TcpStream, data: &[u8]) -> io::Result<()> {
        let mut frame = format!("{:x}\r\n", data.len()).into_bytes();
        frame.extend_from_slice(data);
        frame.extend_from_slice(b"\r\n0\r\n\r\n");
        stream.write_all(&frame)
    }

    pub(crate) fn sse_chunk(stream: &mut TcpStream, data: &[u8]) -> io::Result<()> {
        write!(stream, "{:x}\r\n", data.len())?;
        stream.write_all(data)?;
        stream.write_all(b"\r\n")
    }
}

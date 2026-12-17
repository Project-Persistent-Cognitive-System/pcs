//! Exercise protocol dispatch, metering and cancellation through ModelRouter.

use std::{
    io::{self, Read},
    time::Duration,
};

use pcs_core::{
    bus::{ControlEvent, MetabolicUsage, ReliableControlBus, TelemetryBroadcast, TelemetryEvent},
    error::PcsError,
    ports::{EmbeddingPort, GeneratorInput, GeneratorPort, JudgePort},
    schema::{
        ActionDescriptor, EmbeddingConfig, EmbeddingProvider, Gear, GeneratorConfig,
        GeneratorTiers, JudgeInput, ModelTaskRole, PersonaManifest, QoSClass, RuntimeConfig,
        SystemOneProvider, SystemTwoConfig,
    },
    security::IntegrityLevel,
};
use reqwest::Client;
use serde_json::Value;
use tokio_util::sync::CancellationToken;

use crate::{
    mock_drivers::DeterministicMockSuite,
    model_router::{ModelRouter, OfflineFallbacks},
    protocols::{
        jev::{prefix, questions, JevEphemeralTail, JevOrderedState, JevRequest},
        test_http, validate_vector, UsageReporter,
    },
    qos_limiter::TieredQoSLimiter,
};

type TestError = Box<dyn std::error::Error>;

fn legacy_config(base: &str) -> Result<RuntimeConfig, TestError> {
    let mut config: RuntimeConfig = toml::from_str(include_str!("../../../config/runtime.toml"))?;
    config.models_file = None;
    let missing_key = format!("PCS_TEST_MISSING_{}", uuid::Uuid::new_v4().simple());
    config.system_one.provider = SystemOneProvider::TypesafeJev;
    config.system_one.endpoint = format!("{base}/v1/systemone");
    config.system_one.api_key_env = missing_key.clone();
    config.system_one.model = "jev-test".into();
    let tier = |name: &str| GeneratorConfig {
        endpoint: format!("{base}/v1/"),
        api_key_env: missing_key.clone(),
        model: format!("model-{name}"),
    };
    config.system_two = Some(SystemTwoConfig {
        tiers: GeneratorTiers {
            deliberative: tier("deliberative"),
            expressive: tier("expressive"),
            fast_utility: tier("fast"),
        },
    });
    config.embedding = Some(EmbeddingConfig {
        provider: EmbeddingProvider::OpenaiCompat,
        endpoint: format!("{base}/v1"),
        api_key_env: missing_key,
        model: "test-vector".into(),
        dimension: 2,
    });
    Ok(config)
}

fn router(
    config: &RuntimeConfig,
    limiter: TieredQoSLimiter,
    usage: UsageReporter,
) -> Result<ModelRouter, TestError> {
    let local = DeterministicMockSuite::with_limiter(2, limiter.clone())?;
    Ok(ModelRouter::from_config(
        Client::builder().no_proxy().build()?,
        config,
        limiter,
        usage,
        false,
        OfflineFallbacks {
            judge: local.judge,
            generator: local.generator,
            embedder: local.embedder,
        },
    )?)
}

fn loopback_config(base: &str) -> Result<RuntimeConfig, TestError> {
    let mut config = legacy_config(base)?;
    // Exercise the compatibility mapping. Only the test server's auth differs.
    config.model_routing = config.effective_model_routing();
    for provider in &mut config.model_routing.providers {
        provider.auth_required = Some(false);
    }
    Ok(config)
}

fn loopback(
    base: &str,
    limiter: TieredQoSLimiter,
    usage: UsageReporter,
) -> Result<ModelRouter, TestError> {
    router(&loopback_config(base)?, limiter, usage)
}

#[tokio::test]
async fn completion_routes_to_the_chosen_tier_and_emits_the_actual_usage() -> Result<(), TestError>
{
    let (endpoint, request) = test_http::json(
        r#"{"choices":[{"index":0,"message":{"content":"hi"}}],"usage":{"total_tokens":41}}"#,
    )?;
    let bus = ReliableControlBus::new(TelemetryBroadcast::new());
    let mailbox = bus.subscribe("usage")?;
    let driver = loopback(
        &endpoint,
        TieredQoSLimiter::new(1, 1, Duration::from_millis(80))?,
        UsageReporter::with_origin(bus, IntegrityLevel::PrincipalVerified),
    )?;
    let result = driver
        .generate(
            &GeneratorInput {
                attachments: &[],
                task: ModelTaskRole::MemoryCompactor,
                prompt: "prompt",
                segments: None,
                response_schema: None,
            },
            QoSClass::Realtime,
            CancellationToken::new(),
        )
        .await?;
    assert_eq!((result.text.as_str(), result.usage_tokens), ("hi", 41));
    let request = request.await??;
    let body: Value = serde_json::from_str(&request.body)?;
    assert!(request
        .request_line
        .starts_with("POST /v1/chat/completions "));
    assert_eq!(body["model"], "model-fast");
    let usage = driver.usage_snapshot();
    assert_eq!(
        (
            usage.total_calls,
            usage.by_kind["llm"].tokens,
            usage.trusted_tokens
        ),
        (1, 41, 41)
    );
    assert_eq!(body["messages"][0]["content"], "prompt");
    assert_eq!(body["stream"], false);
    assert!(body.get("stream_options").is_none());
    assert!(matches!(
        mailbox.try_recv().as_deref(),
        Some(ControlEvent::MetabolicUsage(MetabolicUsage {
            trusted_cost: 41,
            external_cost: 0
        }))
    ));
    assert!(mailbox.try_recv().is_none());
    Ok(())
}

#[tokio::test]
async fn failed_openai_outputs_preserve_reported_usage_exactly_once() -> Result<(), TestError> {
    for (preset, body, expected) in [
        (
            "openai",
            r#"{"choices":[],"usage":{"total_tokens":17}}"#,
            Some(17),
        ),
        (
            "openai_responses",
            r#"{"output":[],"usage":{"total_tokens":19}}"#,
            Some(19),
        ),
        ("openai", r#"{"usage":{"total_tokens":23}}"#, Some(23)),
        ("openai", r#"{"choices":[]}"#, None),
        ("openai", r#"{"choices":[],"usage":[17]}"#, None),
    ] {
        let (base, request) = test_http::json(body)?;
        let mut config = loopback_config(&base)?;
        let provider = config
            .model_routing
            .providers
            .iter_mut()
            .find(|p| p.id == "legacy_fast_utility_provider")
            .ok_or("missing compactor")?;
        provider.preset = Some(preset.into());
        let bus = ReliableControlBus::new(TelemetryBroadcast::new());
        let mailbox = bus.subscribe("usage")?;
        let mut traces = bus.telemetry().subscribe();
        let driver = router(
            &config,
            TieredQoSLimiter::new(1, 1, Duration::from_millis(80))?,
            UsageReporter::new(bus),
        )?;
        let result = driver
            .generate(
                &GeneratorInput {
                    attachments: &[],
                    task: ModelTaskRole::MemoryCompactor,
                    prompt: "prompt",
                    segments: None,
                    response_schema: None,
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
        let path = if preset == "openai" {
            "chat/completions"
        } else {
            "responses"
        };
        assert!(request
            .await??
            .request_line
            .starts_with(&format!("POST /v1/{path} ")));
        let usage = driver.usage_snapshot();
        assert_eq!((usage.total_calls, usage.failed_calls), (1, 1));
        assert_eq!(usage.reported_calls, u64::from(expected.is_some()));
        assert_eq!(usage.by_kind["llm"].tokens, expected.unwrap_or_default());
        let receipt = traces.try_recv()?;
        let TelemetryEvent::ModelCallTrace {
            ok: false,
            usage_tokens,
            usage_details,
            ..
        } = receipt.as_ref()
        else {
            return Err("missing failed attempt".into());
        };
        assert_eq!(*usage_tokens, expected);
        assert_eq!(usage_details["total"].as_u64(), expected);
        assert!(traces.try_recv().is_err());
        if let Some(total) = expected {
            assert!(matches!(
                mailbox.try_recv().as_deref(),
                Some(ControlEvent::MetabolicUsage(MetabolicUsage {external_cost, trusted_cost: 0})) if *external_cost == total
            ));
        }
        assert!(mailbox.try_recv().is_none());
    }
    Ok(())
}

#[tokio::test]
async fn sse_decodes_sentences_split_bom_and_reports_exact_final_usage() -> Result<(), TestError> {
    let (endpoint, request) = test_http::spawn(|socket| {
        test_http::start_sse(socket)?;
        test_http::sse_chunk(socket, b"\xef")?;
        test_http::sse_chunk(socket, b"\xbb\xbf")?;
        test_http::sse_chunk(
            socket,
            "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"你好。Second.\"}}]}\r\n\r\n"
                .as_bytes(),
        )?;
        test_http::sse_chunk(
            socket,
            b"data: {\"choices\":[],\"usage\":{\"total_tokens\":73}}\r\n\r\n",
        )?;
        test_http::finish_sse(socket, b"data: [DONE]\r\n\r\n")
    })?;
    let bus = ReliableControlBus::new(TelemetryBroadcast::new());
    let mailbox = bus.subscribe("stream-usage")?;
    let limiter = TieredQoSLimiter::new(1, 1, Duration::from_millis(80))?;
    let driver = loopback(&endpoint, limiter.clone(), UsageReporter::new(bus))?;
    let port: &dyn GeneratorPort = &driver;
    let mut stream = port
        .stream(
            &GeneratorInput {
                attachments: &[],
                task: ModelTaskRole::LanguageSpeaker,
                prompt: "prompt",
                segments: None,
                response_schema: None,
            },
            QoSClass::Background,
            CancellationToken::new(),
        )
        .await?;
    assert_eq!(limiter.available_permits(), 0);
    assert_eq!(
        stream.next().await?.ok_or("no first sentence")?.text,
        "你好。"
    );
    assert_eq!(
        stream.next().await?.ok_or("no final sentence")?.text,
        "Second."
    );
    assert!(stream.next().await?.is_none());
    assert_eq!(limiter.available_permits(), 1);
    let wire: Value = serde_json::from_str(&request.await??.body)?;
    assert_eq!(wire["stream_options"]["include_usage"], true);
    assert_eq!(wire["model"], "model-expressive");
    let usage = driver.usage_snapshot();
    assert_eq!(
        (
            usage.total_calls,
            usage.by_kind["llm"].tokens,
            usage.external_tokens
        ),
        (1, 73, 73)
    );
    assert!(matches!(
        mailbox.try_recv().as_deref(),
        Some(ControlEvent::MetabolicUsage(MetabolicUsage {
            external_cost: 73,
            trusted_cost: 0
        }))
    ));
    assert!(mailbox.try_recv().is_none());
    Ok(())
}

#[tokio::test]
async fn early_drop_cancellation_and_preemption_close_the_actual_http_body() -> Result<(), TestError>
{
    for mode in ["drop", "cancel", "preempt"] {
        // A response is available as soon as its headers arrive. Synchronize
        // the unfinished chunk before closing so a successful early abort
        // cannot race the fixture's writes on Windows.
        let (written, staged) = tokio::sync::oneshot::channel();
        let (endpoint, peer) = test_http::spawn(move |socket| {
            test_http::start_sse(socket)?;
            test_http::sse_chunk(
                socket,
                b"data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"stalled\"}}]}\r\n\r\n",
            )?;
            let _ = written.send(());
            match socket.read(&mut [0_u8; 1]) {
                Ok(0) => Ok(()),
                Err(error)
                    if matches!(
                        error.kind(),
                        io::ErrorKind::ConnectionReset | io::ErrorKind::ConnectionAborted
                    ) =>
                {
                    Ok(())
                }
                Err(error) => Err(error),
                Ok(_) => Err(io::Error::other(
                    "peer wrote instead of closing the unfinished response",
                )),
            }
        })?;
        let bus = ReliableControlBus::new(TelemetryBroadcast::new());
        let mailbox = bus.subscribe("interrupted-usage")?;
        let limiter = TieredQoSLimiter::new(1, 1, Duration::from_millis(80))?;
        let driver = loopback(&endpoint, limiter.clone(), UsageReporter::new(bus))?;
        let cancel = CancellationToken::new();
        let mut stream = driver
            .stream(
                &GeneratorInput {
                    attachments: &[],
                    task: ModelTaskRole::LanguageSpeaker,
                    prompt: "",
                    segments: None,
                    response_schema: None,
                },
                QoSClass::Background,
                cancel.clone(),
            )
            .await?;
        assert_eq!(limiter.available_permits(), 0);
        tokio::time::timeout(Duration::from_secs(2), staged).await??;
        if mode == "drop" {
            drop(stream);
            assert_eq!(limiter.available_permits(), 1);
        } else {
            if mode == "cancel" {
                cancel.cancel();
            }
            let foreground = tokio::time::timeout(
                Duration::from_secs(2),
                limiter.acquire(QoSClass::Realtime, &CancellationToken::new()),
            )
            .await??;
            assert!(matches!(stream.next().await, Err(PcsError::Cancelled(_))));
            assert_eq!(limiter.available_permits(), 0);
            drop(foreground);
        }
        peer.await??;
        let usage = driver.usage_snapshot();
        assert_eq!(
            (usage.total_calls, usage.failed_calls, usage.reported_calls),
            (1, 1, 0)
        );
        assert_eq!(limiter.available_permits(), 1);
        assert!(mailbox.try_recv().is_none());
    }
    Ok(())
}

#[test]
fn wrong_dimension_and_nonfinite_vectors_are_non_retriable() {
    for vector in [vec![1.0], vec![0.0, f32::INFINITY]] {
        assert!(matches!(
            validate_vector(vector, 2),
            Err(PcsError::Inference {
                retriable: false,
                ..
            })
        ));
    }
    assert!(matches!(validate_vector(vec![1.0, 2.0], 2), Ok(result) if result == [1.0, 2.0]));
}

#[tokio::test]
async fn actual_mismatched_embedding_response_fails_and_records_billable_usage(
) -> Result<(), TestError> {
    let (endpoint, request) =
        test_http::json(r#"{"data":[{"index":0,"embedding":[0.1]}],"usage":{"total_tokens":19}}"#)?;
    let bus = ReliableControlBus::new(TelemetryBroadcast::new());
    let mailbox = bus.subscribe("embedding-usage")?;
    let limiter = TieredQoSLimiter::new(1, 1, Duration::from_millis(80))?;
    let driver = loopback(&endpoint, limiter.clone(), UsageReporter::new(bus))?;
    let result = driver
        .embed("test", QoSClass::Background, CancellationToken::new())
        .await;
    assert!(matches!(
        result,
        Err(PcsError::Inference {
            retriable: false,
            ..
        })
    ));
    let request = request.await??;
    assert!(request.request_line.starts_with("POST /v1/embeddings "));
    assert!(request.body.contains("\"input\":\"test\""));
    assert_eq!(limiter.available_permits(), 1);
    let usage = driver.usage_snapshot();
    assert_eq!(
        (
            usage.total_calls,
            usage.failed_calls,
            usage.by_kind["embedding"].tokens
        ),
        (1, 1, 19)
    );
    assert!(matches!(
        mailbox.try_recv().as_deref(),
        Some(ControlEvent::MetabolicUsage(MetabolicUsage {
            external_cost: 19,
            trusted_cost: 0
        }))
    ));
    Ok(())
}

#[test]
fn jev_request_keeps_the_stable_prefix_before_the_ephemeral_tail() -> Result<(), TestError> {
    let persona: PersonaManifest =
        toml::from_str(include_str!("../../../config/personas/default.toml"))?;
    let input = JudgeInput {
        assess_reception: false,
        persona: &persona,
        frozen_turns: &[],
        percepts: &[],
        actions: &[],
    };
    let persona = prefix(&input);
    let tail = JevEphemeralTail {
        percepts: &[],
        actions: &[],
    };
    let request = JevRequest {
        assets: Default::default(),
        model: "jev-test",
        state: JevOrderedState {
            persona: &persona,
            frozen_turns: &[],
            ephemeral_tail: &tail,
        },
        questions: questions(&ModelTaskRole::AttentionJudge, &[], input.assess_reception),
    };
    let text = serde_json::to_string(&request)?;
    let ordered = [
        "\"state\":{\"persona\":",
        "\"frozen_turns\":",
        "\"ephemeral_tail\":",
    ]
    .map(|key| text.find(key).ok_or("missing ordered state field"));
    let [prefix, turns, tail] = ordered;
    let turns = turns?;
    assert!(prefix? < turns && turns < tail?);
    Ok(())
}

#[tokio::test]
async fn missing_jev_key_uses_the_local_port_without_network() -> Result<(), TestError> {
    let persona: PersonaManifest =
        toml::from_str(include_str!("../../../config/personas/default.toml"))?;
    let input = JudgeInput {
        assess_reception: true,
        persona: &persona,
        frozen_turns: &[],
        percepts: &[],
        actions: &[],
    };
    let config = legacy_config("http://127.0.0.1:1")?;
    let usage = UsageReporter::new(ReliableControlBus::new(TelemetryBroadcast::new()));
    let limiter = TieredQoSLimiter::new(1, 1, Duration::from_millis(80))?;
    let driver = router(&config, limiter.clone(), usage)?;
    let result = driver
        .evaluate(ModelTaskRole::AttentionJudge, &input, QoSClass::Background)
        .await?;
    assert_eq!(result.gear, Gear::Gear0);
    assert_eq!(result.reception, None);
    assert_eq!(limiter.available_permits(), 1);
    let usage = driver.usage_snapshot();
    assert_eq!((usage.total_calls, usage.by_kind["offline"].calls), (1, 1));
    assert!(usage.by_model.is_empty());
    Ok(())
}

#[tokio::test]
async fn remote_jev_request_preserves_wire_order_and_never_accepts_an_unknown_action(
) -> Result<(), TestError> {
    let (base, request) = test_http::json(
        r#"{
        "answers":{"gear":{"choice":"gear1","confidence":0.98},
            "salience":{"noul":0.91}, "recall":{"noul":0.04},
            "action":{"choice":"outside-action-registry","confidence":0.99}
        },"usage_tokens":7
    }"#,
    )?;
    let driver = loopback(
        &base,
        TieredQoSLimiter::new(1, 1, Duration::from_millis(80))?,
        UsageReporter::new(ReliableControlBus::new(TelemetryBroadcast::new())),
    )?;
    let persona: PersonaManifest =
        toml::from_str(include_str!("../../../config/personas/default.toml"))?;
    let actions = [ActionDescriptor {
        action_id: "speech".into(),
        description: "Speak".into(),
        parameters_schema: serde_json::Value::Null,
        min_integrity: IntegrityLevel::TrustedPeer,
        track_id: None,
    }];
    let input = JudgeInput {
        assess_reception: false,
        persona: &persona,
        frozen_turns: &[],
        percepts: &[],
        actions: &actions,
    };
    let result = driver
        .evaluate(ModelTaskRole::AttentionJudge, &input, QoSClass::Realtime)
        .await?;
    assert_eq!(result.gear, Gear::Gear1);
    assert_eq!(result.action_confidence, 0.0);
    let usage = driver.usage_snapshot();
    assert_eq!((usage.total_calls, usage.by_kind["jev"].tokens), (1, 7));
    assert!(result.preferred_action_id.is_none());
    let request = request.await??;
    assert!(request.request_line.starts_with("POST /v1/systemone "));
    let persona = request
        .body
        .find("\"state\":{\"persona\":")
        .ok_or("missing persona")?;
    let frozen = request
        .body
        .find(",\"frozen_turns\":")
        .ok_or("missing frozen turns")?;
    let tail = request
        .body
        .find(",\"ephemeral_tail\":")
        .ok_or("missing tail")?;
    assert!(persona < frozen && frozen < tail);
    Ok(())
}

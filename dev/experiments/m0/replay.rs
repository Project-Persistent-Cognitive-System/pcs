//! Opt-in experiment. This module is excluded from the application binary.
use super::*;
use pcs_core::{
    bus::{ControlEvent, MetabolicUsage, TelemetryEvent},
    clock::{MonoMs, UnixMs},
    ports::{ToolCallScope, ToolHandler},
};
use std::{
    error::Error,
    sync::atomic::{AtomicU64, Ordering},
    time::Instant,
};
use tokio::sync::broadcast::error::TryRecvError;

type ReplayResult<T> = Result<T, Box<dyn Error>>;

struct ReplayClock {
    time: TokioWallClock,
    epoch: i64,
    next_wake: AtomicU64,
}

impl TimeSource for ReplayClock {
    fn mono_now(&self) -> MonoMs {
        self.time.mono_now()
    }
    fn unix_now(&self) -> UnixMs {
        UnixMs(self.epoch + self.mono_now().0 as i64)
    }
    fn sleep(&self, duration: Duration) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            // Pace the driver, never the service. A checkpoint may still be on the SQLite thread.
            self.next_wake.store(
                self.mono_now().0 + duration.as_millis() as u64,
                Ordering::Relaxed,
            );
            self.time.sleep(duration).await;
        })
    }
}

async fn wait_for(mut condition: impl FnMut() -> bool, message: &str) -> ReplayResult<()> {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !condition() {
        if Instant::now() >= deadline {
            return Err(message.into());
        }
        tokio::task::yield_now().await;
    }
    Ok(())
}

async fn apply_input(app: &AppRuntime, clock: &ReplayClock, input: &Value) -> ReplayResult<()> {
    if input["type"] == "usage" {
        app.control
            .publish(ControlEvent::MetabolicUsage(MetabolicUsage {
                trusted_cost: input["trusted_tokens"]
                    .as_u64()
                    .ok_or("missing token count")?,
                external_cost: 0,
            }))?;
        return Ok(());
    }
    let key = ArenaKey::from(input["arena"].as_str().ok_or("missing arena")?);
    let cap = app
        .replay_host
        .arena_registrar
        .get_active_cap(&key)
        .ok_or("inactive arena")?;
    let label = SecurityLabel {
        integrity: serde_json::from_value(input["integrity"].clone())?,
        confidentiality: cap.clearance().clone(),
    };
    match input["type"].as_str() {
        Some("message") => {
            app.replay_host.percept_router.route(
                &cap,
                Percept {
                    attachments: Vec::new(),
                    percept_id: uuid::Uuid::now_v7(),
                    sender_anchor: None,
                    origin_class: PerceptOriginClass::External,
                    label,
                    content: input["text"].as_str().ok_or("missing text")?.to_owned(),
                    mono_ts: clock.mono_now(),
                    unix_ts: clock.unix_now(),
                },
            )?;
        }
        Some("note") => {
            let due = clock.epoch + input["due_s"].as_i64().ok_or("missing due time")? * 1000;
            app.notebook
                .invoke(
                    json!({"operation":"add","title":input["title"],
                "body":"按约跟进","due_unix_ms":due}),
                    ToolCallScope {
                        arena_key: key,
                        caller_label: label,
                        target_clearance: cap.clearance().clone(),
                        cancel_token: CancellationToken::new(),
                    },
                )
                .await?;
        }
        _ => return Err("unknown input".into()),
    }
    Ok(())
}

struct Observation {
    receiver: tokio::sync::broadcast::Receiver<Arc<TelemetryEvent>>,
    events: Vec<Value>,
    segments: Vec<String>,
}

impl Observation {
    fn collect(&mut self, world: &WorldState, epoch: i64, now: u64) -> ReplayResult<()> {
        loop {
            let event = match self.receiver.try_recv() {
                Ok(event) => event,
                Err(TryRecvError::Empty | TryRecvError::Closed) => break,
                Err(error) => return Err(error.into()),
            };
            // Keep only decision/receipt records. The production lossy ring never waits for us.
            let mut record = match event.as_ref() {
                TelemetryEvent::PerceptStamped {
                    arena_key,
                    arena_seq,
                    origin_class,
                    integrity,
                    confidentiality,
                } => {
                    let contexts = world.contexts.load();
                    let turn = contexts
                        .get(arena_key)
                        .and_then(|c| c.frozen_turns.iter().find(|t| t.arena_seq == *arena_seq))
                        .ok_or("missing stamped turn")?;
                    let state = world.mind.load();
                    json!({"kind":"stimulus","arena":arena_key,"seq":arena_seq,"origin":origin_class,
                        "integrity":integrity,"scope":confidentiality,"content":turn.content,
                        "roots":state.root_drives,"modulators":state.modulators,
                        "stimulus_ms":turn.unix_ts.0 - epoch})
                }
                TelemetryEvent::AttentionAssessed {
                    arena_key,
                    trigger_seq,
                    gear,
                    passed,
                    salience,
                    ..
                } => {
                    json!({"kind":"attention","arena":arena_key,"seq":trigger_seq,"gear":gear,"passed":passed,"salience":salience})
                }
                TelemetryEvent::ConsciousWaveBroadcast {
                    arena_key,
                    trigger_seq,
                    wave_id,
                    action_ids,
                    gear,
                    ..
                } => {
                    json!({"kind":"wave","arena":arena_key,"seq":trigger_seq,"wave":wave_id,"actions":action_ids,"gear":gear})
                }
                TelemetryEvent::TaskStateChanged {
                    arena_key,
                    action_id,
                    wave_id,
                    task_id,
                    phase,
                    ..
                } => {
                    json!({"kind":"task","arena":arena_key,"wave":wave_id,"task":task_id,"action":action_id,"phase":phase})
                }
                TelemetryEvent::OutcomeVerified {
                    arena_key,
                    wave_id,
                    task_id,
                    succeeded,
                    interrupted,
                    delivered_chars,
                    ..
                } => json!({"kind":"outcome","arena":arena_key,"wave":wave_id,"task":task_id,
                        "succeeded":succeeded,"interrupted":interrupted,"chars":delivered_chars}),
                TelemetryEvent::SpeechSegmentDelivered {
                    arena_key,
                    task_id,
                    segment_index,
                    text,
                    ..
                } => {
                    self.segments.push(text.clone());
                    json!({"kind":"delivery","arena":arena_key,"task":task_id,"segment":segment_index,"text":text})
                }
                TelemetryEvent::SubscriberOverloaded { subscriber, .. } => {
                    return Err(format!("overloaded {subscriber}").into())
                }
                _ => continue,
            };
            record["observed_ms"] = now.into();
            self.events.push(record);
        }
        Ok(())
    }
}

async fn run_scenario(scene: &Value, epoch: i64) -> ReplayResult<Value> {
    let dir = tempfile::tempdir()?;
    let config = dir.path().join("config");
    initialize_config(&config)?;
    // A fixed absolute epoch and explicit zone make the daily phase host-independent.
    let persona = config.join("personas/default.toml");
    let data = std::fs::read_to_string(&persona)?;
    std::fs::write(
        &persona,
        data.replace(
            "[dynamics_prior.motivation]",
            "[dynamics_prior.motivation]\nutc_offset_minutes = 480",
        ),
    )?;
    let path = config.join("runtime.toml");
    let runtime = std::fs::read_to_string(&path)?;
    std::fs::write(&path, runtime.replace("enabled = true", "enabled = false"))?;
    let project = ProjectConfig::load(&config).await?;
    assert!(!project.snapshot.config.control_plane.enabled);
    let prior = project.snapshot.persona.dynamics_prior.clone();
    let (_keep_input, lines) = mpsc::channel(1);
    let (delivered, mut output) = mpsc::unbounded_channel();
    let clock = Arc::new(ReplayClock {
        time: TokioWallClock::new(),
        epoch,
        next_wake: AtomicU64::new(0),
    });
    let app = start_runtime_on_clock(
        project,
        true,
        Input::Scripted { lines, delivered },
        None,
        None,
        false,
        clock.clone(),
    )
    .await?;
    let mut obs = Observation {
        receiver: app.control.telemetry().subscribe(),
        events: Vec::new(),
        segments: Vec::new(),
    };
    wait_for(
        || clock.next_wake.load(Ordering::Relaxed) == 1000,
        "mind did not start at origin",
    )
    .await?;
    let duration_ms = scene["duration_s"].as_u64().ok_or("missing duration")? * 1000;
    let inputs = scene["inputs"].as_array().ok_or("missing inputs")?;
    let mut samples = Vec::new();
    let mut stalled = app.control.telemetry().subscribe();
    let world = app.world.clone();
    let mut sample = |ms: u64| {
        let state = app.world.mind.load();
        samples.push(json!({"ms":ms,"roots":state.root_drives,"modulators":state.modulators}));
    };
    sample(0);
    // Exclude new triggers after the horizon from analysis, but allow their predecessors to finish.
    let end = duration_ms + 3000;
    while clock.mono_now().0 < end {
        tokio::time::advance(Duration::from_millis(50)).await;
        let now = clock.mono_now().0;
        if now % 1000 == 0 {
            wait_for(
                || clock.next_wake.load(Ordering::Relaxed) > now,
                "mind tick did not rearm",
            )
            .await?;
            for input in inputs
                .iter()
                .filter(|i| i["at_s"].as_u64() == Some(now / 1000))
            {
                apply_input(&app, &clock, input).await?;
            }
            if now % 60000 == 0 || scene["id"] != "silence_6h" || now == end {
                sample(now);
            }
        }
        // SQLite uses native workers. Fixed pacing is independent of observed events and treatment.
        let until = Instant::now() + Duration::from_micros(60);
        while Instant::now() < until {
            tokio::task::yield_now().await;
        }
        obs.collect(&world, epoch, now)?;
    }
    let observer_lagged = matches!(stalled.try_recv(), Err(TryRecvError::Lagged(_)));
    if scene["id"] == "silence_6h" {
        assert!(
            observer_lagged,
            "stalled observer did not exercise ring overflow"
        );
    }
    app.shutdown().await?;
    obs.collect(&world, epoch, end)?;
    let mut physical = Vec::new();
    while let Ok(segment) = output.try_recv() {
        physical.push(segment);
    }
    assert_eq!(
        physical, obs.segments,
        "telemetry and physical output diverged"
    );
    Ok(
        json!({"id":scene["id"],"prior":prior,"events":obs.events,"samples":samples,"physical_segments":physical.len(),"stalled_observer_lagged":observer_lagged}),
    )
}

#[tokio::test(start_paused = true)]
#[ignore = "M0 replay: use experiments/m0/run.py"]
async fn replay_matrix() -> ReplayResult<()> {
    // A runnable driver prevents Tokio's test runtime from auto-jumping while SQLite uses OS threads.
    let keep_time = tokio::spawn(async {
        loop {
            tokio::task::yield_now().await;
        }
    });
    let spec: Value = serde_json::from_str(include_str!("scenarios.json"))?;
    let mut runs = Vec::new();
    for scene in spec["scenarios"].as_array().ok_or("missing scenarios")? {
        runs.push(
            run_scenario(
                scene,
                spec["epoch_unix_ms"].as_i64().ok_or("missing epoch")?,
            )
            .await?,
        );
    }
    keep_time.abort();
    let path =
        std::env::var_os("PCS_M0_TRACE").ok_or("PCS_M0_TRACE must name a new output file")?;
    serde_json::to_writer(
        std::fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(path)?,
        &runs,
    )?;
    Ok(())
}

//! Local host for simulated public, group and principal-private arenas.

use std::{
    io::{self, BufRead, Write},
    sync::Arc,
};

use pcs_core::{
    clock::TimeSource,
    error::{AccessError, PcsError},
    future::BoxFuture,
    ports::{AdapterHostContext, EffectorPort, WorldAdapter},
    schema::{
        ArenaTrackView, Percept, PerceptOriginClass, PerformativeSegment, SegmentAck,
        StampedPercept, TrackId,
    },
    security::{
        ArenaCap, ArenaKey, ArenaVerifier, ConfidentialityScope, IntegrityLevel, SecurityLabel,
    },
};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

pub const ARENAS: [&str; 3] = ["public", "group", "private"];
pub const SPEECH_TRACK: &str = "speech";

type Output = dyn Fn(&ArenaKey, &PerformativeSegment) -> io::Result<()> + Send + Sync;

pub struct CliWorldAdapter {
    verifier: ArenaVerifier,
    clock: Arc<dyn TimeSource>,
    output: Arc<Output>,
}

impl CliWorldAdapter {
    pub fn new(verifier: ArenaVerifier, clock: Arc<dyn TimeSource>) -> Self {
        Self::with_output(verifier, clock, |arena, segment| {
            let mut terminal = io::stdout().lock();
            writeln!(terminal, "[{arena}] {}", segment.text)?;
            terminal.flush()
        })
    }

    pub fn with_output(
        verifier: ArenaVerifier,
        clock: Arc<dyn TimeSource>,
        output: impl Fn(&ArenaKey, &PerformativeSegment) -> io::Result<()> + Send + Sync + 'static,
    ) -> Self {
        Self {
            verifier,
            clock,
            output: Arc::new(output),
        }
    }

    pub fn open_arenas(&self, host: &AdapterHostContext) -> Result<Vec<ArenaTrackView>, PcsError> {
        ARENAS
            .into_iter()
            .map(|name| {
                let key = ArenaKey::from(name);
                let clearance = match name {
                    "private" => ConfidentialityScope::PrincipalPrivate,
                    "group" => ConfidentialityScope::ArenaScoped(key.clone()),
                    _ => ConfidentialityScope::Public,
                };
                let cap = match host.arena_registrar.get_active_cap(&key) {
                    Some(cap) if cap.clearance() == &clearance => cap,
                    Some(_) => {
                        return Err(PcsError::Config(format!(
                            "CLI arena {key} already has a different clearance"
                        )))
                    }
                    None => host
                        .arena_registrar
                        .mint_or_rotate(key.clone(), clearance.clone())?,
                };
                self.verifier.verify(&cap)?;
                Ok(ArenaTrackView {
                    arena_key: key,
                    clearance,
                    tracks: Arc::from([SPEECH_TRACK.into()]),
                })
            })
            .collect()
    }

    fn active_cap(&self, host: &AdapterHostContext, arena: &str) -> Result<ArenaCap, PcsError> {
        if !ARENAS.contains(&arena) {
            return Err(AccessError::TargetNotFound(arena.into()).into());
        }
        let cap = host
            .arena_registrar
            .get_active_cap(&ArenaKey::from(arena))
            .ok_or_else(|| AccessError::TargetNotFound(arena.into()))?;
        self.verifier.verify(&cap)?;
        Ok(cap)
    }

    pub fn submit(
        &self,
        host: &AdapterHostContext,
        arena: &str,
        content: &str,
    ) -> Result<Arc<StampedPercept>, PcsError> {
        let cap = self.active_cap(host, arena)?;
        host.percept_router.route(
            &cap,
            Percept {
                attachments: Vec::new(),
                percept_id: Uuid::now_v7(),
                sender_anchor: Some("cli:principal".into()),
                origin_class: PerceptOriginClass::External,
                label: SecurityLabel {
                    integrity: IntegrityLevel::PrincipalVerified,
                    confidentiality: cap.clearance().clone(),
                },
                content: content.into(),
                mono_ts: self.clock.mono_now(),
                unix_ts: self.clock.unix_now(),
            },
        )
    }

    pub async fn run_lines(
        &self,
        host: AdapterHostContext,
        mut lines: mpsc::Receiver<String>,
        shutdown: CancellationToken,
    ) -> Result<(), PcsError> {
        self.open_arenas(&host)?;
        let mut arena = String::from("public");
        loop {
            let line = tokio::select! {
                biased;
                () = shutdown.cancelled() => break,
                line = lines.recv() => line,
            };
            let Some(line) = line else {
                break;
            };
            let line = line.trim();
            let result = match line {
                "" => continue,
                ":quit" => break,
                ":help" => {
                    tracing::info!(
                        "Commands: :arena public|group|private, :interrupt [track], :quit"
                    );
                    continue;
                }
                _ if line.starts_with(":arena ") => {
                    let name = line[7..].trim();
                    self.active_cap(&host, name).map(|_| {
                        arena.clear();
                        arena.push_str(name);
                        tracing::info!(%arena, "arena selected");
                    })
                }
                ":interrupt" => self.interrupt(&host, &arena, SPEECH_TRACK),
                _ if line.starts_with(":interrupt ") => {
                    self.interrupt(&host, &arena, line[11..].trim())
                }
                _ if line.starts_with(':') => {
                    Err(PcsError::Config("unknown command; enter :help".into()))
                }
                _ => self.submit(&host, &arena, line).map(|_| ()),
            };
            if let Err(error) = result {
                tracing::warn!(%error, "CLI command rejected");
            }
        }
        Ok(())
    }

    fn interrupt(
        &self,
        host: &AdapterHostContext,
        arena: &str,
        track: &str,
    ) -> Result<(), PcsError> {
        let cap = self.active_cap(host, arena)?;
        host.track_interrupts.interrupt(
            &cap,
            &TrackId::from(track),
            IntegrityLevel::PrincipalVerified,
        )
    }
}

impl WorldAdapter for CliWorldAdapter {
    fn adapter_id(&self) -> &str {
        "cli"
    }

    fn run(
        &self,
        host: AdapterHostContext,
        shutdown: CancellationToken,
    ) -> BoxFuture<'_, Result<(), PcsError>> {
        Box::pin(async move {
            let (input, lines) = mpsc::channel(32);
            // Unlike Tokio's blocking stdin helper, this thread does not prevent
            // the runtime from exiting when cancellation arrives during a read.
            std::thread::Builder::new()
                .name("pcs-cli-stdin".into())
                .spawn(move || {
                    for line in io::stdin().lock().lines() {
                        match line {
                            Ok(line) => {
                                if input.blocking_send(line).is_err() {
                                    break;
                                }
                            }
                            Err(error) => {
                                tracing::warn!(%error, "terminal input closed");
                                break;
                            }
                        }
                    }
                })
                .map_err(|error| PcsError::Config(format!("start CLI input: {error}")))?;
            self.run_lines(host, lines, shutdown).await
        })
    }
}

impl EffectorPort for CliWorldAdapter {
    fn deliver_segment<'a>(
        &'a self,
        cap: &'a ArenaCap,
        track: &'a TrackId,
        segment: PerformativeSegment,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<SegmentAck, PcsError>> {
        Box::pin(async move {
            self.verifier.verify(cap)?;
            if !ARENAS.contains(&cap.key().as_ref()) || track.as_ref() != SPEECH_TRACK {
                return Err(AccessError::TargetNotFound(track.to_string()).into());
            }
            let cap = cap.clone();
            let verifier = self.verifier.clone();
            let output = self.output.clone();
            let clock = self.clock.clone();
            tokio::task::spawn_blocking(move || {
                verifier.verify(&cap)?;
                if cancel.is_cancelled() {
                    return Err(PcsError::Cancelled("CLI output cancelled".into()));
                }
                output(cap.key(), &segment)
                    .map_err(|error| PcsError::Cancelled(format!("CLI output failed: {error}")))?;
                Ok(SegmentAck {
                    delivered: true,
                    delivered_mono_ts: clock.mono_now(),
                })
            })
            .await
            .map_err(|error| PcsError::Cancelled(format!("CLI output worker: {error}")))?
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pcs_core::{
        bus::{PerceptRouter, TrackInterruptRegistry},
        clock::TokioWallClock,
        security::create_arena_registry,
    };
    use std::num::NonZeroUsize;

    #[tokio::test]
    async fn terminal_switches_arenas_and_rechecks_the_capability_on_each_output(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (registrar, verifier) = create_arena_registry();
        let host = AdapterHostContext {
            arena_registrar: registrar,
            percept_router: PerceptRouter::new(verifier.clone(), NonZeroUsize::MIN, |_| {}),
            track_interrupts: TrackInterruptRegistry::new(verifier.clone()),
        };
        let (delivered, mut received) = mpsc::unbounded_channel();
        let adapter = CliWorldAdapter::with_output(
            verifier,
            Arc::new(TokioWallClock::new()),
            move |key, segment| {
                delivered
                    .send((key.clone(), segment.text.clone()))
                    .map_err(io::Error::other)
            },
        );
        assert_eq!(adapter.open_arenas(&host)?.len(), 3);
        let private = host
            .arena_registrar
            .get_active_cap(&ArenaKey::from("private"))
            .ok_or("missing private arena")?;
        let track = TrackId::from(SPEECH_TRACK);
        let action = CancellationToken::new();
        let _registration = host.track_interrupts.register(
            &private,
            track.clone(),
            IntegrityLevel::PrincipalVerified,
            action.clone(),
        )?;
        let (send, lines) = mpsc::channel(5);
        for line in [
            "hello public",
            ":arena private",
            "hello private",
            ":interrupt",
            ":quit",
        ] {
            send.send(line.into()).await?;
        }
        adapter
            .run_lines(host.clone(), lines, CancellationToken::new())
            .await?;
        assert!(action.is_cancelled());
        let public = host
            .percept_router
            .drain_attention(&ArenaKey::from("public"));
        let private_events = host.percept_router.drain_attention(private.key());
        assert_eq!(
            public[0].latest.label.confidentiality,
            ConfidentialityScope::Public
        );
        assert_eq!(
            private_events[0].latest.label.confidentiality,
            ConfidentialityScope::PrincipalPrivate
        );
        let segment = PerformativeSegment {
            text: "grounded".into(),
            affect_tag: None,
        };
        assert!(
            adapter
                .deliver_segment(&private, &track, segment.clone(), CancellationToken::new())
                .await?
                .delivered
        );
        assert_eq!(
            received.try_recv()?,
            (private.key().clone(), "grounded".into())
        );
        host.arena_registrar.mint_or_rotate(
            private.key().clone(),
            ConfidentialityScope::PrincipalPrivate,
        )?;
        assert!(matches!(
            adapter
                .deliver_segment(&private, &track, segment, CancellationToken::new())
                .await,
            Err(PcsError::Security(_))
        ));
        assert!(received.try_recv().is_err());
        Ok(())
    }
}

//! Offline adapters with FIFO scripts and deterministic defaults.

use std::{
    collections::VecDeque,
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};

use pcs_core::{
    error::PcsError,
    future::BoxFuture,
    ports::{
        EmbeddingPort, GenerationOutput, GeneratorInput, GeneratorPort, JudgePort, SegmentSource,
        SegmentStream,
    },
    schema::{JudgeInput, JudgeVerdict, ModelTaskRole, PerformativeSegment, QoSClass},
};
use tokio_util::sync::CancellationToken;

use crate::{
    jev_driver::FallbackFastJudgeDriver,
    protocols::{inference, run_request, validate_vector, ResponseLease},
    qos_limiter::TieredQoSLimiter,
};

struct Script<T>(Mutex<VecDeque<Result<T, PcsError>>>);

impl<T> Default for Script<T> {
    fn default() -> Self {
        Self(Mutex::new(VecDeque::new()))
    }
}

impl<T> Script<T> {
    fn enqueue(&self, outcome: Result<T, PcsError>) {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push_back(outcome);
    }

    fn take(&self) -> Option<Result<T, PcsError>> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pop_front()
    }
}

#[derive(Default)]
pub struct MockJudge {
    script: Script<JudgeVerdict>,
    default: FallbackFastJudgeDriver,
}

impl MockJudge {
    pub fn enqueue(&self, outcome: Result<JudgeVerdict, PcsError>) {
        self.script.enqueue(outcome);
    }
}

impl JudgePort for MockJudge {
    fn evaluate<'a>(
        &'a self,
        task: ModelTaskRole,
        input: &'a JudgeInput<'a>,
        qos: QoSClass,
    ) -> BoxFuture<'a, Result<JudgeVerdict, PcsError>> {
        Box::pin(async move {
            match self.script.take() {
                Some(result) => result,
                None => self.default.evaluate(task, input, qos).await,
            }
        })
    }
}

#[derive(Debug, Clone)]
pub struct MockCompletion {
    pub segments: Vec<PerformativeSegment>,
    pub delay_per_segment: Duration,
    pub usage_tokens: u64,
}

#[derive(Default)]
pub struct MockGenerator {
    script: Script<MockCompletion>,
    limiter: Option<TieredQoSLimiter>,
}

impl MockGenerator {
    pub fn with_limiter(limiter: TieredQoSLimiter) -> Self {
        Self {
            script: Script::default(),
            limiter: Some(limiter),
        }
    }

    pub fn enqueue(&self, completion: Result<MockCompletion, PcsError>) {
        self.script.enqueue(completion);
    }

    fn next_completion(&self, input: &GeneratorInput<'_>) -> Result<MockCompletion, PcsError> {
        self.script.take().unwrap_or_else(|| {
            let text = if input.response_schema.is_some() {
                "{}"
            } else {
                "我在听。"
            };
            Ok(MockCompletion {
                segments: vec![PerformativeSegment {
                    text: text.into(),
                    affect_tag: None,
                }],
                delay_per_segment: Duration::ZERO,
                usage_tokens: 0,
            })
        })
    }
}

impl GeneratorPort for MockGenerator {
    fn generate<'a>(
        &'a self,
        input: &'a GeneratorInput<'a>,
        qos: QoSClass,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<GenerationOutput, PcsError>> {
        Box::pin(async move {
            let operation = async {
                let completion = self.next_completion(input)?;
                let mut text = String::new();
                for segment in completion.segments {
                    if !completion.delay_per_segment.is_zero() {
                        tokio::time::sleep(completion.delay_per_segment).await;
                    }
                    text.push_str(&segment.text);
                }
                Ok(GenerationOutput {
                    text,
                    usage_tokens: completion.usage_tokens,
                })
            };
            match &self.limiter {
                Some(limiter) => {
                    let permit = limiter.acquire(qos, &cancel).await?;
                    run_request(&permit, &cancel, operation).await
                }
                None => tokio::select! {
                    biased;
                    () = cancel.cancelled() => Err(cancelled()),
                    result = operation => result,
                },
            }
        })
    }

    fn stream<'a>(
        &'a self,
        input: &'a GeneratorInput<'a>,
        qos: QoSClass,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<SegmentStream, PcsError>> {
        Box::pin(async move {
            if cancel.is_cancelled() {
                return Err(cancelled());
            }
            let permit = match &self.limiter {
                Some(limiter) => Some(limiter.acquire(qos, &cancel).await?),
                None => None,
            };
            let completion = self.next_completion(input)?;
            let source = MockSource {
                lease: ResponseLease::new(
                    VecDeque::from(completion.segments),
                    permit,
                    cancel,
                    None,
                ),
                delay: completion.delay_per_segment,
            };
            Ok(Box::new(source) as SegmentStream)
        })
    }
}

fn cancelled() -> PcsError {
    PcsError::Cancelled("mock request cancelled".into())
}

struct MockSource {
    lease: ResponseLease<VecDeque<PerformativeSegment>>,
    delay: Duration,
}

impl SegmentSource for MockSource {
    fn next(&mut self) -> BoxFuture<'_, Result<Option<PerformativeSegment>, PcsError>> {
        Box::pin(async move {
            if self
                .lease
                .apply(|segments| segments.is_empty())?
                .unwrap_or(true)
            {
                self.lease.finish();
                return Ok(None);
            }
            if !self.delay.is_zero() {
                tokio::select! {
                    biased;
                    () = self.lease.closed() => {},
                    () = tokio::time::sleep(self.delay) => {},
                }
            }
            let next = self.lease.apply(|segments| {
                let segment = segments.pop_front();
                (segment, segments.is_empty())
            })?;
            if let Some((segment, last)) = next {
                if last {
                    self.lease.finish();
                }
                return Ok(segment);
            }
            Ok(None)
        })
    }
}

pub struct MockEmbedder {
    dimension: usize,
    script: Script<Vec<f32>>,
}

impl MockEmbedder {
    pub fn new(dimension: usize) -> Result<Self, PcsError> {
        if dimension == 0 {
            return Err(PcsError::Config(
                "mock embedding dimension must be positive".into(),
            ));
        }
        Ok(Self {
            dimension,
            script: Script::default(),
        })
    }

    pub fn enqueue(&self, vector: Result<Vec<f32>, PcsError>) {
        self.script.enqueue(vector);
    }

    fn deterministic_vector(&self, text: &str) -> Result<Vec<f32>, PcsError> {
        let mut state = text.bytes().fold(0xcbf2_9ce4_8422_2325_u64, |hash, byte| {
            (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3)
        });
        let mut result = Vec::new();
        result
            .try_reserve_exact(self.dimension)
            .map_err(|_| inference("cannot allocate mock embedding vector", false))?;
        let scale = 1.0 / (self.dimension as f32).sqrt();
        for _ in 0..self.dimension {
            state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mixed = (state ^ (state >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            let mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            result.push(if (mixed ^ (mixed >> 31)) & 1 == 0 {
                scale
            } else {
                -scale
            });
        }
        Ok(result)
    }
}

impl EmbeddingPort for MockEmbedder {
    fn embed<'a>(
        &'a self,
        text: &'a str,
        _qos: QoSClass,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<Vec<f32>, PcsError>> {
        Box::pin(async move {
            if cancel.is_cancelled() {
                return Err(cancelled());
            }
            match self.script.take() {
                Some(vector) => validate_vector(vector?, self.dimension),
                None => self.deterministic_vector(text),
            }
        })
    }
}

pub struct DeterministicMockSuite {
    pub judge: Arc<MockJudge>,
    pub generator: Arc<MockGenerator>,
    pub embedder: Arc<MockEmbedder>,
}

impl DeterministicMockSuite {
    pub fn new(dimension: usize) -> Result<Self, PcsError> {
        Self::assemble(dimension, MockGenerator::default())
    }

    pub fn with_limiter(dimension: usize, limiter: TieredQoSLimiter) -> Result<Self, PcsError> {
        Self::assemble(dimension, MockGenerator::with_limiter(limiter))
    }

    fn assemble(dimension: usize, generator: MockGenerator) -> Result<Self, PcsError> {
        Ok(Self {
            judge: Arc::new(MockJudge::default()),
            generator: Arc::new(generator),
            embedder: Arc::new(MockEmbedder::new(dimension)?),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn unpolled_slow_mock_stream_releases_the_borrowed_slot_on_preemption(
    ) -> Result<(), PcsError> {
        let limiter = TieredQoSLimiter::new(1, 1, Duration::from_millis(80))?;
        let suite = DeterministicMockSuite::with_limiter(8, limiter.clone())?;
        suite.generator.enqueue(Ok(MockCompletion {
            segments: vec![PerformativeSegment {
                text: "slow".into(),
                affect_tag: None,
            }],
            delay_per_segment: Duration::from_secs(5),
            usage_tokens: 12,
        }));
        let input = GeneratorInput {
            attachments: &[],
            task: ModelTaskRole::LanguageSpeaker,
            prompt: "unused",
            segments: None,
            response_schema: None,
        };
        let mut stream = suite
            .generator
            .stream(&input, QoSClass::Background, CancellationToken::new())
            .await?;
        assert_eq!(limiter.available_permits(), 0);
        let clock = tokio::time::Instant::now();
        let foreground = limiter
            .acquire(QoSClass::Realtime, &CancellationToken::new())
            .await?;
        assert!(clock.elapsed() >= Duration::from_millis(80));
        assert!(matches!(stream.next().await, Err(PcsError::Cancelled(_))));
        assert_eq!(limiter.available_permits(), 0);
        drop(foreground);
        assert_eq!(limiter.available_permits(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn mock_embeddings_are_repeatable_different_and_can_be_scripted() -> Result<(), PcsError>
    {
        let embedder = MockEmbedder::new(64)?;
        let qos = QoSClass::Background;
        let a = embedder
            .embed("alpha", qos, CancellationToken::new())
            .await?;
        assert_eq!(
            a,
            embedder
                .embed("alpha", qos, CancellationToken::new())
                .await?
        );
        assert_ne!(
            a,
            embedder
                .embed("beta", qos, CancellationToken::new())
                .await?
        );
        embedder.enqueue(Ok(vec![0.125; 64]));
        assert_eq!(
            vec![0.125; 64],
            embedder
                .embed("alpha", qos, CancellationToken::new())
                .await?
        );
        assert_eq!(
            a,
            embedder
                .embed("alpha", qos, CancellationToken::new())
                .await?
        );
        Ok(())
    }
}

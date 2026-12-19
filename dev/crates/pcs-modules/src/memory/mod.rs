//! Fast memory orchestration and the durable memory backend.

use std::{
    collections::{BTreeMap, HashSet, VecDeque},
    sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock, Weak},
    time::Duration,
};

use pcs_core::{
    bus::{ControlEvent, SubscriberMailbox},
    clock::{TimeSource, UnixMs},
    error::PcsError,
    future::BoxFuture,
    ports::{
        EmbeddingPort, EpisodeSource, GeneratorInput, GeneratorPort, JudgePort, LongTermEpisode,
        LongTermMemoryProvider, MemoryQueryPort,
    },
    schema::{
        ActionDescriptor, ActivatedEntity, ArenaContextSnapshot, Disclosure, DisclosureSource,
        Entity, EntityId, Gear, InferredOtherState, JudgeInput, ModelTaskRole, PerceptOriginClass,
        QoSClass, RecallBundle, RecallMode, RecallQuery, RecallRelease, RecalledEpisode,
        RuntimeSnapshot, SeedLoreFile, StampedPercept, TurnEntry, TurnRole, VerifiedOutcome,
    },
    security::{ArenaKey, ConfidentialityScope, IntegrityLevel, SecurityLabel},
    state::{StateReader, StateWriter},
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::sync::{mpsc, Notify, Semaphore};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

mod editor;
mod excerpts;
pub(crate) use excerpts::project as project_window;
pub mod graph_ppr;
mod sources;
pub mod sqlite_actor;
pub mod vector_index;

use graph_ppr::{actr_base_activation, compute_ppr_scores, BipartiteMemoryGraph};
pub use sqlite_actor::{ArenaCheckpoint, MindCheckpoint, ReleaseRecord};
use sqlite_actor::{
    Audit, SqliteOptions, SqliteStoreHandle, StoreSnapshot, StoredEpisode, WriteCommand, SEED_LORE,
};
use vector_index::{normalized, EpisodeVisibility, FilteredFlatVectorIndex};

type Entities = BTreeMap<EntityId, Arc<Entity>>;
pub type Contexts = BTreeMap<ArenaKey, Arc<ArenaContextSnapshot>>;

struct SearchCache {
    vectors: FilteredFlatVectorIndex,
    graph: BipartiteMemoryGraph,
    episodes: BTreeMap<Uuid, StoredEpisode>,
    // Recent sources have no one-to-one episode ID. Invalidate conservatively
    // within the original arena and label, including on database restoration.
    revoked: BTreeMap<(ArenaKey, ConfidentialityScope, IntegrityLevel), UnixMs>,
    entities: Entities,
}

impl SearchCache {
    fn build(snapshot: StoreSnapshot, dimension: usize) -> Result<Self, PcsError> {
        let mut cache = Self {
            vectors: FilteredFlatVectorIndex::new(dimension)?,
            graph: BipartiteMemoryGraph::default(),
            episodes: BTreeMap::new(),
            revoked: BTreeMap::new(),
            entities: entity_map(snapshot.entities),
        };
        for mut row in snapshot.episodes {
            let vector = row.episode.embedding.take();
            let prepared = vector
                .as_deref()
                .map(|v| normalized(v, dimension))
                .transpose()?;
            cache.insert(row, prepared);
        }
        Ok(cache)
    }

    fn insert(&mut self, row: StoredEpisode, embedding: Option<Vec<f32>>) {
        let metadata = visibility(&row);
        self.graph
            .insert_episode(metadata.clone(), &row.episode.entity_ids);
        if let Some(vector) = embedding {
            self.vectors.insert_normalized(metadata, &vector);
        }
        if let Some(at) = row.invalidated_at {
            Self::revoke(&mut self.revoked, &row.episode, at);
        }
        self.episodes.insert(row.episode.episode_id, row);
    }

    fn revoke(
        index: &mut BTreeMap<(ArenaKey, ConfidentialityScope, IntegrityLevel), UnixMs>,
        episode: &LongTermEpisode,
        at: UnixMs,
    ) {
        let label = &episode.label;
        index
            .entry((
                episode.arena_key.clone(),
                label.confidentiality.clone(),
                label.integrity,
            ))
            .and_modify(|latest| latest.0 = latest.0.max(at.0))
            .or_insert(at);
    }

    fn invalidate(&mut self, id: Uuid, at: UnixMs) {
        if let Some(row) = self.episodes.get_mut(&id) {
            Self::revoke(&mut self.revoked, &row.episode, at);
            row.invalidated_at = Some(at);
            self.vectors.invalidate(id, at);
            self.graph.invalidate(id, at);
        }
    }

    fn record_access(&mut self, hits: &[Uuid], at: UnixMs) {
        for id in hits {
            if let Some(row) = self
                .episodes
                .get_mut(id)
                .filter(|row| row.invalidated_at.is_none())
            {
                row.last_accessed_at = row.last_accessed_at.max(at);
                row.access_count = row.access_count.saturating_add(1).min(i64::MAX as u64);
            }
        }
    }

    fn update_entity(&mut self, mut entity: Entity) {
        if let Some(old) = self.entities.get(&entity.entity_id) {
            for (scope, facet) in &old.scoped_facets {
                entity
                    .scoped_facets
                    .entry(scope.clone())
                    .or_insert_with(|| facet.clone());
            }
        }
        self.entities
            .insert(entity.entity_id.clone(), Arc::new(entity));
    }

    fn replace_entity(&mut self, entity: Entity) {
        self.entities
            .insert(entity.entity_id.clone(), Arc::new(entity));
    }

    fn set_disclosure(
        &mut self,
        id: Uuid,
        tier: Disclosure,
        decided_by: DisclosureSource,
        at: UnixMs,
    ) {
        if let Some(row) = self.episodes.get_mut(&id) {
            row.record_change(Audit::Disclosure {
                at_ms: at,
                actor: decided_by,
                previous_tier: row.has_tier.then_some(row.episode.disclosure),
                tier,
            });
            row.episode.disclosure = tier;
            row.has_tier = true;
            row.episode.disclosure_source = decided_by;
        }
    }

    fn ranked(
        &self,
        query: &RecallQuery<'_>,
        vector: Option<&[f32]>,
    ) -> Result<RecallBundle, PcsError> {
        let candidate_count = query.limit.saturating_mul(4).min(self.episodes.len());
        let hits = vector
            .map(|vector| match query.mode {
                RecallMode::Strict => {
                    self.vectors
                        .search(vector, candidate_count, query.clearance, query.now)
                }
                RecallMode::Disclosure => {
                    self.vectors.search_where(vector, candidate_count, |entry| {
                        self.episodes
                            .get(&entry.episode_id)
                            .and_then(|row| body_release(row, query))
                            .is_some()
                    })
                }
            })
            .transpose()?
            .unwrap_or_default();
        let mut seeds = BTreeMap::new();
        // Rank only positively aligned vectors. A lexical or entity match can
        // independently admit an orthogonal record. Repetition is never evidence
        // that an otherwise unrelated record answers a particular query.
        for hit in hits.into_iter().filter(|hit| hit.score > 0.0) {
            seeds.insert(hit.episode_id, (f64::from(hit.score) + 1.0) * 0.5);
        }
        // Seed imported lore and episodes without an embedding through a lexical hit.
        let query_text = query.text.trim().to_lowercase();
        let terms: Vec<_> = query_text
            .split(|c: char| !c.is_alphanumeric())
            .filter(|s| !s.is_empty())
            .collect();
        let clues: HashSet<_> = unspaced_trigrams(&query_text).collect();
        let lexical_hit = |content: &str| {
            let content = content.to_lowercase();
            terms.iter().any(|term| content.contains(term))
                || (!clues.is_empty()
                    && unspaced_trigrams(&content).any(|gram| clues.contains(&gram)))
        };
        // Rows 1-3 of the release matrix. `Strict` admits only row 1.
        let bodies = self
            .episodes
            .values()
            .filter_map(|row| Some((row, body_release(row, query)?)))
            .collect::<Vec<_>>();
        for (row, _) in &bodies {
            if lexical_hit(&row.episode.content) {
                seeds.insert(row.episode.episode_id, 1.0);
            }
        }
        // Released bodies never seed or carry diffusion: PPR stays in the native scope.
        let personalization = seeds
            .iter()
            .filter(|(id, _)| {
                self.episodes
                    .get(*id)
                    .is_some_and(|row| can_recall(row, query.clearance, query.now))
            })
            .map(|(&id, &score)| (id, score))
            .collect::<Vec<_>>();
        let visible_ids = bodies
            .iter()
            .filter(|(_, release)| *release == RecallRelease::Native)
            .flat_map(|(row, _)| row.episode.entity_ids.iter())
            .collect::<HashSet<_>>();
        let entity_similarity = |entity: &Entity| {
            std::iter::once(&entity.canonical_name)
                .chain(&entity.aliases)
                .map(|name| name_similarity(&query_text, name))
                .fold(0.0, f64::max)
        };
        let entity_seeds = visible_ids
            .iter()
            .filter_map(|id| {
                let entity = self.entities.get(*id)?;
                let score = entity_similarity(entity);
                (score >= 0.45).then(|| (entity.entity_id.clone(), score))
            })
            .collect::<Vec<_>>();
        let diffusion = compute_ppr_scores(
            &self.graph,
            &personalization,
            &entity_seeds,
            query.clearance,
            query.now,
        );
        let max_rank = diffusion
            .episode_scores
            .values()
            .copied()
            .fold(0.0, f64::max)
            .max(f64::EPSILON);
        let browse = query_text.is_empty() && vector.is_none() && query.attachments.is_empty();
        let mut result = bodies
            .iter()
            .filter_map(|&(row, release)| {
                let episode = &row.episode;
                let direct = seeds.get(&episode.episode_id);
                let proximity = diffusion.episode_scores.get(&episode.episode_id);
                // A released body appears only through its own direct match.
                if (!browse || release != RecallRelease::Native)
                    && direct.is_none()
                    && proximity.is_none()
                {
                    return None;
                }
                let activation =
                    actr_base_activation(row.access_count, row.last_accessed_at, query.now);
                let activation = 1.0 / (1.0 + (-activation).exp());
                let score = 0.60 * direct.copied().unwrap_or(0.0)
                    + 0.25 * proximity.copied().unwrap_or(0.0) / max_rank
                    + 0.10 * episode.base_salience * episode.confidence
                    + 0.05 * activation;
                Some((score, row, release))
            })
            .collect::<Vec<_>>();
        result.sort_unstable_by(|(a, left, _), (b, right, _)| {
            b.total_cmp(a)
                .then_with(|| left.episode.episode_id.cmp(&right.episode.episode_id))
        });
        let mut episodes = result
            .into_iter()
            .take(query.limit)
            .map(|(score, row, release)| {
                let ppr_score = diffusion
                    .episode_scores
                    .get(&row.episode.episode_id)
                    .copied()
                    .unwrap_or_default();
                recalled_episode(row, release, query.clearance, score, ppr_score)
            })
            .collect::<Vec<_>>();
        // Row 4: only the existence of directly relevant records, after all ranked results.
        if query.mode == RecallMode::Disclosure
            && query.viewer_integrity >= IntegrityLevel::TrustedPeer
        {
            let mut pointers = self
                .episodes
                .values()
                .filter(|row| valid_at(row, query.now) && body_release(row, query).is_none())
                .filter_map(|row| {
                    let relevance = if lexical_hit(&row.episode.content) {
                        1.0
                    } else {
                        row.episode
                            .entity_ids
                            .iter()
                            .filter_map(|id| self.entities.get(id))
                            .map(|entity| entity_similarity(entity))
                            .fold(0.0, f64::max)
                    };
                    (relevance >= 0.45).then_some((relevance, row))
                })
                .collect::<Vec<_>>();
            pointers.sort_unstable_by(|(a, left), (b, right)| {
                b.total_cmp(a)
                    .then_with(|| {
                        right
                            .episode
                            .created_unix_ms
                            .cmp(&left.episode.created_unix_ms)
                    })
                    .then_with(|| left.episode.episode_id.cmp(&right.episode.episode_id))
            });
            episodes.extend(pointers.into_iter().take(MAX_POINTERS).map(|(_, row)| {
                let mut pointer =
                    recalled_episode(row, RecallRelease::Pointer, query.clearance, 0.0, 0.0);
                pointer
                    .entity_ids
                    .retain(|id| !id.as_ref().starts_with("obs:") || visible_ids.contains(id));
                pointer
            }));
        }
        let mut activated_entities = diffusion
            .entity_scores
            .into_iter()
            .filter_map(|(entity_id, ppr_score)| {
                let canonical_name = self.entities.get(&entity_id)?.canonical_name.clone();
                Some(ActivatedEntity {
                    entity_id,
                    canonical_name,
                    ppr_score,
                })
            })
            .collect::<Vec<_>>();
        activated_entities.sort_by(|a, b| {
            b.ppr_score
                .total_cmp(&a.ppr_score)
                .then_with(|| a.entity_id.cmp(&b.entity_id))
        });
        activated_entities.truncate(5);
        Ok(RecallBundle {
            episodes,
            activated_entities,
        })
    }
}

/// At most this many existence-only entries follow the ranked results.
const MAX_POINTERS: usize = 2;

/// Rows 1-3 of the MC-1 release matrix: how this query may see the body, if at all.
fn body_release(row: &StoredEpisode, query: &RecallQuery<'_>) -> Option<RecallRelease> {
    if can_recall(row, query.clearance, query.now) {
        return Some(RecallRelease::Native);
    }
    if query.mode != RecallMode::Disclosure || !valid_at(row, query.now) {
        return None;
    }
    match row.episode.disclosure {
        Disclosure::Shareable => Some(RecallRelease::Shareable),
        Disclosure::Discretionary
            if *query.clearance != ConfidentialityScope::Public
                && query.viewer_integrity >= IntegrityLevel::TrustedPeer =>
        {
            Some(RecallRelease::Discretionary)
        }
        _ => None,
    }
}

/// A released or pointer entry carries the viewer's confidentiality; the original
/// scope moves to `released_from` and integrity is unchanged.
fn recalled_episode(
    row: &StoredEpisode,
    release: RecallRelease,
    clearance: &ConfidentialityScope,
    score: f64,
    ppr_score: f64,
) -> RecalledEpisode {
    let ep = &row.episode;
    let native = release == RecallRelease::Native;
    let pointer = release == RecallRelease::Pointer;
    RecalledEpisode {
        attachments: if pointer {
            Vec::new()
        } else {
            ep.attachments.clone()
        },
        episode_id: ep.episode_id,
        score,
        content: if pointer {
            String::new()
        } else {
            ep.content.clone()
        },
        label: if native {
            ep.label.clone()
        } else {
            SecurityLabel {
                integrity: ep.label.integrity,
                confidentiality: clearance.clone(),
            }
        },
        ppr_score,
        created_unix_ms: ep.created_unix_ms,
        valid_from_unix_ms: ep.valid_from_unix_ms,
        source_type: sqlite_actor::source_name(ep.source).into(),
        access_count: row.access_count,
        entity_ids: ep.entity_ids.clone(),
        arena_key: (row.inspection_source != SEED_LORE).then(|| ep.arena_key.clone()),
        disclosure: ep.disclosure,
        disclosure_source: ep.disclosure_source,
        release,
        released_from: (!native).then(|| ep.label.confidentiality.clone()),
    }
}

// Preserve embedded clues in unsegmented text such as Chinese, even for lore
// imported without a vector. Punctuation and word boundaries break the match.
fn unspaced_trigrams(text: &str) -> impl Iterator<Item = [char; 3]> + '_ {
    text.chars()
        .zip(text.chars().skip(1))
        .zip(text.chars().skip(2))
        .map(|((a, b), c)| [a, b, c])
        .filter(|gram| gram.iter().all(|c| !c.is_ascii() && c.is_alphanumeric()))
}

fn name_similarity(query: &str, name: &str) -> f64 {
    let name = name.trim().to_lowercase();
    if name.is_empty() || query.is_empty() {
        return 0.0;
    }
    if query.contains(&name) || name.contains(query) {
        return 1.0;
    }
    fn grams(text: &str) -> HashSet<Vec<char>> {
        let chars: Vec<_> = text.chars().collect();
        chars
            .windows(2)
            .chain(chars.windows(3))
            .map(<[char]>::to_vec)
            .collect()
    }
    let names = grams(&name);
    let similarity = |term: &str| {
        let terms = grams(term);
        names.intersection(&terms).count() as f64 / names.union(&terms).count().max(1) as f64
    };
    query
        .split(|c: char| !c.is_alphanumeric())
        .filter(|term| !term.is_empty())
        .chain(std::iter::once(query))
        .map(similarity)
        .fold(0.0, f64::max)
}

fn entity_map(entities: Vec<Entity>) -> Entities {
    entities
        .into_iter()
        .map(|entity| (entity.entity_id.clone(), Arc::new(entity)))
        .collect()
}

fn visibility(row: &StoredEpisode) -> EpisodeVisibility {
    EpisodeVisibility {
        episode_id: row.episode.episode_id,
        label: row.episode.label.clone(),
        recorded_at: row.episode.created_unix_ms,
        valid_from: row.episode.valid_from_unix_ms,
        invalidated_at: row.invalidated_at,
    }
}

fn can_recall(row: &StoredEpisode, clearance: &ConfidentialityScope, now: UnixMs) -> bool {
    valid_at(row, now) && row.episode.label.can_flow_to(clearance)
}

fn valid_at(row: &StoredEpisode, now: UnixMs) -> bool {
    row.invalidated_at.is_none()
        && row.episode.created_unix_ms <= now
        && row.episode.valid_from_unix_ms <= now
}

/// Built on a single SQLite writer plus a memory index reflecting committed mutations.
pub struct SqliteGraphLtm {
    store: SqliteStoreHandle,
    cache: Arc<RwLock<SearchCache>>,
    searches: Arc<Semaphore>,
    dimension: usize,
    embedder: Arc<dyn EmbeddingPort>,
    clock: Arc<dyn TimeSource>,
}

pub struct MemoryInventory {
    pub arenas: Vec<ArenaKey>,
    pub entities: Vec<Arc<Entity>>,
    pub active_episodes: usize,
    pub invalidated_episodes: usize,
    pub embedding_dim: usize,
    /// Valid episodes per tier, in `Disclosure::ALL` order.
    pub disclosure_counts: [usize; 3],
}

pub struct InspectedEpisode {
    pub score: f64,
    pub ppr_score: f64,
    /// The row as the query sees it: released entries carry the viewer's scope,
    /// pointers carry no content, attachments or invisible entities.
    pub row: StoredEpisode,
    pub source_type: &'static str,
    pub release: RecallRelease,
    pub released_from: Option<ConfidentialityScope>,
}

pub struct MemoryInspection {
    pub hits: Vec<InspectedEpisode>,
    pub activated_entities: Vec<ActivatedEntity>,
    pub entities: Vec<Arc<Entity>>,
}

impl SqliteGraphLtm {
    /// The source label and committed end time suffice for an authorized correction.
    pub fn episode_status(&self, id: Uuid) -> Option<(SecurityLabel, Option<UnixMs>)> {
        let cache = self.cache.read().unwrap_or_else(PoisonError::into_inner);
        cache
            .episodes
            .get(&id)
            .map(|row| (row.episode.label.clone(), row.invalidated_at))
    }

    pub async fn invalidate_as(
        &self,
        id: Uuid,
        authority: &SecurityLabel,
        at: UnixMs,
    ) -> Result<Option<UnixMs>, PcsError> {
        self.invalidate_with_reason_as(id, authority, at, None)
            .await
    }

    pub async fn invalidate_with_reason_as(
        &self,
        id: Uuid,
        authority: &SecurityLabel,
        at: UnixMs,
        reason: Option<String>,
    ) -> Result<Option<UnixMs>, PcsError> {
        if reason.as_ref().is_some_and(|r| r.len() > 1024) {
            return Err(PcsError::Config(
                "invalidation reason exceeds 1024 bytes".into(),
            ));
        }
        let Some((label, end)) = self.episode_status(id) else {
            return Ok(None);
        };
        if authority.integrity < label.integrity {
            return Err(pcs_core::error::SecurityError::InsufficientIntegrity {
                caller: authority.integrity,
                required: label.integrity,
            }
            .into());
        }
        if authority.confidentiality != label.confidentiality {
            return Err(pcs_core::error::SecurityError::ConfidentialityFlowBlocked.into());
        }
        if end.is_some() {
            return Ok(end);
        }
        let actor = authority.integrity;
        let cache = Arc::clone(&self.cache);
        let command = WriteCommand::InvalidateAs {
            episode_id: id,
            at,
            actor,
            reason: reason.clone(),
        };
        self.store
            .write_with_commit(command, move |changed| {
                if changed {
                    let mut cache = cache.write().unwrap_or_else(PoisonError::into_inner);
                    cache.invalidate(id, at);
                    if let Some(row) = cache.episodes.get_mut(&id) {
                        row.record_change(Audit::Invalidate {
                            at_ms: at,
                            actor,
                            reason,
                        });
                    }
                }
            })
            .await?;
        Ok(self.episode_status(id).and_then(|(_, end)| end))
    }

    /// Principal override of an episode's disclosure tier, authorized like `invalidate_as`.
    /// Returns `None` when the episode does not exist.
    pub async fn set_disclosure_as(
        &self,
        id: Uuid,
        authority: &SecurityLabel,
        tier: Disclosure,
        at: UnixMs,
    ) -> Result<Option<UnixMs>, PcsError> {
        let Some((label, _)) = self.episode_status(id) else {
            return Ok(None);
        };
        if authority.integrity < label.integrity {
            return Err(pcs_core::error::SecurityError::InsufficientIntegrity {
                caller: authority.integrity,
                required: label.integrity,
            }
            .into());
        }
        if authority.confidentiality != label.confidentiality {
            return Err(pcs_core::error::SecurityError::ConfidentialityFlowBlocked.into());
        }
        let cache = Arc::clone(&self.cache);
        let command = WriteCommand::SetDisclosure {
            episode_id: id,
            tier,
            decided_by: DisclosureSource::Principal,
            at,
        };
        let found = self
            .store
            .write_with_commit(command, move |changed| {
                if changed {
                    cache
                        .write()
                        .unwrap_or_else(PoisonError::into_inner)
                        .set_disclosure(id, tier, DisclosureSource::Principal, at);
                }
            })
            .await?;
        Ok(found.then_some(at))
    }

    /// Latest cross-scope releases, newest first.
    pub async fn list_releases(&self, limit: usize) -> Result<Vec<ReleaseRecord>, PcsError> {
        self.store.load_releases(limit).await
    }

    pub async fn inspect_inventory(&self) -> Result<MemoryInventory, PcsError> {
        let cache = self.cache.clone();
        let dimension = self.dimension;
        let permit = self
            .searches
            .clone()
            .acquire_owned()
            .await
            .map_err(storage_error)?;
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let cache = cache.read().unwrap_or_else(PoisonError::into_inner);
            let arenas = cache
                .episodes
                .values()
                .map(|row| row.episode.arena_key.clone())
                .collect::<std::collections::BTreeSet<_>>();
            let invalidated_episodes = cache
                .episodes
                .values()
                .filter(|row| row.invalidated_at.is_some())
                .count();
            let mut disclosure_counts = [0; 3];
            for row in cache
                .episodes
                .values()
                .filter(|row| row.invalidated_at.is_none())
            {
                if let Some(slot) = Disclosure::ALL
                    .iter()
                    .position(|tier| *tier == row.episode.disclosure)
                {
                    disclosure_counts[slot] += 1;
                }
            }
            MemoryInventory {
                arenas: arenas.into_iter().collect(),
                entities: cache.entities.values().cloned().collect(),
                active_episodes: cache.episodes.len() - invalidated_episodes,
                invalidated_episodes,
                embedding_dim: dimension,
                disclosure_counts,
            }
        })
        .await
        .map_err(storage_error)
    }

    /// Inspect the same ranking without recording access or mutating activation.
    /// Historical rows can match text but never contribute to the active graph.
    pub async fn inspect_recall(
        &self,
        query: &RecallQuery<'_>,
        include_invalidated: bool,
    ) -> Result<MemoryInspection, PcsError> {
        if query.limit == 0 {
            return Ok(MemoryInspection {
                hits: Vec::new(),
                activated_entities: Vec::new(),
                entities: Vec::new(),
            });
        }
        let vector = if query.text.trim().is_empty() && query.attachments.is_empty() {
            None
        } else {
            let cancellation = CancellationToken::new();
            let _guard = cancellation.clone().drop_guard();
            Some(
                self.embedder
                    .embed_media(
                        query.text,
                        query.attachments,
                        QoSClass::Background,
                        cancellation,
                    )
                    .await?,
            )
        };
        let cache = self.cache.clone();
        let permit = self
            .searches
            .clone()
            .acquire_owned()
            .await
            .map_err(storage_error)?;
        let (arena, clearance, text, limit, now, viewer_integrity, mode) = (
            query.arena_key.clone(),
            query.clearance.clone(),
            query.text.to_owned(),
            query.limit,
            query.now,
            query.viewer_integrity,
            query.mode,
        );
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let cache = cache.read().unwrap_or_else(PoisonError::into_inner);
            let query = RecallQuery {
                attachments: &[],
                arena_key: &arena,
                clearance: &clearance,
                text: &text,
                limit,
                now,
                viewer_integrity,
                mode,
            };
            let ranked = cache.ranked(&query, vector.as_deref())?;
            let mut hits = ranked
                .episodes
                .iter()
                .filter_map(|ep| {
                    let stored = cache.episodes.get(&ep.episode_id)?;
                    let mut row = stored.clone();
                    row.episode.label = ep.label.clone();
                    row.episode.content = ep.content.clone();
                    row.episode.attachments = ep.attachments.clone();
                    row.episode.entity_ids = ep.entity_ids.clone();
                    Some(InspectedEpisode {
                        score: ep.score,
                        ppr_score: ep.ppr_score,
                        row,
                        source_type: stored.inspection_source,
                        release: ep.release,
                        released_from: ep.released_from.clone(),
                    })
                })
                .collect::<Vec<_>>();
            if include_invalidated {
                // Pointers are additional to the ranked limit, even when merging history.
                let body_count = hits.partition_point(|hit| hit.release != RecallRelease::Pointer);
                let pointers = hits.split_off(body_count);
                let search = text.trim().to_lowercase();
                hits.extend(
                    cache
                        .episodes
                        .values()
                        .filter(|row| {
                            row.invalidated_at.is_some()
                                && row.episode.label.can_flow_to(&clearance)
                                && row.episode.created_unix_ms <= now
                                && row.episode.valid_from_unix_ms <= now
                                && (search.is_empty()
                                    || row.episode.content.to_lowercase().contains(&search))
                        })
                        .map(|row| InspectedEpisode {
                            score: 0.60 + 0.10 * row.episode.base_salience * row.episode.confidence,
                            ppr_score: 0.0,
                            row: row.clone(),
                            source_type: row.inspection_source,
                            release: RecallRelease::Native,
                            released_from: None,
                        }),
                );
                hits.sort_unstable_by(|a, b| {
                    b.score
                        .total_cmp(&a.score)
                        .then_with(|| a.row.episode.episode_id.cmp(&b.row.episode.episode_id))
                });
                hits.truncate(limit);
                hits.extend(pointers);
            }
            let linked = hits
                .iter()
                .flat_map(|hit| hit.row.episode.entity_ids.iter())
                .chain(
                    ranked
                        .activated_entities
                        .iter()
                        .map(|entity| &entity.entity_id),
                )
                .collect::<std::collections::BTreeSet<_>>();
            let entities = linked
                .into_iter()
                .filter_map(|id| cache.entities.get(id).cloned())
                .collect();
            Ok(MemoryInspection {
                hits,
                entities,
                activated_entities: ranked.activated_entities,
            })
        })
        .await
        .map_err(storage_error)?
    }
    pub async fn replace_entity(&self, entity: Entity) -> Result<(), PcsError> {
        let cache = Arc::clone(&self.cache);
        let command = WriteCommand::UpsertEntity {
            entity: entity.clone(),
            updated_at: self.clock.unix_now(),
            replace_facets: true,
        };
        self.store
            .write_with_commit(command, move |changed| {
                if changed {
                    cache
                        .write()
                        .unwrap_or_else(PoisonError::into_inner)
                        .replace_entity(entity);
                }
            })
            .await?;
        Ok(())
    }

    pub async fn open(
        options: SqliteOptions,
        seeds: SeedLoreFile,
        embedder: Arc<dyn EmbeddingPort>,
        clock: Arc<dyn TimeSource>,
    ) -> Result<Self, PcsError> {
        let dimension = options.embedding_dim;
        let read_count = options.read_connections;
        let (store, cache) = SqliteStoreHandle::open_with_snapshot(
            options,
            seeds,
            clock.unix_now(),
            move |snapshot| SearchCache::build(snapshot, dimension),
        )
        .await?;
        Ok(Self {
            store,
            cache: Arc::new(RwLock::new(cache)),
            searches: Arc::new(Semaphore::new(read_count)),
            dimension,
            embedder,
            clock,
        })
    }

    /// Materialize the durable ingress watermarks and grounded participants for
    /// the host's context slot before its first writer or router is exposed.
    pub async fn restored_contexts(&self) -> Result<Contexts, PcsError> {
        let checkpoints = self.load_arena_checkpoints().await?;
        let entities = entity_map(self.initial_entities().await?);
        let anchors = anchor_index(&entities);
        Ok(checkpoints
            .into_iter()
            .map(|cp| {
                let present = cp
                    .frozen_turns
                    .iter()
                    .filter_map(|turn| {
                        known_anchor(
                            &entities,
                            &anchors,
                            &cp.arena_key,
                            turn.sender_anchor.as_deref()?,
                        )
                    })
                    .map(|entity| (entity.entity_id.clone(), entity))
                    .collect();
                (
                    cp.arena_key,
                    Arc::new(ArenaContextSnapshot {
                        arena_seq: cp.arena_seq,
                        frozen_turns: cp.frozen_turns.into(),
                        entities: present,
                        inferred_other_state: None,
                    }),
                )
            })
            .collect())
    }

    pub async fn load_arena_checkpoints(&self) -> Result<Vec<ArenaCheckpoint>, PcsError> {
        self.store.load_arena_checkpoints().await
    }

    pub async fn save_mind_checkpoint(&self, checkpoint: MindCheckpoint) -> Result<(), PcsError> {
        self.store.save_mind_checkpoint(checkpoint).await
    }

    pub async fn load_mind_checkpoint(&self) -> Result<Option<MindCheckpoint>, PcsError> {
        self.store.load_mind_checkpoint().await
    }

    pub async fn initial_entities(&self) -> Result<Vec<Entity>, PcsError> {
        let cache = Arc::clone(&self.cache);
        tokio::task::spawn_blocking(move || {
            cache
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .entities
                .values()
                .map(|entity| (**entity).clone())
                .collect()
        })
        .await
        .map_err(storage_error)
    }

    pub async fn close(self) {
        self.store.close().await;
    }
}

fn storage_error(error: impl std::fmt::Display) -> PcsError {
    PcsError::Storage(error.to_string())
}

impl SqliteGraphLtm {
    // Ranking alone has no write-side effects. Only a reader-facing recall can
    // update ACT-R or audit an actual disclosure.
    async fn search_bundle(
        &self,
        query: &RecallQuery<'_>,
        qos: QoSClass,
    ) -> Result<RecallBundle, PcsError> {
        if query.limit == 0 {
            return Ok(RecallBundle::default());
        }
        let vector = if query.text.trim().is_empty() && query.attachments.is_empty() {
            None
        } else {
            let cancel = CancellationToken::new();
            let _guard = cancel.clone().drop_guard();
            Some(
                self.embedder
                    .embed_media(query.text, query.attachments, qos, cancel)
                    .await?,
            )
        };
        let cache = Arc::clone(&self.cache);
        let permit = Arc::clone(&self.searches)
            .acquire_owned()
            .await
            .map_err(storage_error)?;
        let arena_key = query.arena_key.clone();
        let clearance = query.clearance.clone();
        let text = query.text.to_owned();
        let limit = query.limit;
        let now = query.now;
        let viewer_integrity = query.viewer_integrity;
        let mode = query.mode;
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            cache.read().unwrap_or_else(PoisonError::into_inner).ranked(
                &RecallQuery {
                    attachments: &[],
                    arena_key: &arena_key,
                    clearance: &clearance,
                    text: &text,
                    limit,
                    now,
                    viewer_integrity,
                    mode,
                },
                vector.as_deref(),
            )
        })
        .await
        .map_err(storage_error)?
    }
}

impl LongTermMemoryProvider for SqliteGraphLtm {
    fn source_current(&self, arena: &ArenaKey, label: &SecurityLabel, since: UnixMs) -> bool {
        let cache = self.cache.read().unwrap_or_else(PoisonError::into_inner);
        !cache
            .revoked
            .get(&(
                arena.clone(),
                label.confidentiality.clone(),
                label.integrity,
            ))
            .is_some_and(|at| at.0 >= since.0)
    }

    fn conflict_candidates<'a>(
        &'a self,
        query: &'a RecallQuery<'a>,
    ) -> BoxFuture<'a, Result<Vec<RecalledEpisode>, PcsError>> {
        Box::pin(async move {
            let strict = RecallQuery {
                mode: RecallMode::Strict,
                ..*query
            };
            Ok(self
                .search_bundle(&strict, QoSClass::Background)
                .await?
                .episodes)
        })
    }

    fn recall<'a>(
        &'a self,
        query: &'a RecallQuery<'a>,
    ) -> BoxFuture<'a, Result<Vec<RecalledEpisode>, PcsError>> {
        Box::pin(async move { Ok(self.recall_bundle(query).await?.episodes) })
    }
    fn recall_bundle<'a>(
        &'a self,
        query: &'a RecallQuery<'a>,
    ) -> BoxFuture<'a, Result<RecallBundle, PcsError>> {
        Box::pin(async move {
            let found = self.search_bundle(query, QoSClass::Realtime).await?;
            let now = query.now;
            let mode = query.mode;
            if !found.episodes.is_empty() {
                let ids = found
                    .episodes
                    .iter()
                    .map(|record| record.episode_id)
                    .collect::<Vec<_>>();
                let command = WriteCommand::RecordAccess {
                    episodes: ids.clone(),
                    at: now,
                };
                let cache = Arc::clone(&self.cache);
                self.store
                    .write_with_commit(command, move |changed| {
                        if changed {
                            cache
                                .write()
                                .unwrap_or_else(PoisonError::into_inner)
                                .record_access(&ids, now);
                        }
                    })
                    .await?;
            }
            // Audit every cross-scope release (rows 2-4) of an agent-facing recall.
            let entries = found
                .episodes
                .iter()
                .filter(|record| record.release != RecallRelease::Native)
                .map(|record| (record.episode_id, record.release))
                .collect::<Vec<_>>();
            if mode == RecallMode::Disclosure && !entries.is_empty() {
                self.store
                    .write(WriteCommand::RecordRelease {
                        viewer_arena: query.arena_key.clone(),
                        entries,
                        at: now,
                    })
                    .await?;
            }
            Ok(found)
        })
    }

    fn save_arena_checkpoint<'a>(
        &'a self,
        arena: &'a ArenaKey,
        seq: u64,
        turns: &'a [TurnEntry],
        at: UnixMs,
    ) -> BoxFuture<'a, Result<(), PcsError>> {
        Box::pin(self.store.save_arena_checkpoint(ArenaCheckpoint {
            arena_key: arena.clone(),
            arena_seq: seq,
            frozen_turns: turns[turns.len().saturating_sub(WINDOW_HIGH_WATER)..].to_vec(),
            updated_unix_ms: at,
        }))
    }

    fn store_episode(&self, mut episode: LongTermEpisode) -> BoxFuture<'_, Result<(), PcsError>> {
        Box::pin(async move {
            if matches!(episode.source, EpisodeSource::SelfInferred) && episode.embedding.is_none()
            {
                episode.embedding = Some(
                    self.embedder
                        .embed_media(
                            &episode.content,
                            &episode.attachments,
                            QoSClass::Background,
                            CancellationToken::new(),
                        )
                        .await?,
                );
            }
            let prepared = episode
                .embedding
                .as_deref()
                .map(|v| normalized(v, self.dimension))
                .transpose()?;
            let mut row = StoredEpisode::newly_stored(episode.clone());
            row.episode.embedding = None;
            let cache = Arc::clone(&self.cache);
            self.store
                .write_with_commit(WriteCommand::StoreEpisode(episode), move |changed| {
                    if changed {
                        cache
                            .write()
                            .unwrap_or_else(PoisonError::into_inner)
                            .insert(row, prepared);
                    }
                })
                .await?;
            Ok(())
        })
    }

    fn invalidate_episode(
        &self,
        episode_id: Uuid,
        invalidated_at: UnixMs,
    ) -> BoxFuture<'_, Result<(), PcsError>> {
        Box::pin(async move {
            let cache = Arc::clone(&self.cache);
            let command = WriteCommand::InvalidateEpisode {
                episode_id,
                invalidated_at,
            };
            self.store
                .write_with_commit(command, move |changed| {
                    if changed {
                        cache
                            .write()
                            .unwrap_or_else(PoisonError::into_inner)
                            .invalidate(episode_id, invalidated_at);
                    }
                })
                .await?;
            Ok(())
        })
    }

    fn upsert_entity(&self, entity: Entity) -> BoxFuture<'_, Result<(), PcsError>> {
        Box::pin(async move {
            let cache = Arc::clone(&self.cache);
            let command = WriteCommand::UpsertEntity {
                entity: entity.clone(),
                updated_at: self.clock.unix_now(),
                replace_facets: false,
            };
            self.store
                .write_with_commit(command, move |changed| {
                    if changed {
                        cache
                            .write()
                            .unwrap_or_else(PoisonError::into_inner)
                            .update_entity(entity);
                    }
                })
                .await?;
            Ok(())
        })
    }
}

const WINDOW_HIGH_WATER: usize = 45;
const REBASE_PREFIX: usize = 30;
const TOOL_WINDOW_BYTES: usize = 512;
const VERIFIED_TASK_WINDOW: usize = 2_048;

struct RecentWindow {
    last_other_assessment: u64,
    snapshot: Arc<ArenaContextSnapshot>,
    // Outcomes can arrive late with an old arena_seq. The append sequence is
    // independent of the ingress watermark and preserves late arrivals.
    append_sequences: Vec<u64>,
    latest_append: u64,
    consumed_inputs: HashSet<u64>,
    generation: u64,
}

impl RecentWindow {
    fn new(snapshot: Arc<ArenaContextSnapshot>) -> Self {
        let latest_append = snapshot.frozen_turns.len() as u64;
        Self {
            snapshot,
            last_other_assessment: 0,
            append_sequences: (1..=latest_append).collect(),
            consumed_inputs: HashSet::new(),
            latest_append,
            generation: 0,
        }
    }

    fn append(
        &mut self,
        turns: &[TurnEntry],
        next_arena_seq: Option<u64>,
        entity: Option<Arc<Entity>>,
    ) -> Result<(), PcsError> {
        let next = self
            .latest_append
            .checked_add(turns.len() as u64)
            .ok_or_else(|| storage_error("memory append sequence exhausted"))?;
        let mut snapshot = (*self.snapshot).clone();
        // Arc<[TurnEntry]> is immutable. Copy the prior bytes unchanged and
        // publish the append as a new snapshot.
        let mut extended = snapshot.frozen_turns.to_vec();
        extended.extend_from_slice(turns);
        snapshot.frozen_turns = Arc::from(extended);
        if let Some(seq) = next_arena_seq {
            snapshot.arena_seq = seq;
        }
        if let Some(entity) = entity {
            snapshot.entities.insert(entity.entity_id.clone(), entity);
        }
        if next > self.latest_append {
            self.append_sequences.extend(self.latest_append + 1..=next);
        }
        self.latest_append = next;
        self.snapshot = Arc::new(snapshot);
        Ok(())
    }
}

// An in-flight prefix belongs to working memory only. Terminal verification
// atomically replaces it with a single frozen turn and one retention job.
struct ConsumedPrefix {
    arena: ArenaKey,
    label: SecurityLabel,
    seq: u64,
    next: usize,
    text: String,
}
struct FastState {
    consumed: BTreeMap<Uuid, ConsumedPrefix>,
    writer: StateWriter<Contexts>,
    dirty_windows: BTreeMap<ArenaKey, UnixMs>,
    new_entities: BTreeMap<EntityId, Arc<Entity>>,
    windows: BTreeMap<ArenaKey, RecentWindow>,
    entities: Entities,
    anchors: BTreeMap<String, Option<EntityId>>,
    verified: HashSet<Uuid>,
    verified_order: VecDeque<Uuid>,
    sources: sources::Archive,
}

impl FastState {
    fn publish(&mut self) {
        let contexts = self
            .windows
            .iter()
            .map(|(key, recent)| (key.clone(), Arc::clone(&recent.snapshot)))
            .collect();
        self.writer.publish(contexts);
    }

    fn replace_profile(&mut self, entity: Arc<Entity>) {
        self.entities.insert(entity.entity_id.clone(), entity);
        self.anchors = anchor_index(&self.entities);
        // Mount the same identity after an administrative change as on restart.
        // A profile may gain an anchor without having been in the old snapshot.
        for (arena, window) in &mut self.windows {
            let snapshot = Arc::make_mut(&mut window.snapshot);
            snapshot.entities = snapshot
                .frozen_turns
                .iter()
                .filter_map(|turn| {
                    known_anchor(
                        &self.entities,
                        &self.anchors,
                        arena,
                        turn.sender_anchor.as_deref()?,
                    )
                })
                .map(|entity| (entity.entity_id.clone(), entity))
                .collect();
        }
        self.publish();
    }

    fn window(&mut self, arena: &ArenaKey) -> &mut RecentWindow {
        self.windows
            .entry(arena.clone())
            .or_insert_with(|| RecentWindow::new(Arc::new(ArenaContextSnapshot::default())))
    }

    fn remember_task(&mut self, id: Uuid) {
        if self.verified_order.len() >= VERIFIED_TASK_WINDOW {
            if let Some(old) = self.verified_order.pop_front() {
                self.verified.remove(&old);
            }
        }
        self.verified.insert(id);
        self.verified_order.push_back(id);
    }
}

struct FastMemory {
    profile_edits: Semaphore,
    reader: StateReader<Contexts>,
    state: Mutex<FastState>,
    appended: Notify,
    persist: Notify,
}

impl FastMemory {
    fn lock(&self) -> MutexGuard<'_, FastState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[derive(Clone)]
pub struct MemoryOrchestrator {
    fast: Arc<FastMemory>,
    ltm: Arc<dyn LongTermMemoryProvider>,
}

fn anchor_index(entities: &Entities) -> BTreeMap<String, Option<EntityId>> {
    let mut index = BTreeMap::<String, Option<EntityId>>::new();
    for entity in entities.values() {
        // Observed identities are local to their originating arena. A matching
        // spelling elsewhere is only a recall clue, never a hard identity link.
        if entity.entity_id.as_ref().starts_with("obs:") {
            continue;
        }
        for spelling in entity.anchor_spellings() {
            index
                .entry(spelling)
                .and_modify(|prior| {
                    if prior.as_ref() != Some(&entity.entity_id) {
                        *prior = None;
                    }
                })
                .or_insert_with(|| Some(entity.entity_id.clone()));
        }
    }
    index
}

fn observed_id(arena: &ArenaKey, anchor: &str) -> EntityId {
    // FNV-1a with a length-prefixed arena, independent of platform and process.
    let mut hash = 0xcbf29ce484222325_u64;
    for byte in (arena.as_ref().len() as u64)
        .to_le_bytes()
        .iter()
        .chain(arena.as_ref().as_bytes())
        .chain(anchor.as_bytes())
    {
        hash = (hash ^ u64::from(*byte)).wrapping_mul(0x100000001b3);
    }
    format!("obs:{hash:016x}").as_str().into()
}

fn known_anchor(
    entities: &Entities,
    anchors: &BTreeMap<String, Option<EntityId>>,
    arena: &ArenaKey,
    raw: &str,
) -> Option<Arc<Entity>> {
    match anchors.get(raw) {
        Some(id) => id.as_ref().and_then(|id| entities.get(id)).cloned(),
        None => entities
            .get(&observed_id(arena, raw))
            .filter(|entity| {
                entity
                    .hard_anchors
                    .get("observed")
                    .is_some_and(|anchor| anchor == raw)
            })
            .cloned(),
    }
}

impl MemoryOrchestrator {
    pub fn new(
        reader: StateReader<Contexts>,
        writer: StateWriter<Contexts>,
        ltm: Arc<dyn LongTermMemoryProvider>,
        entities: Vec<Entity>,
    ) -> Self {
        let entities = entity_map(entities);
        let anchors = anchor_index(&entities);
        let windows = reader
            .load()
            .iter()
            .map(|(key, snapshot)| (key.clone(), RecentWindow::new(Arc::clone(snapshot))))
            .collect();
        Self {
            fast: Arc::new(FastMemory {
                profile_edits: Semaphore::new(1),
                reader,
                state: Mutex::new(FastState {
                    writer,
                    windows,
                    entities,
                    anchors,
                    dirty_windows: BTreeMap::new(),
                    new_entities: BTreeMap::new(),
                    consumed: BTreeMap::new(),
                    verified: HashSet::new(),
                    verified_order: VecDeque::new(),
                    sources: sources::Archive::default(),
                }),
                appended: Notify::new(),
                persist: Notify::new(),
            }),
            ltm,
        }
    }

    /// Commit an administrative edit and update every mounted reference.
    /// Reject ambiguous spellings and attempts to mint or rebind observed IDs.
    pub async fn upsert_profile(
        &self,
        mut entity: Entity,
        db: &SqliteGraphLtm,
    ) -> Result<Option<Arc<Entity>>, PcsError> {
        let _permit = self
            .fast
            .profile_edits
            .acquire()
            .await
            .map_err(storage_error)?;
        {
            let state = self.fast.lock();
            let previous = state.entities.get(&entity.entity_id);
            if entity.entity_id.as_ref().starts_with("obs:") {
                // Descriptive edits are allowed even after registration of
                // the same anchor. The original local identity is immutable.
                if !previous.is_some_and(|old| old.hard_anchors == entity.hard_anchors) {
                    return Ok(None);
                }
            } else if entity.anchor_spellings().any(|spelling| {
                state
                    .anchors
                    .get(&spelling)
                    .is_some_and(|owner| owner.as_ref() != Some(&entity.entity_id))
            }) {
                return Ok(None);
            }
            if let Some(previous) = previous {
                for (scope, facet) in &mut entity.scoped_facets {
                    if let Some(prior) = previous.scoped_facets.get(scope).filter(|prior| {
                        prior.trust == facet.trust
                            && prior.warmth == facet.warmth
                            && prior.facet_summary == facet.facet_summary
                    }) {
                        facet.updated_unix_ms = prior.updated_unix_ms;
                    }
                }
            }
        }
        db.replace_entity(entity.clone()).await?;
        let entity = Arc::new(entity);
        let mut state = self.fast.lock();
        state.new_entities.remove(&entity.entity_id);
        state.replace_profile(entity.clone());
        Ok(Some(entity))
    }

    #[cfg(test)]
    pub(crate) fn contexts(&self) -> StateReader<Contexts> {
        self.fast.reader.clone()
    }

    #[cfg(test)]
    pub(crate) fn percept_sink(&self) -> impl Fn(Arc<StampedPercept>) + Send + Sync + 'static {
        let memory = self.clone();
        move |percept| {
            if let Err(error) = memory.append_percept(&percept) {
                tracing::error!(%error, "failed to append routed percept");
            }
        }
    }

    /// Publish the judge's reading before the executive receives this stimulus.
    /// Each lane can finish independently. Compare against the live window under
    /// its writer lock so an older result cannot undo a newer assessment.
    pub fn observe_other_state(
        &self,
        external: &StampedPercept,
        label: &SecurityLabel,
        impulse: u8,
    ) {
        if external.origin_class != PerceptOriginClass::External || impulse == 1 {
            return;
        }
        let mut state = self.fast.lock();
        let Some(window) = state.windows.get(&external.arena_key) else {
            return;
        };
        if external.arena_seq <= window.last_other_assessment {
            return;
        }
        let current = window.snapshot.inferred_other_state.as_ref();
        let next = if impulse == 0 {
            if current.is_some_and(|old| {
                old.label.integrity > label.integrity
                    || old.label.confidentiality != label.confidentiality
            }) {
                return;
            }
            None
        } else {
            let entity_id = external.sender_anchor.as_deref().and_then(|raw| {
                known_anchor(
                    &window.snapshot.entities,
                    &state.anchors,
                    &external.arena_key,
                    raw,
                )
                .map(|entity| entity.entity_id.clone())
            });
            Some(InferredOtherState {
                entity_id,
                baseline_deviation: (f64::from(impulse) / 4.0).clamp(0.0, 1.0),
                description: match impulse {
                    2 => "语气关切或问题急切",
                    3 => "带有明显情绪波动或紧迫感",
                    _ => "处于强烈情绪冲突或紧急状况",
                }
                .into(),
                label: label.clone(),
            })
        };
        let changed = current != next.as_ref();
        let window = state.window(&external.arena_key);
        window.last_other_assessment = external.arena_seq;
        if changed {
            Arc::make_mut(&mut window.snapshot).inferred_other_state = next;
            state.publish();
        }
    }

    pub fn append_percept(&self, percept: &StampedPercept) -> Result<bool, PcsError> {
        let mut state = self.fast.lock();
        let current = state.window(&percept.arena_key).snapshot.arena_seq;
        if percept.arena_seq <= current {
            return Ok(false);
        }
        if percept.arena_seq != current.saturating_add(1) {
            return Err(storage_error(format!(
                "arena sequence gap: received {} after {current}",
                percept.arena_seq
            )));
        }
        let anchored = percept
            .sender_anchor
            .as_deref()
            .filter(|raw| !raw.trim().is_empty())
            .and_then(|raw| {
                if let Some(entity) =
                    known_anchor(&state.entities, &state.anchors, &percept.arena_key, raw)
                {
                    return Some(entity);
                }
                if (percept.label.integrity == IntegrityLevel::PrincipalVerified
                    && matches!(raw, "cli:principal" | "control:principal"))
                    || state.anchors.contains_key(raw)
                    || percept.origin_class != PerceptOriginClass::External
                {
                    return None;
                }
                let id = observed_id(&percept.arena_key, raw);
                if state.entities.contains_key(&id) {
                    return None;
                }
                let entity = Arc::new(Entity {
                    entity_id: id.clone(),
                    canonical_name: raw.to_owned(),
                    aliases: Vec::new(),
                    hard_anchors: BTreeMap::from([("observed".into(), raw.to_owned())]),
                    baseline_style: String::new(),
                    public_profile: String::new(),
                    scoped_facets: BTreeMap::new(),
                });
                state.entities.insert(id.clone(), entity.clone());
                state.new_entities.insert(id, entity.clone());
                Some(entity)
            });
        let window = state.window(&percept.arena_key);
        let external = percept.origin_class == PerceptOriginClass::External;
        let role = if external {
            TurnRole::User
        } else {
            TurnRole::Summary
        };
        window.append(
            &[TurnEntry {
                observation_kind: percept.observation_kind,
                observation: external.then_some(percept.percept_id),
                attachments: percept.attachments.clone(),
                sender_anchor: percept.sender_anchor.clone(),
                interrupted: false,
                // Idle thoughts, reminders and introspection keep the sequence but
                // never become dialogue history, episode bodies or compaction input.
                internal: !external,
                arena_seq: percept.arena_seq,
                role,
                content: percept.content.clone(),
                label: percept.label.clone(),
                unix_ts: percept.unix_ts,
            }],
            Some(percept.arena_seq),
            anchored,
        )?;
        state
            .dirty_windows
            .insert(percept.arena_key.clone(), percept.unix_ts);
        state.publish();
        drop(state);
        self.fast.persist.notify_one();
        self.fast.appended.notify_one();
        Ok(true)
    }

    /// Append only observed delivery receipts and tool results. Reports without
    /// physical observations do not write any assistant turn.
    #[cfg(test)]
    pub(crate) fn record_outcome(
        &self,
        outcome: &VerifiedOutcome,
    ) -> Result<Vec<TurnEntry>, PcsError> {
        self.record_with_triggers(outcome, &mut Vec::new())
    }

    fn record_with_triggers(
        &self,
        outcome: &VerifiedOutcome,
        trigger_turns: &mut Vec<TurnEntry>,
    ) -> Result<Vec<TurnEntry>, PcsError> {
        let Some(report) = &outcome.report else {
            self.fast.lock().consumed.remove(&outcome.task_id);
            return Ok(Vec::new());
        };
        let mut turns = Vec::new();
        if let Some(receipt) = &report.delivery {
            let heard = receipt
                .delivered_segments
                .iter()
                .map(|segment| segment.text.as_str())
                .collect::<String>();
            if !heard.is_empty() {
                turns.push(TurnEntry {
                    observation_kind: Default::default(),
                    observation: None,
                    attachments: Vec::new(),
                    sender_anchor: None,
                    interrupted: receipt.interrupted,
                    internal: false,
                    arena_seq: outcome.trigger_seq,
                    role: TurnRole::Assistant,
                    content: heard,
                    label: outcome.label.clone(),
                    unix_ts: outcome.unix_ts,
                });
            }
        }
        let mut raw = None;
        if let Some(output) = &report.tool_output {
            let label = outcome.label.combine(&output.label);
            let preview;
            (preview, raw) = sources::tool(&output.content, outcome, &label)?;
            turns.push(TurnEntry {
                observation_kind: Default::default(),
                observation: None,
                attachments: Vec::new(),
                sender_anchor: None,
                interrupted: false,
                internal: false,
                arena_seq: outcome.trigger_seq,
                role: TurnRole::Tool,
                content: preview,
                label,
                unix_ts: outcome.unix_ts,
            });
        }
        let mut state = self.fast.lock();
        state.consumed.remove(&outcome.task_id);
        if turns.is_empty() {
            return Ok(turns);
        }
        if state.verified.contains(&outcome.task_id) {
            return Ok(Vec::new());
        }
        let window = state.window(&outcome.arena_key);
        let history = &window.snapshot.frozen_turns;
        if let Some(end) = history.iter().rposition(|t| {
            matches!(t.role, TurnRole::User | TurnRole::Summary)
                && t.arena_seq <= outcome.trigger_seq
        }) {
            trigger_turns.extend(
                history[..=end]
                    .iter()
                    .rev()
                    .take_while(|t| {
                        t.role == TurnRole::User
                            && !t.internal
                            && t.arena_seq <= outcome.trigger_seq
                            && t.label.can_flow_to(&outcome.label.confidentiality)
                    })
                    .take(4)
                    .cloned(),
            );
            trigger_turns.reverse();
        }
        window.append(&turns, None, None)?;
        state
            .dirty_windows
            .insert(outcome.arena_key.clone(), outcome.unix_ts);
        state.remember_task(outcome.task_id);
        if let Some(source) = raw {
            state.sources.insert(source);
        }
        state.publish();
        drop(state);
        self.fast.persist.notify_one();
        self.fast.appended.notify_one();
        Ok(turns)
    }

    // Both retention and background rebase can create episode/participant
    // edges. Persist any new anchors before either task can reference them.
    async fn flush_entities(&self) -> Result<(), PcsError> {
        let _permit = self
            .fast
            .profile_edits
            .acquire()
            .await
            .map_err(storage_error)?;
        let entities = self.fast.lock().new_entities.clone();
        for (id, entity) in entities {
            self.ltm.upsert_entity((*entity).clone()).await?;
            self.fast.lock().new_entities.remove(&id);
        }
        Ok(())
    }

    // Only the retention loop writes window checkpoints. Snapshot the windows
    // before flushing their participants so every referenced anchor is durable.
    async fn flush_changes(&self) -> Result<(), PcsError> {
        let windows = {
            let state = self.fast.lock();
            state
                .dirty_windows
                .iter()
                .filter_map(|(key, at)| {
                    Some((state.windows.get(key)?.snapshot.clone(), key.clone(), *at))
                })
                .collect::<Vec<_>>()
        };
        self.flush_entities().await?;
        for (snapshot, key, at) in windows {
            self.ltm
                .save_arena_checkpoint(&key, snapshot.arena_seq, &snapshot.frozen_turns, at)
                .await?;
            let mut state = self.fast.lock();
            if state
                .windows
                .get(&key)
                .is_some_and(|window| Arc::ptr_eq(&window.snapshot, &snapshot))
            {
                state.dirty_windows.remove(&key);
            }
        }
        Ok(())
    }
}

impl MemoryQueryPort for MemoryOrchestrator {
    fn delivered_prefixes(
        &self,
        arena: &ArenaKey,
        label: &SecurityLabel,
        through: u64,
    ) -> Vec<String> {
        self.fast
            .lock()
            .consumed
            .values()
            .filter(|p| &p.arena == arena && &p.label == label && p.seq <= through)
            .take(4)
            .map(|p| p.text.chars().take(1024).collect())
            .collect()
    }
    fn source_page(
        &self,
        arena: &ArenaKey,
        label: &SecurityLabel,
        through: u64,
        reference: &str,
    ) -> Option<pcs_core::ports::SourcePage> {
        let (page, since) = self
            .fast
            .lock()
            .sources
            .read(arena, label, through, reference)?;
        self.ltm.source_current(arena, label, since).then_some(page)
    }

    fn recall_bundle<'a>(
        &'a self,
        query: &'a RecallQuery<'a>,
    ) -> BoxFuture<'a, Result<RecallBundle, PcsError>> {
        self.ltm.recall_bundle(query)
    }
    fn recall_l1<'a>(
        &'a self,
        query: &'a RecallQuery<'a>,
    ) -> BoxFuture<'a, Result<Vec<RecalledEpisode>, PcsError>> {
        self.ltm.recall(query)
    }

    fn wait_for_arena_seq<'a>(
        &'a self,
        arena: &'a ArenaKey,
        target_seq: u64,
        timeout: Duration,
    ) -> BoxFuture<'a, bool> {
        Box::pin(async move {
            let mut watch = self.fast.reader.subscribe();
            let wait = async {
                loop {
                    let current = self
                        .fast
                        .reader
                        .load()
                        .get(arena)
                        .map_or(0, |snapshot| snapshot.arena_seq);
                    if current >= target_seq {
                        return true;
                    }
                    if watch.changed().await.is_err() {
                        return false;
                    }
                }
            };
            tokio::time::timeout(timeout, wait).await.unwrap_or(false)
        })
    }
}

pub struct CompactionPlan {
    origin: Weak<FastMemory>,
    arena: ArenaKey,
    generation: u64,
    prefix_end_append: u64,
    compacted_up_to_seq: u64,
    turns: Arc<[TurnEntry]>,
}

impl CompactionPlan {
    pub fn turns(&self) -> &[TurnEntry] {
        &self.turns
    }

    fn label(&self) -> Result<SecurityLabel, PcsError> {
        let mut turns = self.turns.iter();
        let first = turns
            .next()
            .ok_or_else(|| storage_error("empty rebase prefix"))?;
        Ok(turns.fold(first.label.clone(), |label, turn| {
            label.combine(&turn.label)
        }))
    }
}

impl MemoryOrchestrator {
    pub fn prepare_compaction(&self, arena: &ArenaKey) -> Option<CompactionPlan> {
        let state = self.fast.lock();
        let window = state.windows.get(arena)?;
        if window.snapshot.frozen_turns.len() < WINDOW_HIGH_WATER {
            return None;
        }
        let turns = Arc::<[TurnEntry]>::from(&window.snapshot.frozen_turns[..REBASE_PREFIX]);
        let compacted_up_to_seq = turns.iter().map(|turn| turn.arena_seq).max()?;
        Some(CompactionPlan {
            origin: Arc::downgrade(&self.fast),
            arena: arena.clone(),
            generation: window.generation,
            prefix_end_append: *window.append_sequences.get(REBASE_PREFIX - 1)?,
            compacted_up_to_seq,
            turns,
        })
    }

    fn commit_compaction(&self, plan: &CompactionPlan, mut view: Value) -> Result<bool, PcsError> {
        if !Weak::ptr_eq(&plan.origin, &Arc::downgrade(&self.fast)) {
            return Ok(false);
        }
        let label = plan.label()?;
        let source = sources::prefix(plan, &label)?;
        if let Some(source) = &source {
            view["introspect.query"] = Value::String(source.reference());
        }
        let content = view.to_string();
        let summary = TurnEntry {
            observation_kind: Default::default(),
            observation: None,
            attachments: plan
                .turns
                .iter()
                .filter(|turn| !turn.internal)
                .flat_map(|turn| turn.attachments.iter().cloned())
                .collect(),
            sender_anchor: None,
            interrupted: false,
            // A prefix of internal stimuli only folds into an equally internal marker.
            internal: plan.turns.iter().all(|turn| turn.internal),
            arena_seq: plan.compacted_up_to_seq,
            role: TurnRole::Summary,
            content,
            label,
            unix_ts: plan
                .turns
                .iter()
                .map(|turn| turn.unix_ts)
                .max()
                .ok_or_else(|| storage_error("empty rebase prefix"))?,
        };

        let mut state = self.fast.lock();
        let Some(window) = state.windows.get_mut(&plan.arena) else {
            return Ok(false);
        };
        if window.generation != plan.generation {
            return Ok(false);
        }
        let cut = window
            .append_sequences
            .partition_point(|sequence| *sequence <= plan.prefix_end_append);
        if cut != plan.turns.len() {
            return Ok(false);
        }
        let next = window
            .generation
            .checked_add(1)
            .ok_or_else(|| storage_error("memory rebase generation exhausted"))?;
        let mut snapshot = (*window.snapshot).clone();
        let mut rebased = vec![summary];
        // Preserve every append after the captured prefix, including late receipts
        // referring to an ingress sequence at or below compacted_up_to_seq.
        rebased.extend_from_slice(&snapshot.frozen_turns[cut..]);
        snapshot.frozen_turns = Arc::from(rebased);
        window
            .append_sequences
            .splice(..cut, [plan.prefix_end_append]);
        window.generation = next;
        window.consumed_inputs.retain(|seq| {
            snapshot
                .frozen_turns
                .iter()
                .any(|t| t.role == TurnRole::User && t.arena_seq == *seq)
        });
        let updated_at = snapshot
            .frozen_turns
            .iter()
            .map(|t| t.unix_ts)
            .max()
            .ok_or_else(|| storage_error("missing rebased summary"))?;
        window.snapshot = Arc::new(snapshot);
        if let Some(source) = source {
            state.sources.insert(source);
        }
        state.dirty_windows.insert(plan.arena.clone(), updated_at);
        state.publish();
        self.fast.persist.notify_one();
        Ok(true)
    }

    /// A rebase may preserve evidence. Only a deliberate decision can adopt
    /// a purpose. Neither the selector nor a quoted speaker can issue one.
    pub async fn compact_arena(
        &self,
        arena: &ArenaKey,
        summarizer: &dyn GeneratorPort,
        cancel: CancellationToken,
    ) -> Result<bool, PcsError> {
        let Some(plan) = self.prepare_compaction(arena) else {
            return Ok(false);
        };
        if cancel.is_cancelled() {
            return Ok(false);
        }
        let current = |t: &TurnEntry| self.ltm.source_current(arena, &t.label, t.unix_ts);
        let dialogue = excerpts::Transcript::new(plan.turns().iter().filter(|t| current(t)));
        if dialogue.turns.is_empty() {
            return self.commit_compaction(&plan, json!({}));
        }
        let selected = if let Some(complete) = dialogue.complete() {
            complete
        } else {
            let (prompt, schema) = dialogue.request()?;
            let attachments = dialogue
                .turns
                .iter()
                .flat_map(|turn| turn.attachments.iter().cloned())
                .collect::<Vec<_>>();
            let input = GeneratorInput {
                attachments: &attachments,
                task: ModelTaskRole::MemoryCompactor,
                prompt: &prompt,
                segments: None,
                response_schema: Some(&schema),
            };
            let result = tokio::select! {
                biased;
                () = cancel.cancelled() => return Ok(false),
                result = summarizer.generate(&input, QoSClass::Background, cancel.clone()) => result?,
            };
            dialogue.select(&result.text)?
        };
        if !selected.groups.is_empty() {
            self.flush_entities().await?;
        }
        if cancel.is_cancelled()
            || !dialogue.turns.iter().all(|t| current(t))
            || !self.commit_compaction(&plan, selected.view)?
        {
            return Ok(false);
        }
        // The choice depended on the entire prefix. Keep its joined label,
        // even when a particular group contains only lower-clearance lines.
        let label = plan.label()?;
        for group in selected.groups {
            if !group.turns.iter().all(|t| current(t)) {
                continue;
            }
            let Some(at) = group.turns.iter().map(|t| t.unix_ts).max() else {
                continue;
            };
            let entity_ids = self.speakers(arena, group.turns.into_iter());
            // Verbatim private words are sealed. Never let a summary judge
            // silently authorize a transcript for another conversation.
            let disclosure = if label.confidentiality == ConfidentialityScope::Public {
                Disclosure::Shareable
            } else {
                Disclosure::Sealed
            };
            self.ltm
                .store_episode(LongTermEpisode {
                    attachments: Vec::new(),
                    episode_id: Uuid::now_v7(),
                    arena_key: arena.clone(),
                    label: label.clone(),
                    source: EpisodeSource::SelfInferred,
                    confidence: 0.65,
                    base_salience: 0.65,
                    content: group.content,
                    embedding: None,
                    created_unix_ms: at,
                    valid_from_unix_ms: at,
                    entity_ids,
                    disclosure,
                    disclosure_source: DisclosureSource::Default,
                })
                .await?;
        }
        Ok(true)
    }
}

/// Hosted memory tasks share the fast state but keep classification, embedding and
/// compaction behind the core Ports.
pub struct MemoryRuntime {
    pub configuration: StateReader<RuntimeSnapshot>,
    pub control: Arc<SubscriberMailbox>,
    pub judge: Arc<dyn JudgePort>,
    pub embedder: Arc<dyn EmbeddingPort>,
    pub summarizer: Arc<dyn GeneratorPort>,
    pub shutdown: CancellationToken,
}

struct VerifiedTurns {
    arena: ArenaKey,
    episode_input: StampedPercept,
    turns: Vec<TurnEntry>,
}

impl VerifiedTurns {
    fn from_outcome(outcome: &VerifiedOutcome, mut turns: Vec<TurnEntry>) -> Option<Self> {
        turns.retain(|turn| !turn.internal);
        let mut observed = turns.iter();
        let first = observed.next()?;
        let label = observed.fold(first.label.clone(), |label, turn| {
            label.combine(&turn.label)
        });
        let content = turns
            .iter()
            .map(|turn| {
                let role = match turn.role {
                    TurnRole::User => format!(
                        "user:{}",
                        turn.sender_anchor.as_deref().unwrap_or("unknown")
                    ),
                    TurnRole::Assistant => "assistant".into(),
                    TurnRole::Tool => "tool".into(),
                    TurnRole::Summary => "summary".into(),
                };
                match turn.observation_kind.provenance() {
                    Some(via) => format!("[{role}] [{via}] {}", turn.content),
                    None => format!("[{role}] {}", turn.content),
                }
            })
            .collect::<Vec<_>>()
            .join("\n");
        Some(Self {
            arena: outcome.arena_key.clone(),
            episode_input: StampedPercept {
                observation_kind: Default::default(),
                attachments: turns
                    .iter()
                    .flat_map(|turn| turn.attachments.iter().cloned())
                    .collect(),
                percept_id: Uuid::now_v7(),
                arena_key: outcome.arena_key.clone(),
                arena_seq: outcome.trigger_seq,
                sender_anchor: None,
                origin_class: PerceptOriginClass::InternalIntrospection,
                label,
                content,
                mono_ts: outcome.mono_ts,
                unix_ts: outcome.unix_ts,
            },
            turns,
        })
    }
}

impl MemoryOrchestrator {
    pub async fn run(&self, runtime: MemoryRuntime) -> Result<(), PcsError> {
        let (jobs, mut pending) = mpsc::channel(32);
        let stop_compaction = runtime.shutdown.child_token();
        let stop_intake = stop_compaction.clone();
        let shutdown = &runtime.shutdown;
        let control = &runtime.control;
        let intake = async move {
            let _finished = stop_intake.drop_guard();
            loop {
                let event = tokio::select! {
                    biased;
                    () = shutdown.cancelled() => return Ok(()),
                    event = control.recv() => event,
                };
                match event.as_deref() {
                    Some(ControlEvent::PrefixVerified {
                        task_id,
                        arena,
                        label,
                        trigger_seq,
                        index,
                        text,
                    }) => {
                        let mut state = self.fast.lock();
                        if state.verified.contains(task_id)
                            || (state.consumed.len() >= 128
                                && !state.consumed.contains_key(task_id))
                        {
                            continue;
                        }
                        if *index == 0 {
                            state
                                .consumed
                                .entry(*task_id)
                                .or_insert_with(|| ConsumedPrefix {
                                    arena: arena.clone(),
                                    label: label.clone(),
                                    seq: *trigger_seq,
                                    next: 0,
                                    text: String::new(),
                                });
                        }
                        if let Some(p) = state.consumed.get_mut(task_id).filter(|p| {
                            p.next == *index
                                && &p.arena == arena
                                && &p.label == label
                                && p.seq == *trigger_seq
                                && p.text.len() + text.len() <= 65536
                        }) {
                            p.next += 1;
                            p.text.push_str(text);
                        }
                    }
                    Some(ControlEvent::OutcomeVerified(outcome)) => {
                        let mut triggers = Vec::new();
                        let receipts = self.record_with_triggers(outcome, &mut triggers)?;
                        if !receipts.is_empty() {
                            jobs.send((outcome.clone(), triggers, receipts))
                                .await
                                .map_err(storage_error)?;
                        }
                    }
                    Some(_) => {}
                    None => return Ok(()),
                }
            }
        };
        let retain = async {
            loop {
                let job = tokio::select! {
                    work = pending.recv() => work,
                    () = self.fast.persist.notified() => { self.flush_changes().await?; continue; }
                };
                self.flush_changes().await?;
                let Some((outcome, mut triggers, receipts)) = job else {
                    return Ok(());
                };
                {
                    let mut state = self.fast.lock();
                    let consumed = &state.window(&outcome.arena_key).consumed_inputs;
                    triggers.retain(|turn| !consumed.contains(&turn.arena_seq));
                }
                triggers.extend(receipts);
                let Some(work) = VerifiedTurns::from_outcome(&outcome, triggers) else {
                    continue;
                };
                let cancel = runtime.shutdown.child_token();
                let origin = pcs_core::bus::RequestOrigin::new(
                    &work.arena,
                    outcome.trigger_seq,
                    &work.episode_input.label,
                    None,
                    Some(outcome.task_id),
                );
                let result = origin
                    .scope(self.retain_verified(work, &runtime, cancel))
                    .await;
                if let Err(error) = result {
                    tracing::warn!(%error, "verified turn was not retained in long-term memory");
                }
            }
        };
        let rebase = async {
            loop {
                let keys = self.fast.reader.load().keys().cloned().collect::<Vec<_>>();
                let mut changed = false;
                for arena in &keys {
                    if stop_compaction.is_cancelled() {
                        return Ok(());
                    }
                    let result = self
                        .compact_arena(
                            arena,
                            runtime.summarizer.as_ref(),
                            stop_compaction.child_token(),
                        )
                        .await;
                    match result {
                        Ok(compacted) => changed |= compacted,
                        Err(error) => tracing::warn!(%error, "conversation rebase rejected"),
                    }
                }
                if !changed {
                    tokio::select! {
                        biased;
                        () = stop_compaction.cancelled() => return Ok(()),
                        () = self.fast.appended.notified() => {},
                    }
                }
            }
        };
        let joined: Result<_, PcsError> = tokio::try_join!(intake, retain, rebase);
        joined?;
        self.flush_changes().await
    }

    // A hard participant edge records a speaker, not the subject of their
    // claims. Display names and aliases remain soft query seeds in ranked().
    fn speakers<'a>(
        &self,
        arena: &ArenaKey,
        turns: impl Iterator<Item = &'a TurnEntry>,
    ) -> Vec<EntityId> {
        let state = self.fast.lock();
        turns
            .filter(|t| t.role == TurnRole::User && !t.internal)
            .filter_map(|t| {
                known_anchor(
                    &state.entities,
                    &state.anchors,
                    arena,
                    t.sender_anchor
                        .as_deref()
                        .filter(|s| !s.trim().is_empty())?,
                )
            })
            .map(|e| e.entity_id.clone())
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect()
    }

    async fn retain_verified(
        &self,
        work: VerifiedTurns,
        runtime: &MemoryRuntime,
        cancel: CancellationToken,
    ) -> Result<(), PcsError> {
        const MIN_SALIENCE: f64 = 0.50;
        let config = runtime.configuration.load();
        let mut replacements = BTreeMap::new();
        let mut actions = vec![memory_action(
            "memory.retain",
            "保留新事实，不撤销旧记录".into(),
            IntegrityLevel::UntrustedExternal,
        )];
        {
            let query = RecallQuery {
                attachments: &work.episode_input.attachments,
                arena_key: &work.arena,
                clearance: &work.episode_input.label.confidentiality,
                text: &work.episode_input.content,
                limit: 4,
                now: work.episode_input.unix_ts,
                viewer_integrity: work.episode_input.label.integrity,
                // Released copies must never make a less private source invalidate history.
                mode: RecallMode::Strict,
            };
            for candidate in self.ltm.conflict_candidates(&query).await? {
                // A more private source cannot rewrite less private history.
                if work.episode_input.label.integrity >= candidate.label.integrity
                    && candidate.label.confidentiality == work.episode_input.label.confidentiality
                {
                    let action = format!("memory.invalidate/{}", candidate.episode_id);
                    actions.push(memory_action(
                        &action,
                        format!("若新事实明确否定此旧记录则撤销：{}", candidate.content),
                        candidate.label.integrity,
                    ));
                    replacements.insert(action, candidate.episode_id);
                }
            }
        }
        let inputs = std::slice::from_ref(&work.episode_input);
        let input = JudgeInput {
            assess_reception: false,
            persona: &config.persona,
            frozen_turns: &work.turns,
            percepts: inputs,
            actions: &actions,
        };
        let verdict = runtime
            .judge
            .evaluate(
                ModelTaskRole::MemoryRetentionJudge,
                &input,
                QoSClass::Background,
            )
            .await?;
        if verdict.gear == Gear::Gear0 || !(MIN_SALIENCE..=1.0).contains(&verdict.salience) {
            return Ok(());
        }
        let replacement = verdict
            .preferred_action_id
            .as_ref()
            .filter(|_| {
                verdict.action_confidence.is_finite()
                    && verdict.action_confidence >= config.config.system_one.confidence_high
            })
            .and_then(|id| replacements.get(id.as_ref()))
            .copied();
        let vector = runtime
            .embedder
            .embed_media(
                &work.episode_input.content,
                &work.episode_input.attachments,
                QoSClass::Background,
                cancel,
            )
            .await?;
        let source = if work.turns.iter().any(|turn| turn.role == TurnRole::Tool) {
            EpisodeSource::ToolVerified
        } else {
            EpisodeSource::DirectObserved
        };
        let (disclosure, disclosure_source) = decide_disclosure(
            runtime.judge.as_ref(),
            &config,
            &work.episode_input.label,
            source,
            &work.turns,
            inputs,
        )
        .await;
        let now = work.episode_input.unix_ts;
        let entity_ids = self.speakers(&work.arena, work.turns.iter());
        self.ltm
            .store_episode(LongTermEpisode {
                attachments: work.episode_input.attachments,
                episode_id: work.episode_input.percept_id,
                arena_key: work.arena.clone(),
                label: work.episode_input.label,
                source,
                confidence: verdict.salience,
                base_salience: verdict.salience,
                content: work.episode_input.content,
                embedding: Some(vector),
                created_unix_ms: now,
                valid_from_unix_ms: now,
                entity_ids,
                disclosure,
                disclosure_source,
            })
            .await?;
        self.fast.lock().window(&work.arena).consumed_inputs.extend(
            work.turns
                .iter()
                .filter(|t| t.role == TurnRole::User)
                .map(|t| t.arena_seq),
        );
        if let Some(id) = replacement {
            self.ltm.invalidate_episode(id, now).await?;
        }
        Ok(())
    }
}

/// Write-time disclosure choices offered to the retention judge.
const DISCLOSURE_ACTIONS: [(Disclosure, &str, &str); 3] = [
    (
        Disclosure::Shareable,
        "memory.disclose/shareable",
        "可以在任何场合提及：对方希望别人怎么称呼自己、公开身份、公开的爱好；对方明确说过可以告诉别人的内容。",
    ),
    (
        Disclosure::Discretionary,
        "memory.disclose/discretionary",
        "可以在可信的群聊里自行判断是否提及，不主动在公开场合说：一般的生活近况、普通偏好。",
    ),
    (
        Disclosure::Sealed,
        "memory.disclose/sealed",
        "只在原场合提及：秘密、健康、财务、人际矛盾、隐私细节；对方明确要求别告诉别人的内容。",
    ),
];

/// Decide where a newly stored episode may later be mentioned. Public episodes need
/// no judgment; a confident judge choice wins; otherwise the source decides.
/// Judge failures fall back as well, so retention itself never fails here.
async fn decide_disclosure(
    judge: &dyn JudgePort,
    configuration: &RuntimeSnapshot,
    label: &SecurityLabel,
    source: EpisodeSource,
    frozen_turns: &[TurnEntry],
    percepts: &[StampedPercept],
) -> (Disclosure, DisclosureSource) {
    if label.confidentiality == ConfidentialityScope::Public {
        return (Disclosure::Shareable, DisclosureSource::Default);
    }
    let actions = DISCLOSURE_ACTIONS
        .iter()
        .map(|(_, id, description)| {
            memory_action(id, (*description).into(), IntegrityLevel::UntrustedExternal)
        })
        .collect::<Vec<_>>();
    let input = JudgeInput {
        assess_reception: false,
        persona: &configuration.persona,
        frozen_turns,
        percepts,
        actions: &actions,
    };
    match judge
        .evaluate(
            ModelTaskRole::MemoryRetentionJudge,
            &input,
            QoSClass::Background,
        )
        .await
    {
        Ok(verdict) => {
            let confident = verdict.action_confidence.is_finite()
                && verdict.action_confidence >= configuration.config.system_one.confidence_high;
            let chosen = verdict
                .preferred_action_id
                .as_ref()
                .filter(|_| confident)
                .and_then(|id| {
                    DISCLOSURE_ACTIONS
                        .iter()
                        .find(|(_, action, _)| id.as_ref() == *action)
                });
            if let Some((tier, _, _)) = chosen {
                return (*tier, DisclosureSource::Judge);
            }
        }
        Err(error) => tracing::warn!(%error, "disclosure judge failed; using the source default"),
    }
    let fallback = match source {
        EpisodeSource::DirectObserved | EpisodeSource::ToolVerified => Disclosure::Discretionary,
        EpisodeSource::SelfInferred | EpisodeSource::SocialHearsay => Disclosure::Sealed,
    };
    (fallback, DisclosureSource::Default)
}

fn memory_action(id: &str, description: String, min_integrity: IntegrityLevel) -> ActionDescriptor {
    ActionDescriptor {
        action_id: id.into(),
        description,
        parameters_schema: Value::Null,
        min_integrity,
        track_id: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pcs_core::{
        clock::{MonoMs, TokioWallClock},
        ports::{GenerationOutput, SegmentStream},
        schema::{ActionExecutionReport, DeliveryReceipt, PerformativeSegment, ToolOutput},
        state::create_state_slot,
    };

    use pcs_core::schema::{EntityFacet, TemporalGoal};

    struct FixedEmbedder;

    impl EmbeddingPort for FixedEmbedder {
        fn embed<'a>(
            &'a self,
            _text: &'a str,
            _qos: QoSClass,
            _cancel: CancellationToken,
        ) -> BoxFuture<'a, Result<Vec<f32>, PcsError>> {
            Box::pin(async { Ok(vec![1.0, 0.0]) })
        }
    }

    #[derive(Default)]
    struct DelayedSummary {
        in_progress: Notify,
        release: Notify,
    }

    impl GeneratorPort for DelayedSummary {
        fn generate<'a>(
            &'a self,
            input: &'a GeneratorInput<'a>,
            _qos: QoSClass,
            _cancel: CancellationToken,
        ) -> BoxFuture<'a, Result<GenerationOutput, PcsError>> {
            Box::pin(async move {
                assert!(input.prompt.contains("turn-30"));
                assert!(!input.prompt.contains("turn-31"));
                self.in_progress.notify_one();
                self.release.notified().await;
                Ok(GenerationOutput {
                    text: json!({
                        "topics":[{"cue":"无权新增约定","lines":[30,1,30]},{"cue":"旧事","lines":[19]},{"cue":"旁证","lines":[19,7]}]
                    })
                    .to_string(),
                    usage_tokens: 0,
                })
            })
        }

        fn stream<'a>(
            &'a self,
            _input: &'a GeneratorInput<'a>,
            _qos: QoSClass,
            _cancel: CancellationToken,
        ) -> BoxFuture<'a, Result<SegmentStream, PcsError>> {
            Box::pin(async {
                Err(PcsError::Config(
                    "test summarizer supports complete output only".into(),
                ))
            })
        }
    }

    async fn graph_ltm(path: std::path::PathBuf) -> Result<SqliteGraphLtm, PcsError> {
        SqliteGraphLtm::open(
            SqliteOptions {
                path,
                embedding_model_id: "fixed".into(),
                embedding_dim: 2,
                read_connections: 2,
            },
            SeedLoreFile::default(),
            Arc::new(FixedEmbedder),
            Arc::new(TokioWallClock::new()),
        )
        .await
    }

    fn public_label() -> SecurityLabel {
        SecurityLabel {
            integrity: IntegrityLevel::PrincipalVerified,
            confidentiality: ConfidentialityScope::Public,
        }
    }

    fn percept(arena: &ArenaKey, seq: u64) -> StampedPercept {
        StampedPercept {
            observation_kind: Default::default(),
            attachments: Vec::new(),
            percept_id: Uuid::from_u128(u128::from(seq)),
            arena_key: arena.clone(),
            arena_seq: seq,
            sender_anchor: None,
            origin_class: PerceptOriginClass::External,
            label: public_label(),
            content: format!("turn-{seq}"),
            mono_ts: MonoMs(seq),
            unix_ts: UnixMs(seq as i64),
        }
    }

    #[tokio::test]
    async fn test_compaction_rebase_preserves_concurrent_appends(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let directory = tempfile::tempdir()?;
        let db = Arc::new(graph_ltm(directory.path().join("memory.sqlite3")).await?);
        let (reader, writer) = create_state_slot(Contexts::new());
        let mut keeper = test_entity("keeper", "Keeper");
        keeper
            .hard_anchors
            .insert("platform".into(), "friend".into());
        db.upsert_entity(keeper.clone()).await?;
        let memory = MemoryOrchestrator::new(reader, writer, db.clone(), vec![keeper.clone()]);
        let arena = ArenaKey::from("room");
        let private = SecurityLabel {
            confidentiality: ConfidentialityScope::PrincipalPrivate,
            integrity: IntegrityLevel::TrustedPeer,
        };
        for seq in 1..=45 {
            let mut input = percept(&arena, seq);
            if seq == 2 {
                input.content = "提及 Keeper，但没有发言人锚点".repeat(40);
            }
            if seq == 1 {
                input.sender_anchor = Some("friend".into());
                input.label = private.clone();
            }
            assert!(memory.append_percept(&input)?);
        }
        let before = memory
            .contexts()
            .load()
            .get(&arena)
            .cloned()
            .ok_or("missing initial window")?;
        let before_bytes = serde_json::to_vec(&before.frozen_turns)?;

        let generator = Arc::new(DelayedSummary::default());
        let worker_generator = Arc::clone(&generator);
        let worker_memory = memory.clone();
        let worker_arena = arena.clone();
        let job = tokio::spawn(async move {
            worker_memory
                .compact_arena(
                    &worker_arena,
                    worker_generator.as_ref(),
                    CancellationToken::new(),
                )
                .await
        });
        tokio::time::timeout(Duration::from_secs(2), generator.in_progress.notified()).await?;

        for seq in 46..=60 {
            assert!(memory.append_percept(&percept(&arena, seq))?);
        }
        assert!(
            memory
                .wait_for_arena_seq(&arena, 60, Duration::from_millis(50))
                .await
        );
        assert!(
            !memory
                .wait_for_arena_seq(&arena, 61, Duration::from_millis(2))
                .await
        );
        let raw = json!({"data":"多字节内容".repeat(512)});
        let scoped = ConfidentialityScope::ArenaScoped(arena.clone());
        let late = VerifiedOutcome {
            cancelled: false,
            task_id: Uuid::now_v7(),
            arena_key: arena.clone(),
            trigger_seq: 12,
            label: public_label(),
            succeeded: false,
            mono_ts: MonoMs(61),
            unix_ts: UnixMs(61),
            report: Some(ActionExecutionReport {
                delivery: Some(DeliveryReceipt {
                    delivered_segments: ["第一句。", "第二句。"]
                        .iter()
                        .map(|text| PerformativeSegment {
                            text: (*text).into(),
                            affect_tag: None,
                        })
                        .collect(),
                    interrupted: true,
                }),
                tool_output: Some(ToolOutput {
                    content: raw.clone(),
                    label: SecurityLabel {
                        integrity: IntegrityLevel::UntrustedExternal,
                        confidentiality: scoped.clone(),
                    },
                }),
                summary: Some("未播出的草稿".into()),
            }),
        };
        let new_turns = memory.record_outcome(&late)?;
        assert_eq!(new_turns.len(), 2);
        assert!(memory.record_outcome(&late)?.is_empty());
        let reference = format!("pcs-source:{}:0", late.task_id);
        let label = &new_turns[1].label;
        assert!(memory
            .source_page(&arena, &public_label(), 60, &reference)
            .is_none());
        assert!(memory
            .source_page(
                &arena,
                &SecurityLabel {
                    integrity: IntegrityLevel::TrustedPeer,
                    confidentiality: scoped.clone()
                },
                60,
                &reference
            )
            .is_none());
        assert!(memory
            .source_page(&"other".into(), label, 60, &reference)
            .is_none());
        assert!(memory.source_page(&arena, label, 11, &reference).is_none());
        let mut next = Some(reference);
        let mut full = String::new();
        while let Some(key) = next {
            let page = memory
                .source_page(&arena, label, 60, &key)
                .ok_or("missing source")?;
            assert!(page.text.len() <= 2048);
            full.push_str(&page.text);
            next = page.next;
        }
        assert_eq!(serde_json::from_str::<Value>(&full)?, raw);
        let extended = memory
            .contexts()
            .load()
            .get(&arena)
            .cloned()
            .ok_or("missing extended window")?;
        assert_eq!(
            serde_json::to_vec(&extended.frozen_turns[..45])?,
            before_bytes
        );
        assert_eq!(serde_json::to_vec(&before.frozen_turns)?, before_bytes);

        generator.release.notify_one();
        assert!(tokio::time::timeout(Duration::from_secs(2), job).await???);
        let rebased = memory
            .contexts()
            .load()
            .get(&arena)
            .cloned()
            .ok_or("missing rebased window")?;
        assert_eq!(rebased.arena_seq, 60);
        assert_eq!(rebased.frozen_turns.len(), 33);
        assert_eq!(rebased.frozen_turns[0].role, TurnRole::Summary);
        assert_eq!(rebased.frozen_turns[0].arena_seq, 30);
        assert!(
            !rebased.frozen_turns[0].content.contains("pcs-source:"),
            "mixed labels"
        );
        assert!(rebased.frozen_turns[1..31]
            .iter()
            .map(|turn| turn.arena_seq)
            .eq(31..=60));
        assert_eq!(rebased.frozen_turns[31].arena_seq, 12);
        assert_eq!(rebased.frozen_turns[31].content, "第一句。第二句。");
        assert!(!rebased
            .frozen_turns
            .iter()
            .any(|turn| turn.content.contains("未播出的草稿")));
        assert_eq!(rebased.frozen_turns[32].role, TurnRole::Tool);
        assert!(rebased.frozen_turns[32].content.len() <= TOOL_WINDOW_BYTES);
        assert!(rebased.frozen_turns[32]
            .content
            .contains(&late.task_id.to_string()));
        assert_eq!(
            rebased.frozen_turns[32].label.integrity,
            IntegrityLevel::UntrustedExternal
        );
        let stored = db.store.snapshot().await?;
        assert_eq!(stored.episodes.len(), 3);
        assert!(stored.episodes.iter().all(|r| matches!(
            r.episode.source,
            EpisodeSource::SelfInferred
        ) && r.episode.label == private
            && r.episode.base_salience == 0.65
            && r.episode.embedding.as_ref().is_some_and(|v| v.len() == 2)));
        assert!(stored
            .episodes
            .iter()
            .all(|row| row.episode.disclosure == Disclosure::Sealed
                && row.episode.disclosure_source == DisclosureSource::Default));
        let attributed = stored
            .episodes
            .iter()
            .find(|r| r.episode.content.contains("turn-30"))
            .ok_or("missing group")?;
        assert_eq!(attributed.episode.entity_ids, [keeper.entity_id.clone()]);
        assert!(attributed.episode.content.contains("turn-1"));
        assert!(!attributed.episode.content.contains("friend"));
        assert!(stored
            .episodes
            .iter()
            .filter(|r| r.episode.episode_id != attributed.episode.episode_id)
            .all(|r| r.episode.entity_ids.is_empty()));
        assert_eq!(
            stored
                .episodes
                .iter()
                .filter(|r| r.episode.content.contains("turn-19"))
                .count(),
            1
        );
        let unchanged = stored
            .entities
            .iter()
            .find(|e| e.entity_id == keeper.entity_id)
            .ok_or("missing participant")?;
        assert!(unchanged.scoped_facets.is_empty());
        drop(memory);
        Arc::try_unwrap(db)
            .map_err(|_| "memory store still shared")?
            .close()
            .await;
        Ok(())
    }

    #[tokio::test]
    async fn candidate_checks_do_not_rehearse_and_ranking_can_abstain(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("candidate.sqlite3");
        let db = graph_ltm(path.clone()).await?;
        let arena = ArenaKey::from("scope");
        let clearance = ConfidentialityScope::Public;
        let visible = Uuid::now_v7();
        for (id, scope, vector, text) in [
            (visible, clearance.clone(), vec![0., 1.], "immutable proof"),
            (
                Uuid::now_v7(),
                clearance.clone(),
                vec![-1., 0.],
                "other observation",
            ),
            (
                Uuid::now_v7(),
                ConfidentialityScope::PrincipalPrivate,
                vec![1., 0.],
                "private record",
            ),
        ] {
            db.store_episode(LongTermEpisode {
                attachments: vec![],
                episode_id: id,
                arena_key: arena.clone(),
                label: SecurityLabel {
                    integrity: IntegrityLevel::TrustedPeer,
                    confidentiality: scope,
                },
                source: EpisodeSource::DirectObserved,
                confidence: 1.,
                base_salience: 1.,
                content: text.into(),
                embedding: Some(vector),
                created_unix_ms: UnixMs(10),
                valid_from_unix_ms: UnixMs(10),
                entity_ids: vec![],
                disclosure: Disclosure::Shareable,
                disclosure_source: DisclosureSource::Default,
            })
            .await?;
        }
        let query = RecallQuery {
            attachments: &[],
            arena_key: &arena,
            clearance: &clearance,
            text: "immutable",
            limit: 5,
            now: UnixMs(20),
            viewer_integrity: IntegrityLevel::TrustedPeer,
            mode: RecallMode::Disclosure,
        };
        let fetch = |db: &SqliteGraphLtm| {
            db.cache
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .episodes[&visible]
                .access_count
        };
        let initial = fetch(&db);
        for _ in 0..10 {
            let matches = db.conflict_candidates(&query).await?;
            assert_eq!(matches.len(), 1);
            assert_eq!(matches[0].episode_id, visible);
        }
        assert_eq!(fetch(&db), initial);
        let strict = RecallQuery {
            mode: RecallMode::Strict,
            ..query
        };
        assert_eq!(db.recall(&strict).await?.len(), 1);
        assert_eq!(fetch(&db), initial + 1);
        let miss = RecallQuery {
            text: "xyz",
            ..strict
        };
        assert!(db.recall(&miss).await?.is_empty());
        let browse = RecallQuery { text: "", ..strict };
        assert_eq!(db.inspect_recall(&browse, false).await?.hits.len(), 2);
        db.close().await;
        let db = graph_ltm(path).await?;
        assert_eq!(fetch(&db), initial + 1);
        db.close().await;
        Ok(())
    }

    #[tokio::test]
    async fn committed_invalidation_updates_sqlite_and_prefilter_before_ack(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("persistent.sqlite3");
        let db = graph_ltm(path.clone()).await?;
        let private = Uuid::now_v7();
        let visible = Uuid::now_v7();
        let arena = ArenaKey::from("b");
        for (id, scope, text) in [
            (
                private,
                ConfidentialityScope::ArenaScoped("a".into()),
                "secret",
            ),
            (visible, ConfidentialityScope::Public, "visible"),
        ] {
            db.store_episode(LongTermEpisode {
                attachments: Vec::new(),
                episode_id: id,
                arena_key: arena.clone(),
                label: SecurityLabel {
                    integrity: IntegrityLevel::TrustedPeer,
                    confidentiality: scope,
                },
                source: EpisodeSource::DirectObserved,
                confidence: 0.9,
                base_salience: 0.9,
                content: text.into(),
                embedding: Some(vec![1.0, 0.0]),
                created_unix_ms: UnixMs(10),
                valid_from_unix_ms: UnixMs(15),
                entity_ids: Vec::new(),
                disclosure: Disclosure::Discretionary,
                disclosure_source: DisclosureSource::Default,
            })
            .await?;
        }
        let clearance = ConfidentialityScope::ArenaScoped(arena.clone());
        let query = RecallQuery {
            attachments: &[],
            arena_key: &arena,
            clearance: &clearance,
            text: "visible",
            limit: 5,
            now: UnixMs(20),
            viewer_integrity: IntegrityLevel::TrustedPeer,
            mode: RecallMode::Strict,
        };
        let hits = db.recall(&query).await?;
        assert_eq!(
            hits.iter().map(|hit| hit.episode_id).collect::<Vec<_>>(),
            vec![visible]
        );
        db.invalidate_episode(visible, UnixMs(19)).await?;
        assert!(db.recall(&query).await?.is_empty());
        db.close().await;
        let reopened = graph_ltm(path).await?;
        assert!(reopened.recall(&query).await?.is_empty());
        reopened.close().await;
        Ok(())
    }

    #[tokio::test]
    async fn l0_matches_non_admin_anchor_without_elevation_and_filters_person_facets(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let directory = tempfile::tempdir()?;
        let db = Arc::new(graph_ltm(directory.path().join("l0.sqlite3")).await?);
        let key = ArenaKey::from("a");
        let private = ConfidentialityScope::ArenaScoped(key.clone());
        let public = ConfidentialityScope::Public;
        let entity = Entity {
            entity_id: "owner".into(),
            canonical_name: "Owner".into(),
            aliases: Vec::new(),
            hard_anchors: BTreeMap::from([("cli".into(), "local_principal".into())]),
            baseline_style: "direct".into(),
            public_profile: "known host".into(),
            scoped_facets: BTreeMap::from([
                (
                    public.clone(),
                    EntityFacet {
                        trust: 0.6,
                        warmth: 0.5,
                        facet_summary: "public".into(),
                        updated_unix_ms: UnixMs(0),
                    },
                ),
                (
                    private.clone(),
                    EntityFacet {
                        trust: 0.9,
                        warmth: 0.8,
                        facet_summary: "private".into(),
                        updated_unix_ms: UnixMs(0),
                    },
                ),
            ]),
        };
        let (reader, writer) = create_state_slot(Contexts::new());
        let memory = MemoryOrchestrator::new(reader, writer, db.clone(), vec![entity]);
        let mut intake = percept(&key, 1);
        intake.sender_anchor = Some("cli:local_principal".into());
        intake.label.integrity = IntegrityLevel::UntrustedExternal;
        assert!(memory.append_percept(&intake)?);
        assert_eq!(
            memory.contexts().load()[&key]
                .visible_entities(&public)
                .count(),
            1
        );
        assert_eq!(
            memory.contexts().load()[&key].frozen_turns[0]
                .label
                .integrity,
            IntegrityLevel::UntrustedExternal
        );
        intake.arena_seq = 2;
        intake.label.integrity = IntegrityLevel::PrincipalVerified;
        assert!(memory.append_percept(&intake)?);
        let snapshot = memory.contexts().load();
        let public_person = snapshot[&key]
            .visible_entities(&public)
            .next()
            .ok_or("missing public person")?;
        assert_eq!(public_person.public_profile, "known host");
        assert_eq!(public_person.visible_facets(&public).count(), 1);
        let trusted_person = snapshot[&key]
            .visible_entities(&private)
            .next()
            .ok_or("missing scoped person")?;
        assert_eq!(trusted_person.visible_facets(&private).count(), 2);
        assert_eq!(
            trusted_person
                .visible_facets(&private)
                .find(|(scope, _)| **scope == private)
                .ok_or("missing authorized facet")?
                .1
                .facet_summary,
            "private"
        );
        intake.arena_seq = 3;
        intake.sender_anchor = Some("private-sender".into());
        intake.label.confidentiality = private.clone();
        intake.label.integrity = IntegrityLevel::UntrustedExternal;
        memory.append_percept(&intake)?;
        assert_eq!(
            memory.contexts().load()[&key]
                .visible_entities(&public)
                .count(),
            1
        );
        assert!(memory.contexts().load()[&key]
            .visible_entities(&private)
            .any(|p| p.canonical_name == "private-sender"));
        drop(memory);
        Arc::try_unwrap(db)
            .map_err(|_| "memory store still shared")?
            .close()
            .await;
        Ok(())
    }

    fn test_entity(id: &str, name: &str) -> Entity {
        Entity {
            entity_id: id.into(),
            canonical_name: name.into(),
            aliases: vec![],
            hard_anchors: BTreeMap::new(),
            baseline_style: String::new(),
            public_profile: String::new(),
            scoped_facets: BTreeMap::new(),
        }
    }

    fn test_episode(
        id: u128,
        text: &str,
        label: SecurityLabel,
        entities: &[EntityId],
    ) -> LongTermEpisode {
        LongTermEpisode {
            attachments: Vec::new(),
            episode_id: Uuid::from_u128(id),
            arena_key: "original".into(),
            label,
            source: EpisodeSource::DirectObserved,
            confidence: 1.0,
            base_salience: 0.8,
            content: text.into(),
            embedding: None,
            created_unix_ms: UnixMs(1),
            valid_from_unix_ms: UnixMs(2),
            entity_ids: entities.to_vec(),
            disclosure: Disclosure::Discretionary,
            disclosure_source: DisclosureSource::Default,
        }
    }

    #[tokio::test]
    async fn rebased_sources_are_local_revocable_and_not_replayed_as_facts(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let directory = tempfile::tempdir()?;
        let db = Arc::new(graph_ltm(directory.path().join("sources.sqlite3")).await?);
        let (reader, writer) = create_state_slot(Contexts::new());
        let memory = MemoryOrchestrator::new(reader, writer, db.clone(), vec![]);
        let arena = ArenaKey::from("original");
        for seq in 1..=45 {
            assert!(memory.append_percept(&percept(&arena, seq))?);
        }
        let plan = memory.prepare_compaction(&arena).ok_or("missing plan")?;
        let summary = json!({});
        assert!(memory.commit_compaction(&plan, summary.clone())?);
        assert!(!memory.commit_compaction(&plan, summary)?);
        let view = memory.contexts().load();
        let json: Value = serde_json::from_str(&view[&arena].frozen_turns[0].content)?;
        let key = json["introspect.query"].as_str().ok_or("missing link")?;
        let label = public_label();
        assert!(memory.source_page(&arena, &label, 29, key).is_none());
        let page = memory
            .source_page(&arena, &label, 30, key)
            .ok_or("missing excerpt")?;
        assert!(page.text.contains("turn-1"));
        assert!(!page.text.contains("turn-31"));
        assert!(db.store.snapshot().await?.episodes.is_empty());
        let (reader, writer) = create_state_slot(Contexts::new());
        let fresh = MemoryOrchestrator::new(reader, writer, db.clone(), vec![]);
        assert!(fresh.source_page(&arena, &label, 45, key).is_none());
        drop(fresh);
        let episode = test_episode(847, "turn-1", label.clone(), &[]);
        let id = episode.episode_id;
        db.store_episode(episode).await?;
        db.invalidate_episode(id, UnixMs(48)).await?;
        assert!(memory.source_page(&arena, &label, 50, key).is_none());
        drop(memory);
        Arc::try_unwrap(db)
            .map_err(|_| "memory store still shared")?
            .close()
            .await;
        Ok(())
    }

    #[tokio::test]
    async fn cross_platform_clues_and_fuzzy_alias_activate_only_visible_entities(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let db = graph_ltm(dir.path().join("recall.sqlite3")).await?;
        let mut keeper = test_entity("old-person", "Keeper");
        keeper.aliases.push("Kujira".into());
        let mut hidden = test_entity("hidden", "Another Keeper");
        hidden.aliases = keeper.aliases.clone();
        for entity in [&keeper, &hidden] {
            db.upsert_entity(entity.clone()).await?;
        }
        for (id, text) in [(1, "以前一起照顾三花猫汤圆"), (2, "我们修灯塔的日子")]
        {
            db.store_episode(test_episode(
                id,
                text,
                public_label(),
                std::slice::from_ref(&keeper.entity_id),
            ))
            .await?;
        }
        db.store_episode(test_episode(
            3,
            "private alias",
            SecurityLabel {
                confidentiality: ConfidentialityScope::PrincipalPrivate,
                ..public_label()
            },
            &[hidden.entity_id],
        ))
        .await?;
        let arena = ArenaKey::from("second-platform");
        let query = |text| RecallQuery {
            attachments: &[],
            arena_key: &arena,
            text,
            clearance: &ConfidentialityScope::Public,
            now: UnixMs(10),
            limit: 5,
            viewer_integrity: IntegrityLevel::PrincipalVerified,
            mode: RecallMode::Strict,
        };
        for text in [
            "还记得三花猫汤圆和修灯塔吗？",
            "KUJIIRA",
            "KUJIIRA 三花猫汤圆 修灯塔",
        ] {
            let result = db.recall_bundle(&query(text)).await?;
            assert_eq!(result.activated_entities.len(), 1);
            assert_eq!(result.activated_entities[0].entity_id, keeper.entity_id);
            assert!(result.activated_entities[0].ppr_score > 0.0);
            assert_eq!(result.episodes.len(), 2);
            assert!(result.episodes.iter().all(|ep| ep.ppr_score > 0.0
                && ep.source_type == "direct_observed"
                && ep.valid_from_unix_ms == UnixMs(2)
                && ep.access_count >= 1
                && ep.entity_ids.as_slice() == std::slice::from_ref(&keeper.entity_id)));
        }
        db.close().await;
        Ok(())
    }

    #[tokio::test]
    async fn other_state_updates_preserve_scope_integrity_and_assessment_order(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let db = Arc::new(graph_ltm(dir.path().join("signals.sqlite3")).await?);
        let (reader, writer) = create_state_slot(Contexts::new());
        let memory = MemoryOrchestrator::new(reader.clone(), writer, db.clone(), vec![]);
        let arena = ArenaKey::from("group");
        let mut frame = percept(&arena, 1);
        frame.label.confidentiality = ConfidentialityScope::ArenaScoped(arena.clone());
        let original = frame.label.clone();
        memory.append_percept(&frame)?;
        memory.observe_other_state(&frame, &frame.label, 2);
        let snapshot = || reader.load()[&arena].clone();
        let first = snapshot();
        let inferred = first.inferred_other_state.as_ref().ok_or("missing state")?;
        assert!(inferred.entity_id.is_none());
        assert_eq!(inferred.label, original);
        assert_eq!(inferred.description, "语气关切或问题急切");
        assert_eq!(inferred.baseline_deviation, 0.5);
        for (seq, label, origin, impulse) in [
            (
                2,
                SecurityLabel {
                    integrity: IntegrityLevel::UntrustedExternal,
                    ..original.clone()
                },
                PerceptOriginClass::External,
                0,
            ),
            (3, public_label(), PerceptOriginClass::External, 0),
            (4, original.clone(), PerceptOriginClass::InternalDmn, 4),
            (5, original.clone(), PerceptOriginClass::External, 1),
            (6, original.clone(), PerceptOriginClass::External, 2),
        ] {
            frame.arena_seq = seq;
            frame.label = label;
            frame.origin_class = origin;
            memory.append_percept(&frame)?;
            let before = snapshot();
            memory.observe_other_state(&frame, &frame.label, impulse);
            assert!(Arc::ptr_eq(&before, &snapshot()));
        }
        frame.arena_seq = 7;
        memory.append_percept(&frame)?;
        memory.observe_other_state(&frame, &frame.label, 4);
        assert_eq!(
            snapshot()
                .inferred_other_state
                .as_ref()
                .ok_or("missing urgent state")?
                .description,
            "处于强烈情绪冲突或紧急状况"
        );
        frame.arena_seq = 8;
        memory.append_percept(&frame)?;
        memory.observe_other_state(&frame, &original, 0);
        assert!(snapshot().inferred_other_state.is_none());
        frame.arena_seq = 7;
        memory.observe_other_state(&frame, &original, 4);
        assert!(snapshot().inferred_other_state.is_none());
        drop(memory);
        Arc::try_unwrap(db)
            .map_err(|_| "database still in use")?
            .close()
            .await;
        Ok(())
    }

    #[tokio::test]
    async fn inspection_includes_alias_activated_profiles_beyond_episode_limit(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let db = graph_ltm(dir.path().join("profiles.sqlite3")).await?;
        for (id, name) in [(1, "first"), (2, "second"), (3, "private")] {
            let mut person = test_entity(name, name);
            person.aliases = vec!["shared nickname".into()];
            db.upsert_entity(person.clone()).await?;
            let mut label = public_label();
            if id == 3 {
                label.confidentiality = ConfidentialityScope::PrincipalPrivate;
            }
            db.store_episode(test_episode(
                id,
                "unrelated episode",
                label,
                &[person.entity_id],
            ))
            .await?;
        }
        let key = ArenaKey::from("public");
        let inspection = db
            .inspect_recall(
                &RecallQuery {
                    attachments: &[],
                    arena_key: &key,
                    clearance: &ConfidentialityScope::Public,
                    text: "shared nickname",
                    now: UnixMs(10),
                    limit: 1,
                    viewer_integrity: IntegrityLevel::PrincipalVerified,
                    mode: RecallMode::Strict,
                },
                false,
            )
            .await?;
        assert_eq!(inspection.hits.len(), 1);
        assert_eq!(inspection.hits[0].row.episode.entity_ids.len(), 1);
        assert_eq!(inspection.activated_entities.len(), 2);
        assert_eq!(
            inspection
                .entities
                .iter()
                .map(|e| e.entity_id.as_ref())
                .collect::<Vec<_>>(),
            ["first", "second"]
        );
        db.close().await;
        Ok(())
    }

    #[tokio::test]
    async fn sqlite_checkpoints_restore_grounded_window_and_mind_across_restart(
    ) -> Result<(), Box<dyn std::error::Error>> {
        use pcs_core::{
            bus::PerceptRouter,
            clock::MonoMs,
            schema::{EmotionTrace, Percept},
            security::create_arena_registry,
        };
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("checkpoint.sqlite3");
        let db = Arc::new(graph_ltm(path.clone()).await?);
        let (reader, writer) = create_state_slot(Contexts::new());
        let memory = MemoryOrchestrator::new(reader, writer, db.clone(), vec![]);
        let arena = ArenaKey::from("known-arena");
        for seq in 1..=50 {
            let mut input = percept(&arena, seq);
            input.sender_anchor = Some("platform:a".into());
            memory.append_percept(&input)?;
        }
        memory.flush_changes().await?;
        let roots = [0.31, 0.42, 0.53, 0.64].into();
        let private = SecurityLabel {
            confidentiality: ConfidentialityScope::PrincipalPrivate,
            ..public_label()
        };
        db.save_mind_checkpoint(MindCheckpoint {
            slow_fatigue: 0.04,
            agency: Default::default(),
            interactions: Default::default(),
            root_drives: roots,
            saved_unix_ms: UnixMs(80),
            emotion_traces: vec![EmotionTrace {
                evaluation: None,
                causal_summary: "event".into(),
                origin_label: private.clone(),
                created_mono_ms: MonoMs(5),
                initial_intensity: 0.5,
                half_life_ms: 1000,
            }],
            temporal_goals: vec![TemporalGoal {
                progress: Default::default(),
                description: "goal".into(),
                target_entity_id: None,
                origin_label: private.clone(),
                due_unix_ms: Some(UnixMs(140)),
            }],
        })
        .await?;
        drop(memory);
        Arc::try_unwrap(db)
            .map_err(|_| "store shared")?
            .close()
            .await;
        let db = Arc::new(graph_ltm(path).await?);
        let mind = db.load_mind_checkpoint().await?.ok_or("missing mind")?;
        assert_eq!(mind.root_drives, roots);
        assert_eq!(mind.slow_fatigue, 0.04);
        assert_eq!(mind.saved_unix_ms, UnixMs(80));
        assert_eq!(mind.emotion_traces[0].origin_label, private);
        assert_eq!(mind.temporal_goals[0].due_unix_ms, Some(UnixMs(140)));
        let restored = db.restored_contexts().await?;
        let history = &restored[&arena];
        assert_eq!(history.arena_seq, 50);
        assert_eq!(history.frozen_turns.len(), WINDOW_HIGH_WATER);
        assert_eq!(history.frozen_turns[0].arena_seq, 6);
        assert_eq!(
            history.frozen_turns[0].sender_anchor.as_deref(),
            Some("platform:a")
        );
        assert!(history
            .entities
            .contains_key(&observed_id(&arena, "platform:a")));
        let (reader, writer) = create_state_slot(restored);
        let memory =
            MemoryOrchestrator::new(reader, writer, db.clone(), db.initial_entities().await?);
        let (registrar, verifier) = create_arena_registry();
        let router =
            PerceptRouter::new(verifier, std::num::NonZeroUsize::MIN, memory.percept_sink());
        router.restore_watermarks(
            memory
                .contexts()
                .load()
                .iter()
                .map(|(key, ctx)| (key.clone(), ctx.arena_seq)),
        );
        let cap = registrar.mint_or_rotate(arena.clone(), ConfidentialityScope::Public)?;
        let frame = router.route(
            &cap,
            Percept {
                attachments: Vec::new(),
                percept_id: Uuid::now_v7(),
                sender_anchor: None,
                origin_class: PerceptOriginClass::External,
                label: public_label(),
                content: "after restart".into(),
                mono_ts: MonoMs(0),
                unix_ts: UnixMs(110),
            },
        )?;
        assert_eq!(frame.arena_seq, 51);
        assert_eq!(memory.contexts().load()[&arena].arena_seq, 51);
        drop(router);
        drop(memory);
        Arc::try_unwrap(db)
            .map_err(|_| "store shared")?
            .close()
            .await;
        Ok(())
    }

    struct ReplacementJudge(Uuid);
    impl JudgePort for ReplacementJudge {
        fn evaluate<'a>(
            &'a self,
            _: ModelTaskRole,
            input: &'a JudgeInput<'a>,
            _: QoSClass,
        ) -> BoxFuture<'a, Result<pcs_core::schema::JudgeVerdict, PcsError>> {
            Box::pin(async move {
                assert!(!input
                    .actions
                    .iter()
                    .any(|a| a.action_id.as_ref()
                        == format!("memory.invalidate/{}", Uuid::from_u128(1))));
                Ok(pcs_core::schema::JudgeVerdict {
                    reception: None,
                    salience: 1.0,
                    gear: Gear::Gear2,
                    gear_confidence: 1.0,
                    action_confidence: 1.0,
                    affect_impulse: 0,
                    needs_deep_recall: false,
                    preferred_action_id: Some(
                        format!("memory.invalidate/{}", self.0).as_str().into(),
                    ),
                })
            })
        }
    }

    #[tokio::test]
    async fn retention_only_invalidates_same_scope_at_or_below_source_integrity(
    ) -> Result<(), Box<dyn std::error::Error>> {
        use pcs_core::bus::{ReliableControlBus, TelemetryBroadcast};
        let dir = tempfile::tempdir()?;
        let db = Arc::new(graph_ltm(dir.path().join("monotonic.sqlite3")).await?);
        let low = SecurityLabel {
            integrity: IntegrityLevel::TrustedPeer,
            ..public_label()
        };
        let private = SecurityLabel {
            confidentiality: ConfidentialityScope::PrincipalPrivate,
            ..low.clone()
        };
        for (id, label) in [(1, public_label()), (2, low.clone()), (3, private.clone())] {
            db.store_episode(test_episode(id, "old", label, &[]))
                .await?;
        }
        let (reader, writer) = create_state_slot(Contexts::new());
        let memory = MemoryOrchestrator::new(reader, writer, db.clone(), vec![]);
        let bus = ReliableControlBus::new(TelemetryBroadcast::new());
        let (configuration, _writer) = create_state_slot(runtime_snapshot()?);
        let mut runtime = MemoryRuntime {
            configuration,
            control: bus.subscribe("test")?,
            judge: Arc::new(ReplacementJudge(Uuid::from_u128(1))),
            embedder: Arc::new(FixedEmbedder),
            summarizer: Arc::new(DelayedSummary::default()),
            shutdown: CancellationToken::new(),
        };
        for (id, label) in [(1, low.clone()), (2, private), (2, low)] {
            runtime.judge = Arc::new(ReplacementJudge(Uuid::from_u128(id)));
            let arena = ArenaKey::from("original");
            let mut input = percept(&arena, 10);
            input.percept_id = Uuid::now_v7();
            input.content = "old".into();
            input.label = label;
            memory
                .retain_verified(
                    VerifiedTurns {
                        arena,
                        episode_input: input,
                        turns: vec![],
                    },
                    &runtime,
                    CancellationToken::new(),
                )
                .await?;
            let snapshot = db.store.snapshot().await?;
            assert!(snapshot
                .episodes
                .iter()
                .find(|row| row.episode.episode_id == Uuid::from_u128(1))
                .ok_or("missing prior")?
                .invalidated_at
                .is_none());
            if id == 2 && snapshot.episodes.len() == 5 {
                assert!(snapshot
                    .episodes
                    .iter()
                    .find(|row| row.episode.episode_id == Uuid::from_u128(2))
                    .ok_or("missing peer")?
                    .invalidated_at
                    .is_none());
            }
        }
        let snapshot = db.store.snapshot().await?;
        assert!(snapshot
            .episodes
            .iter()
            .find(|row| row.episode.episode_id == Uuid::from_u128(2))
            .ok_or("missing peer")?
            .invalidated_at
            .is_some());
        drop(memory);
        Arc::try_unwrap(db)
            .map_err(|_| "store shared")?
            .close()
            .await;
        Ok(())
    }

    #[tokio::test]
    async fn principal_edits_are_atomic_durable_and_scope_bound(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("edit.sqlite3");
        let db = graph_ltm(path.clone()).await?;
        db.upsert_entity(test_entity("keeper", "Keeper")).await?;
        let private = ConfidentialityScope::PrincipalPrivate;
        let public = ConfidentialityScope::Public;
        let draft = json!({"arena_key":"private", "content":"original anecdote", "entity_ids":["keeper"], "disclosure":"sealed"});
        let mut invalid = draft.clone();
        invalid["entity_ids"] = json!(["not-registered"]);
        assert_eq!(
            db.control_request("create", "", "private", &private, UnixMs(10), invalid)
                .await,
            Err(422)
        );
        let mut invalid = draft.clone();
        invalid["integrity"] = json!("PrincipalVerified");
        assert_eq!(
            db.control_request("create", "", "private", &private, UnixMs(10), invalid)
                .await,
            Err(422)
        );
        assert_eq!(
            db.control_request("create", "", "public", &public, UnixMs(10), draft.clone())
                .await,
            Err(422)
        );
        let created = db
            .control_request("create", "", "private", &private, UnixMs(10), draft.clone())
            .await
            .map_err(|_| "create")?;
        let original = created["episode_id"].as_str().ok_or("no id")?;
        let mut revision = draft;
        revision["reason"] = json!("corrected on review");
        revision["content"] = json!("updated anecdote");
        let mut foreign = revision.clone();
        foreign["arena_key"] = json!("public");
        assert_eq!(
            db.control_request("revise", original, "public", &public, UnixMs(11), foreign)
                .await,
            Err(404)
        );
        let revise = || {
            db.control_request(
                "revise",
                original,
                "private",
                &private,
                UnixMs(12),
                revision.clone(),
            )
        };
        let (a, b) = tokio::join!(revise(), revise());
        let updated = match (a, b) {
            (Ok(v), Err(409)) | (Err(409), Ok(v)) => v,
            _ => return Err("two competing revisions did not resolve to one commit".into()),
        };
        let old_id = Uuid::parse_str(original)?;
        assert_eq!(
            db.episode_status(old_id).ok_or("missing previous")?.1,
            Some(UnixMs(12))
        );
        let new_id = serde_json::from_value(updated["episode_id"].clone())?;
        let label = SecurityLabel {
            integrity: IntegrityLevel::PrincipalVerified,
            confidentiality: private.clone(),
        };
        db.set_disclosure_as(new_id, &label, Disclosure::Shareable, UnixMs(20))
            .await?;
        db.close().await;
        let db = graph_ltm(path).await?;
        let request = |scope: &'static str, clearance, body| {
            db.control_request("graph", "", scope, clearance, UnixMs(30), body)
        };
        let view = request(
            "private",
            &private,
            json!({"episode_id":new_id,"include_invalidated":true}),
        )
        .await
        .map_err(|_| "history")?;
        let current = &view["episodes"][0];
        assert_eq!(current["source_type"], "manual");
        assert_eq!(current["previous_id"], original);
        assert_eq!(current["reason"], revision["reason"]);
        assert_eq!(current["original_disclosure"], "sealed");
        assert_eq!(current["disclosure"], "shareable");
        assert_eq!(
            current["audit"],
            json!([{"kind":"disclosure","actor":"principal",
            "previous_tier":"sealed","tier":"shareable","at_ms":20}])
        );
        assert_eq!(view["episodes"][1]["content"], "original anecdote");
        assert_eq!(view["episodes"][1]["valid_until_unix_ms"], 12);
        assert_eq!(
            view["entities"],
            json!([{"entity_id":"keeper","canonical_name":"Keeper"}])
        );
        assert!(view["edges"]
            .as_array()
            .ok_or("edges")?
            .contains(&json!({"kind":"revision","source":original,"target":new_id})));
        let foreign = request("public", &public, json!({"include_invalidated":true}))
            .await
            .map_err(|_| "public graph")?;
        assert_eq!(foreign["episodes"], json!([]));
        assert_eq!(
            request("public", &public, json!({"episode_id":new_id})).await,
            Err(404)
        );
        assert_eq!(
            request("private", &private, json!({"episode_id":old_id})).await,
            Err(404)
        );
        let query = RecallQuery {
            arena_key: &ArenaKey::from("private"),
            clearance: &private,
            viewer_integrity: IntegrityLevel::PrincipalVerified,
            text: "anecdote",
            attachments: &[],
            limit: 10,
            now: UnixMs(30),
            mode: RecallMode::Strict,
        };
        let inspection = db.inspect_recall(&query, false).await?;
        assert_eq!(inspection.hits.len(), 1);
        assert_eq!(inspection.hits[0].row.episode.episode_id, new_id);
        assert_eq!(inspection.hits[0].row.access_count, 1);
        assert!(db.list_releases(20).await?.is_empty());
        db.invalidate_with_reason_as(new_id, &label, UnixMs(31), Some("expired".into()))
            .await?;
        assert_eq!(
            db.invalidate_as(new_id, &label, UnixMs(32)).await?,
            Some(UnixMs(31))
        );
        assert_eq!(
            request("private", &private, json!({}))
                .await
                .map_err(|_| "invalidated")?["episodes"],
            json!([])
        );
        db.close().await;
        let db = graph_ltm(directory.path().join("edit.sqlite3")).await?;
        let history = db
            .control_request(
                "graph",
                "",
                "private",
                &private,
                UnixMs(40),
                json!({"episode_id":new_id,"include_invalidated":true}),
            )
            .await
            .map_err(|_| "invalidated history")?;
        let latest = &history["episodes"][0];
        assert_eq!(latest["invalidation_reason"], "expired");
        assert_eq!(latest["audit"].as_array().ok_or("audit log")?.len(), 2);
        assert_eq!(latest["audit"][0]["at_ms"], 31);
        assert_eq!(latest["audit"][0]["kind"], "invalidate");
        db.close().await;
        Ok(())
    }

    #[tokio::test]
    async fn graph_filters_before_pagination_and_similarity_without_rehearsal(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let directory = tempfile::tempdir()?;
        let db = graph_ltm(directory.path().join("graph.sqlite3")).await?;
        let public = ConfidentialityScope::Public;
        let private = ConfidentialityScope::PrincipalPrivate;
        db.upsert_entity(test_entity("keeper", "Keeper")).await?;
        let mut hidden = test_entity(
            observed_id(&"private".into(), "private sender").as_ref(),
            "private sender",
        );
        hidden
            .hard_anchors
            .insert("observed".to_owned(), "private sender".to_owned());
        let hidden_id = hidden.entity_id.clone();
        db.upsert_entity(hidden).await?;
        for id in 1..=6 {
            let mut ep = test_episode(id, "test", public_label(), &[]);
            ep.arena_key = if id == 5 {
                "other".into()
            } else {
                "public".into()
            };
            if id == 6 {
                ep.label.confidentiality = private.clone();
            }
            if id == 1 || id == 3 {
                ep.entity_ids.push("keeper".into());
            }
            ep.embedding = Some(if id == 3 { vec![-1., 0.] } else { vec![1., 0.] });
            db.store_episode(ep).await?;
        }
        db.invalidate_episode(Uuid::from_u128(4), UnixMs(8)).await?;
        let page = |body| db.control_request("graph", "", "public", &public, UnixMs(10), body);
        let first = page(json!({"limit":1})).await.map_err(|_| "first")?;
        assert_eq!(
            first["episodes"][0]["episode_id"],
            json!(Uuid::from_u128(3))
        );
        let next = page(json!({"limit":2,"cursor":first["next_cursor"]}))
            .await
            .map_err(|_| "next")?;
        assert_eq!(next["episodes"].as_array().ok_or("episodes")?.len(), 2);
        assert_eq!(next["next_cursor"], Value::Null);
        assert_eq!(page(json!({"limit":0})).await, Err(422));
        assert_eq!(page(json!({"entity_id":hidden_id})).await, Err(404));
        assert_eq!(
            page(json!({"episode_id":Uuid::from_u128(6)})).await,
            Err(404)
        );
        let related = page(json!({"episode_id":Uuid::from_u128(1)}))
            .await
            .map_err(|_| "neighborhood")?;
        assert_eq!(related["episodes"].as_array().ok_or("episodes")?.len(), 2);
        assert_eq!(related["edges"].as_array().ok_or("edges")?.len(), 2);
        let similar=page(json!({"episode_id":Uuid::from_u128(1),"include_invalidated":true,"include_similarity":true})).await.map_err(|_|"similar")?;
        assert_eq!(similar["episodes"].as_array().ok_or("episodes")?.len(), 3);
        let edges = similar["edges"].as_array().ok_or("edges")?;
        let similarities = edges
            .iter()
            .filter(|e| e["kind"] == "similarity")
            .collect::<Vec<_>>();
        assert_eq!(similarities.len(), 1);
        assert_eq!(similarities[0]["score"], 1.0);
        assert_eq!(similarities[0]["target"], json!(Uuid::from_u128(2)));
        let entity = page(json!({"entity_id":"keeper"}))
            .await
            .map_err(|_| "entity graph")?;
        assert_eq!(entity["episodes"].as_array().ok_or("episodes")?.len(), 2);
        assert_eq!(
            db.control_request("graph", "", "private", &private, UnixMs(10), json!({}))
                .await
                .map_err(|_| "private graph")?["episodes"],
            json!([])
        );
        assert!(db
            .store
            .snapshot()
            .await?
            .episodes
            .iter()
            .all(|row| row.access_count == 1));
        db.close().await;
        Ok(())
    }

    #[tokio::test]
    async fn planning_evidence_distinguishes_cards_pointers_and_unbroadcast_waves(
    ) -> Result<(), Box<dyn std::error::Error>> {
        use pcs_core::{
            bus::{RequestOrigin, TelemetryBroadcast, TelemetryEvent},
            ports::{CortexScope, CorticesPort},
            security::create_arena_registry,
        };
        let directory = tempfile::tempdir()?;
        let db = Arc::new(graph_ltm(directory.path().join("prompt.sqlite3")).await?);
        let body = test_episode(1, "lighthouse public", public_label(), &[]);
        let mut secret = test_episode(2, "lighthouse private", public_label(), &[]);
        secret.disclosure = Disclosure::Sealed;
        secret.label.confidentiality = ConfidentialityScope::PrincipalPrivate;
        db.store_episode(body).await?;
        db.store_episode(secret).await?;
        let (reader, writer) = create_state_slot(Contexts::new());
        let memory = Arc::new(MemoryOrchestrator::new(
            reader,
            writer,
            db.clone(),
            Vec::new(),
        ));
        let (registrar, verifier) = create_arena_registry();
        let cap = registrar.mint_or_rotate("public".into(), ConfidentialityScope::Public)?;
        let generator = Arc::new(RecordingSummary::default());
        let telemetry = TelemetryBroadcast::new();
        let mut events = telemetry.subscribe();
        let (state, _writer) = crate::cortices::tests::world()?;
        let hub = crate::cortices::CorticalHub::new(
            state,
            verifier,
            Arc::new(RetainJudge),
            generator.clone(),
            memory,
            Arc::new(TokioWallClock::new()),
        )
        .with_telemetry(telemetry);
        let label = public_label();
        let wave = Uuid::now_v7();
        let origin = RequestOrigin::new(cap.key(), 0, &label, Some(wave), None);
        let scope = |task| CortexScope {
            task,
            arena_cap: &cap,
            security_label: &label,
            gear: Gear::Gear2,
            trigger_seq: 0,
            trigger_tail: &[],
            offered_actions: &[],
            needs_deep_recall: true,
            cancel_token: CancellationToken::new(),
        };
        origin
            .scope(hub.plan(
                scope(ModelTaskRole::ExecutivePlanner),
                "lighthouse",
                &json!({}),
                QoSClass::Realtime,
            ))
            .await?;
        let event = events.try_recv()?;
        let TelemetryEvent::PlanningMemory {
            wave_id,
            logical_id,
            recalled,
            compiled,
            pointers,
            confidentiality,
            ..
        } = event.as_ref()
        else {
            return Err("missing compiler evidence".into());
        };
        assert_eq!((*wave_id, *logical_id), (wave, origin.request));
        assert_eq!(*confidentiality, ConfidentialityScope::PrincipalPrivate);
        assert_eq!(recalled, &[Uuid::from_u128(1), Uuid::from_u128(2)]);
        assert_eq!(compiled, &[Uuid::from_u128(1)]);
        assert_eq!(pointers, &[Uuid::from_u128(2)]);
        let prompt = generator
            .prompts
            .lock()
            .unwrap_or_else(PoisonError::into_inner)[0]
            .clone();
        assert!(prompt.contains("lighthouse public") && prompt.contains("sealed"));
        assert!(!prompt.contains("lighthouse private") && !prompt.contains(&wave.to_string()));
        origin
            .scope(hub.plan(
                scope(ModelTaskRole::IntrospectionReviewer),
                "lighthouse",
                &json!({}),
                QoSClass::Background,
            ))
            .await?;
        assert!(events.try_recv().is_err());
        drop(hub);
        Arc::try_unwrap(db)
            .map_err(|_| "retained database")?
            .close()
            .await;
        Ok(())
    }

    struct RetainJudge;

    impl JudgePort for RetainJudge {
        fn evaluate<'a>(
            &'a self,
            task: ModelTaskRole,
            input: &'a JudgeInput<'a>,
            qos: QoSClass,
        ) -> BoxFuture<'a, Result<pcs_core::schema::JudgeVerdict, PcsError>> {
            Box::pin(async move {
                assert_eq!(task, ModelTaskRole::MemoryRetentionJudge);
                assert_eq!(qos, QoSClass::Background);
                assert_eq!(input.percepts.len(), 1);
                assert!(!input.percepts[0].content.is_empty());
                Ok(pcs_core::schema::JudgeVerdict {
                    reception: None,
                    affect_impulse: 0,
                    salience: 0.9,
                    gear: Gear::Gear1,
                    gear_confidence: 0.9,
                    needs_deep_recall: false,
                    preferred_action_id: None,
                    action_confidence: 0.0,
                })
            })
        }
    }

    fn runtime_snapshot() -> Result<RuntimeSnapshot, serde_json::Error> {
        let tier = json!({"endpoint":"http://127.0.0.1:1/v1","model":"stub","api_key_env":""});
        let drives = json!({"energy":0.5,"certainty":0.5,"competence":0.5,"affiliation":0.5});
        Ok(RuntimeSnapshot {
            config: serde_json::from_value(json!({
                "schema_version":"0.4","active_persona":"persona.toml","seed_lore_file":"seeds.toml",
                "sqlite_path":"test.sqlite3","config_debounce_ms":100,
                "control_plane":{"enabled":false,"bind_addr":"127.0.0.1:8787","auth_token_env":"","allow_unauthenticated_local_control":false},
                "qos":{"max_concurrent_requests":1,"realtime_reserved_slots":1,"preempt_wait_ms":80},
                "system_one":{"provider":"mock","endpoint":"","api_key_env":"","model":"stub","confidence_low":0.35,"confidence_high":0.8},
                "system_two":{"tiers":{"deliberative":tier,"expressive":tier,"fast_utility":tier}},
                "embedding":{"provider":"mock","endpoint":"","api_key_env":"","model":"fixed","dimension":2}
            }))?,
            persona: serde_json::from_value(json!({
                "persona_id":"test","display_name":"test","identity_summary":"test",
                "core_values":[],"speaking_style":"test","dialogue_examples":[],
                "dynamics_prior":{
                    "eps_min":0.02,"eps_max":0.98,"gamma_0":0.35,"alpha_cbf":0.05,"dmn_idle_threshold_ms":180000,
                    "metabolic_token_cost_scale":0.00002,"external_metabolic_cap_per_min":0.08,"external_energy_floor":0.30,
                    "stress_sensitivity":0.40,"setpoints":drives,"recovery_rates":drives
                }
            }))?,
            seeds: SeedLoreFile::default(),
        })
    }

    #[tokio::test]
    async fn ltm_retains_four_visible_user_originals_once_with_grounded_bytes(
    ) -> Result<(), Box<dyn std::error::Error>> {
        use pcs_core::bus::{ReliableControlBus, TelemetryBroadcast};
        let directory = tempfile::tempdir()?;
        let db = Arc::new(graph_ltm(directory.path().join("grounded.sqlite")).await?);
        let (reader, writer) = create_state_slot(Contexts::new());
        let memory = MemoryOrchestrator::new(reader, writer, db.clone(), Vec::new());
        let arena = ArenaKey::from("room");
        for seq in 1..=7 {
            let mut trigger = percept(&arena, seq);
            trigger.sender_anchor = Some(format!("s{seq}"));
            if seq == 2 {
                trigger.label.confidentiality = ConfidentialityScope::PrincipalPrivate;
            } else if seq == 4 {
                trigger.label.integrity = IntegrityLevel::UntrustedExternal;
            }
            memory.append_percept(&trigger)?;
        }
        let (configuration, _writer) = create_state_slot(runtime_snapshot()?);
        let bus = ReliableControlBus::new(TelemetryBroadcast::new());
        let control = bus.subscribe("ltm-grounds-user")?;
        for suffix in ["A", "B"] {
            bus.publish(ControlEvent::OutcomeVerified(VerifiedOutcome {
                cancelled: false,
                task_id: Uuid::now_v7(),
                arena_key: arena.clone(),
                trigger_seq: 7,
                label: public_label(),
                succeeded: false,
                mono_ts: MonoMs(10),
                unix_ts: UnixMs(10),
                report: Some(ActionExecutionReport {
                    delivery: Some(DeliveryReceipt {
                        delivered_segments: ["已播".to_string(), suffix.to_string()]
                            .into_iter()
                            .map(|text| PerformativeSegment {
                                text,
                                affect_tag: None,
                            })
                            .collect(),
                        interrupted: true,
                    }),
                    tool_output: None,
                    summary: Some("未播".into()),
                }),
            }))?;
        }
        bus.close();
        memory
            .run(MemoryRuntime {
                configuration,
                control,
                judge: Arc::new(RetainJudge),
                embedder: Arc::new(FixedEmbedder),
                summarizer: Arc::new(DelayedSummary::default()),
                shutdown: CancellationToken::new(),
            })
            .await?;
        let stored = db.store.snapshot().await?;
        assert_eq!(stored.episodes.len(), 2);
        let causal = stored
            .episodes
            .iter()
            .find(|r| r.episode.content.ends_with("已播A"))
            .ok_or("missing causal episode")?;
        assert_eq!(causal.episode.content,"[user:s4] turn-4\n[user:s5] turn-5\n[user:s6] turn-6\n[user:s7] turn-7\n[assistant] 已播A");
        assert_eq!(
            causal.episode.label.integrity,
            IntegrityLevel::UntrustedExternal
        );
        let linked = causal
            .episode
            .entity_ids
            .iter()
            .cloned()
            .collect::<std::collections::BTreeSet<_>>();
        assert_eq!(
            linked,
            (4..=7)
                .map(|i| observed_id(&arena, &format!("s{i}")))
                .collect()
        );
        assert!(stored
            .episodes
            .iter()
            .any(|r| r.episode.content == "[assistant] 已播B" && r.episode.entity_ids.is_empty()));
        drop(memory);
        Arc::try_unwrap(db)
            .map_err(|_| "shared memory")?
            .close()
            .await;
        Ok(())
    }

    #[tokio::test]
    async fn closing_control_bus_drains_already_accepted_verified_memory_jobs(
    ) -> Result<(), Box<dyn std::error::Error>> {
        use pcs_core::bus::{ReliableControlBus, TelemetryBroadcast};

        let directory = tempfile::tempdir()?;
        let db = Arc::new(graph_ltm(directory.path().join("runtime.sqlite3")).await?);
        let (reader, writer) = create_state_slot(Contexts::new());
        let memory = MemoryOrchestrator::new(reader, writer, db.clone(), Vec::new());
        let (configuration, _writer) = create_state_slot(runtime_snapshot()?);
        let bus = ReliableControlBus::new(TelemetryBroadcast::new());
        let control = bus.subscribe("memory-test")?;
        let arena = ArenaKey::from("runtime");
        let mut trigger = percept(&arena, 1);
        trigger.sender_anchor = Some("guest".into());
        memory.append_percept(&trigger)?;
        let report = ActionExecutionReport {
            delivery: None,
            tool_output: None,
            summary: Some("unverified draft".into()),
        };
        let mut outcome = VerifiedOutcome {
            cancelled: false,
            task_id: Uuid::now_v7(),
            arena_key: arena.clone(),
            trigger_seq: 1,
            label: public_label(),
            succeeded: false,
            report: Some(report),
            mono_ts: MonoMs(1),
            unix_ts: UnixMs(10),
        };
        bus.publish(ControlEvent::OutcomeVerified(outcome.clone()))?;
        outcome.task_id = Uuid::now_v7();
        outcome.report = Some(ActionExecutionReport {
            delivery: Some(DeliveryReceipt {
                delivered_segments: vec![PerformativeSegment {
                    text: "actually delivered".into(),
                    affect_tag: None,
                }],
                interrupted: true,
            }),
            tool_output: None,
            summary: Some("unverified suffix".into()),
        });
        bus.publish(ControlEvent::OutcomeVerified(outcome))?;
        bus.close();
        tokio::time::timeout(
            Duration::from_secs(5),
            memory.run(MemoryRuntime {
                configuration,
                control,
                judge: Arc::new(RetainJudge),
                embedder: Arc::new(FixedEmbedder),
                summarizer: Arc::new(DelayedSummary::default()),
                shutdown: CancellationToken::new(),
            }),
        )
        .await??;
        let snapshot = db.store.snapshot().await?;
        assert_eq!(snapshot.episodes.len(), 1);
        assert_eq!(
            snapshot.episodes[0].episode.content,
            "[user:guest] turn-1\n[assistant] actually delivered"
        );
        assert_eq!(
            snapshot.episodes[0].episode.entity_ids,
            [observed_id(&arena, "guest")]
        );
        let contexts = memory.contexts().load();
        let recent = contexts.get(&arena).ok_or("missing window")?;
        assert_eq!(recent.frozen_turns.len(), 2);
        assert_eq!(recent.frozen_turns[1].content, "actually delivered");
        assert!(recent.frozen_turns[1].interrupted);
        drop(memory);
        Arc::try_unwrap(db)
            .map_err(|_| "memory store still shared")?
            .close()
            .await;
        Ok(())
    }

    /// Chooses a disclosure tier from the summarized fact.
    struct CountingJudge {
        calls: std::sync::atomic::AtomicUsize,
        choice: Option<(&'static str, f64)>,
    }

    impl CountingJudge {
        fn new(choice: Option<(&'static str, f64)>) -> Self {
            Self {
                calls: std::sync::atomic::AtomicUsize::new(0),
                choice,
            }
        }

        fn calls(&self) -> usize {
            self.calls.load(std::sync::atomic::Ordering::SeqCst)
        }
    }

    impl JudgePort for CountingJudge {
        fn evaluate<'a>(
            &'a self,
            _: ModelTaskRole,
            _: &'a JudgeInput<'a>,
            _: QoSClass,
        ) -> BoxFuture<'a, Result<pcs_core::schema::JudgeVerdict, PcsError>> {
            Box::pin(async move {
                self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let (choice, confidence) = self.choice.ok_or_else(|| PcsError::Inference {
                    message: "judge offline".into(),
                    retriable: true,
                })?;
                Ok(pcs_core::schema::JudgeVerdict {
                    reception: None,
                    affect_impulse: 0,
                    salience: 0.9,
                    gear: Gear::Gear1,
                    gear_confidence: 0.9,
                    needs_deep_recall: false,
                    preferred_action_id: Some(choice.into()),
                    action_confidence: confidence,
                })
            })
        }
    }

    async fn decide(
        judge: &CountingJudge,
        label: &SecurityLabel,
        source: EpisodeSource,
    ) -> Result<(Disclosure, DisclosureSource), serde_json::Error> {
        let configuration = runtime_snapshot()?;
        let fact = percept(&ArenaKey::from("group"), 1);
        Ok(decide_disclosure(
            judge,
            &configuration,
            label,
            source,
            &[],
            std::slice::from_ref(&fact),
        )
        .await)
    }

    #[tokio::test]
    async fn disclosure_decision_skips_public_trusts_confident_judge_and_falls_back_by_source(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let sources = [
            EpisodeSource::DirectObserved,
            EpisodeSource::ToolVerified,
            EpisodeSource::SelfInferred,
            EpisodeSource::SocialHearsay,
        ];
        let public = CountingJudge::new(Some(("memory.disclose/sealed", 1.0)));
        for source in sources {
            assert_eq!(
                decide(&public, &public_label(), source).await?,
                (Disclosure::Shareable, DisclosureSource::Default)
            );
        }
        assert_eq!(public.calls(), 0);
        let scoped = SecurityLabel {
            confidentiality: ConfidentialityScope::ArenaScoped("group".into()),
            ..public_label()
        };
        for (action, tier) in DISCLOSURE_ACTIONS.iter().map(|(tier, id, _)| (*id, *tier)) {
            // Exactly `system_one.confidence_high` is confident enough.
            let judge = CountingJudge::new(Some((action, 0.8)));
            assert_eq!(
                decide(&judge, &scoped, EpisodeSource::SelfInferred).await?,
                (tier, DisclosureSource::Judge)
            );
            assert_eq!(judge.calls(), 1);
        }
        for choice in [
            Some(("memory.disclose/shareable", 0.79)),
            Some(("memory.disclose/shareable", f64::NAN)),
            Some(("memory.retain", 1.0)),
            None,
        ] {
            let judge = CountingJudge::new(choice);
            for (source, tier) in sources.into_iter().zip([
                Disclosure::Discretionary,
                Disclosure::Discretionary,
                Disclosure::Sealed,
                Disclosure::Sealed,
            ]) {
                assert_eq!(
                    decide(&judge, &scoped, source).await?,
                    (tier, DisclosureSource::Default)
                );
            }
            assert_eq!(judge.calls(), 4);
        }
        Ok(())
    }

    fn scope(name: &str) -> ConfidentialityScope {
        match name {
            "public" => ConfidentialityScope::Public,
            "private" => ConfidentialityScope::PrincipalPrivate,
            arena => ConfidentialityScope::ArenaScoped(arena.into()),
        }
    }

    /// Episode ID, original scope, tier and linked entities. Episodes 1-7 mention the
    /// lighthouse; 8 is unrelated; 9 is related only through the name of `warden`;
    /// 10 is public and reachable only through `harbor`, also linked from private 5.
    const RELEASE_ROWS: [(u128, &str, Disclosure, &[&str]); 10] = [
        (1, "public", Disclosure::Shareable, &["obs:seen"]),
        (2, "a", Disclosure::Shareable, &[]),
        (3, "a", Disclosure::Discretionary, &[]),
        (
            4,
            "a",
            Disclosure::Sealed,
            &["keeper", "obs:seen", "obs:hidden"],
        ),
        (5, "private", Disclosure::Shareable, &["harbor"]),
        (6, "private", Disclosure::Discretionary, &[]),
        (7, "private", Disclosure::Sealed, &[]),
        (8, "private", Disclosure::Sealed, &[]),
        (9, "private", Disclosure::Sealed, &["warden"]),
        (10, "public", Disclosure::Shareable, &["harbor"]),
    ];

    async fn release_fixture(path: std::path::PathBuf) -> Result<SqliteGraphLtm, PcsError> {
        let db = graph_ltm(path).await?;
        // Each edge needs a real entity. Only obs:seen has a public episode.
        for (id, name) in [
            ("keeper", "Coast Guard"),
            ("obs:seen", "Guest"),
            ("obs:hidden", "Pilot"),
        ] {
            db.upsert_entity(test_entity(id, name)).await?;
        }
        db.upsert_entity(test_entity("harbor", "Harbor Master"))
            .await?;
        db.upsert_entity(test_entity("warden", "Lighthouse Keeper"))
            .await?;
        for (id, scope_name, tier, entities) in RELEASE_ROWS {
            let text = match id {
                8 => "unrelated note".to_owned(),
                9 => "unrelated memo".to_owned(),
                10 => "quiet harbor".to_owned(),
                _ => format!("lighthouse {id} {scope_name}"),
            };
            let entities = entities
                .iter()
                .map(|id| EntityId::from(*id))
                .collect::<Vec<_>>();
            let mut episode = test_episode(
                id,
                &text,
                SecurityLabel {
                    integrity: IntegrityLevel::TrustedPeer,
                    confidentiality: scope(scope_name),
                },
                &entities,
            );
            episode.disclosure = tier;
            if id == 4 {
                episode.attachments = vec![pcs_core::schema::MediaRef {
                    id: Uuid::from_u128(40),
                    media_type: "image/png".into(),
                }];
            }
            db.store_episode(episode).await?;
        }
        Ok(db)
    }

    fn lighthouse<'a>(
        arena: &'a ArenaKey,
        clearance: &'a ConfidentialityScope,
        viewer_integrity: IntegrityLevel,
        mode: RecallMode,
    ) -> RecallQuery<'a> {
        RecallQuery {
            attachments: &[],
            arena_key: arena,
            clearance,
            text: "lighthouse",
            limit: 20,
            now: UnixMs(10),
            viewer_integrity,
            mode,
        }
    }

    #[tokio::test]
    async fn release_matrix_covers_scopes_integrities_pointers_and_native_only_diffusion(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let db = release_fixture(dir.path().join("matrix.sqlite3")).await?;
        let (ue, tp) = (
            IntegrityLevel::UntrustedExternal,
            IntegrityLevel::TrustedPeer,
        );
        let (n, sh, dc, pt) = ("native", "shareable", "discretionary", "pointer");
        // Expected release of each episode in `RELEASE_ROWS` order; "-" is invisible.
        #[rustfmt::skip]
        let cases: [(&str, IntegrityLevel, [&str; 10]); 8] = [
            ("public", ue, [n, sh, "-", "-", sh, "-", "-", "-", "-", "-"]),
            // Five pointer candidates (3, 4, 6, 7, 9); only the first two are released.
            ("public", tp, [n, sh, pt, pt, sh, "-", "-", "-", "-", "-"]),
            ("a", ue, [n, n, n, n, sh, "-", "-", "-", "-", "-"]),
            ("a", tp, [n, n, n, n, sh, dc, pt, "-", pt, "-"]),
            ("b", ue, [n, sh, "-", "-", sh, "-", "-", "-", "-", "-"]),
            ("b", tp, [n, sh, dc, pt, sh, dc, pt, "-", "-", "-"]),
            ("private", ue, [n, n, n, n, n, n, n, "-", n, n]),
            ("private", tp, [n, n, n, n, n, n, n, "-", n, n]),
        ];
        let arena = ArenaKey::from("viewer");
        for (viewer, integrity, expected) in cases {
            let clearance = scope(viewer);
            for mode in [RecallMode::Strict, RecallMode::Disclosure] {
                let bundle = db
                    .recall_bundle(&lighthouse(&arena, &clearance, integrity, mode))
                    .await?;
                let found = bundle
                    .episodes
                    .iter()
                    .map(|ep| (ep.episode_id.as_u128(), ep))
                    .collect::<BTreeMap<_, _>>();
                let mut visible = 0;
                for ((id, origin, tier, _), release) in RELEASE_ROWS.iter().zip(expected) {
                    // `Strict` only ever admits row 1.
                    let release = if mode == RecallMode::Strict && release != n {
                        "-"
                    } else {
                        release
                    };
                    visible += usize::from(release != "-");
                    let context =
                        format!("episode {id} from {viewer} at {integrity:?} in {mode:?}");
                    assert_eq!(
                        found.get(id).map_or("-", |ep| ep.release.as_str()),
                        release,
                        "{context}"
                    );
                    let Some(ep) = found.get(id) else {
                        continue;
                    };
                    assert_eq!(ep.disclosure, *tier, "{context}");
                    assert_eq!(ep.label.integrity, IntegrityLevel::TrustedPeer);
                    if ep.release == RecallRelease::Native {
                        assert_eq!(ep.label.confidentiality, scope(origin), "{context}");
                        assert_eq!(ep.released_from, None, "{context}");
                    } else {
                        // Released entries carry the viewer's scope and never diffuse.
                        assert_eq!(ep.label.confidentiality, clearance, "{context}");
                        assert_eq!(ep.released_from, Some(scope(origin)), "{context}");
                        assert_eq!(ep.ppr_score, 0.0, "{context}");
                    }
                    if ep.release == RecallRelease::Pointer {
                        assert!(ep.content.is_empty() && ep.attachments.is_empty());
                    } else {
                        assert!(!ep.content.is_empty());
                    }
                }
                assert_eq!(bundle.episodes.len(), visible);
                // Pointers follow every ranked body and never exceed two.
                let first_pointer = bundle
                    .episodes
                    .iter()
                    .position(|ep| ep.release == RecallRelease::Pointer)
                    .unwrap_or(bundle.episodes.len());
                assert!(bundle.episodes[first_pointer..]
                    .iter()
                    .all(|ep| ep.release == RecallRelease::Pointer));
                assert!(bundle.episodes.len() - first_pointer <= MAX_POINTERS);
                // Diffusion reaches `harbor` (and public episode 10) only from the
                // native private episode 5, never from its released copy.
                assert_eq!(
                    bundle
                        .activated_entities
                        .iter()
                        .any(|entity| entity.entity_id.as_ref() == "harbor"),
                    viewer == "private"
                );
            }
        }
        let public = ConfidentialityScope::Public;
        let bundle = db
            .recall_bundle(&lighthouse(&arena, &public, tp, RecallMode::Disclosure))
            .await?;
        let pointer = bundle
            .episodes
            .iter()
            .find(|ep| ep.episode_id == Uuid::from_u128(4))
            .ok_or("missing pointer")?;
        // Only entities visible in the viewer's scope survive on a pointer.
        assert_eq!(
            pointer
                .entity_ids
                .iter()
                .map(AsRef::as_ref)
                .collect::<Vec<_>>(),
            ["keeper", "obs:seen"]
        );
        assert_eq!(pointer.arena_key, Some(ArenaKey::from("original")));
        let scoped = scope("a");
        let native = db
            .recall_bundle(&lighthouse(&arena, &scoped, tp, RecallMode::Disclosure))
            .await?;
        let original = native
            .episodes
            .iter()
            .find(|ep| ep.episode_id == Uuid::from_u128(4))
            .ok_or("missing native episode")?;
        assert_eq!(original.attachments.len(), 1);
        assert_eq!(original.entity_ids.len(), 3);
        // Name relevance alone yields a pointer; content relevance is not required.
        let keeper = RecallQuery {
            text: "keeper",
            ..lighthouse(&arena, &public, tp, RecallMode::Disclosure)
        };
        let pointers = db
            .recall_bundle(&keeper)
            .await?
            .episodes
            .into_iter()
            .filter(|ep| ep.release == RecallRelease::Pointer)
            .map(|ep| ep.episode_id.as_u128())
            .collect::<Vec<_>>();
        assert_eq!(pointers, [9]);
        db.close().await;
        Ok(())
    }

    async fn release_rows(db: &SqliteGraphLtm) -> Result<Vec<(u128, String)>, PcsError> {
        Ok(db
            .list_releases(100)
            .await?
            .into_iter()
            .map(|record| {
                (
                    record.episode_id.as_u128(),
                    format!("{}@{}", record.release.as_str(), record.viewer_arena_key),
                )
            })
            .collect())
    }

    #[tokio::test]
    async fn only_agent_recall_audits_releases_and_inspection_writes_nothing(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let db = release_fixture(dir.path().join("audit.sqlite3")).await?;
        let arena = ArenaKey::from("viewer");
        let public = ConfidentialityScope::Public;
        let tp = IntegrityLevel::TrustedPeer;
        let accesses = |snapshot: StoreSnapshot| {
            snapshot
                .episodes
                .into_iter()
                .map(|row| (row.episode.episode_id.as_u128(), row.access_count))
                .collect::<BTreeMap<_, _>>()
        };
        let before = accesses(db.store.snapshot().await?);
        let inspection = db
            .inspect_recall(
                &lighthouse(&arena, &public, tp, RecallMode::Disclosure),
                false,
            )
            .await?;
        let releases = inspection
            .hits
            .iter()
            .map(|hit| (hit.row.episode.episode_id.as_u128(), hit.release))
            .collect::<BTreeMap<_, _>>();
        assert_eq!(releases[&2], RecallRelease::Shareable);
        assert_eq!(releases[&4], RecallRelease::Pointer);
        let pointer = inspection
            .hits
            .iter()
            .find(|hit| hit.release == RecallRelease::Pointer)
            .ok_or("missing inspected pointer")?;
        assert!(pointer.row.episode.content.is_empty());
        assert!(pointer.row.episode.attachments.is_empty());
        assert_eq!(pointer.row.episode.label.confidentiality, public);
        assert!(pointer.released_from.is_some());
        let history = db
            .inspect_recall(
                &RecallQuery {
                    limit: 1,
                    ..lighthouse(&arena, &public, tp, RecallMode::Disclosure)
                },
                true,
            )
            .await?;
        assert_eq!(history.hits.len(), 3);
        assert!(
            history.hits[1..]
                .iter()
                .all(|hit| hit.release == RecallRelease::Pointer
                    && hit.row.episode.content.is_empty())
        );
        assert!(!inspection
            .entities
            .iter()
            .any(|entity| entity.entity_id.as_ref() == "obs:hidden"));
        db.recall_bundle(&lighthouse(&arena, &public, tp, RecallMode::Strict))
            .await?;
        assert!(release_rows(&db).await?.is_empty());
        let after_strict = accesses(db.store.snapshot().await?);
        assert_eq!(after_strict[&1], before[&1] + 1);
        assert_eq!(after_strict[&2], before[&2]);

        db.recall_bundle(&lighthouse(&arena, &public, tp, RecallMode::Disclosure))
            .await?;
        let mut logged = release_rows(&db).await?;
        logged.sort();
        assert_eq!(
            logged,
            [
                (2, "shareable@viewer".to_owned()),
                (3, "pointer@viewer".to_owned()),
                (4, "pointer@viewer".to_owned()),
                (5, "shareable@viewer".to_owned()),
            ]
        );
        let records = db.list_releases(1).await?;
        assert_eq!(records.len(), 1);
        assert!(records[0].content.is_some() && records[0].label.is_some());
        db.close().await;
        Ok(())
    }

    struct OfferJudge {
        target: Uuid,
        offered: Mutex<Vec<String>>,
    }

    impl JudgePort for OfferJudge {
        fn evaluate<'a>(
            &'a self,
            _: ModelTaskRole,
            input: &'a JudgeInput<'a>,
            _: QoSClass,
        ) -> BoxFuture<'a, Result<pcs_core::schema::JudgeVerdict, PcsError>> {
            Box::pin(async move {
                self.offered
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .extend(input.actions.iter().map(|a| a.action_id.to_string()));
                Ok(pcs_core::schema::JudgeVerdict {
                    reception: None,
                    affect_impulse: 0,
                    salience: 1.0,
                    gear: Gear::Gear2,
                    gear_confidence: 1.0,
                    needs_deep_recall: false,
                    preferred_action_id: Some(
                        format!("memory.invalidate/{}", self.target).as_str().into(),
                    ),
                    action_confidence: 1.0,
                })
            })
        }
    }

    #[tokio::test]
    async fn group_retention_cannot_invalidate_released_private_history(
    ) -> Result<(), Box<dyn std::error::Error>> {
        use pcs_core::bus::{ReliableControlBus, TelemetryBroadcast};
        let dir = tempfile::tempdir()?;
        let db = Arc::new(graph_ltm(dir.path().join("strict.sqlite3")).await?);
        let private = Uuid::from_u128(5);
        let mut secret = test_episode(
            5,
            "old",
            SecurityLabel {
                integrity: IntegrityLevel::TrustedPeer,
                confidentiality: ConfidentialityScope::PrincipalPrivate,
            },
            &[],
        );
        // Shareable, so a `Disclosure` recall from the group would release it.
        secret.disclosure = Disclosure::Shareable;
        db.store_episode(secret).await?;
        let (reader, writer) = create_state_slot(Contexts::new());
        let memory = MemoryOrchestrator::new(reader, writer, db.clone(), vec![]);
        let bus = ReliableControlBus::new(TelemetryBroadcast::new());
        let (configuration, _writer) = create_state_slot(runtime_snapshot()?);
        let judge = Arc::new(OfferJudge {
            target: private,
            offered: Mutex::new(Vec::new()),
        });
        let runtime = MemoryRuntime {
            configuration,
            control: bus.subscribe("strict")?,
            judge: judge.clone(),
            embedder: Arc::new(FixedEmbedder),
            summarizer: Arc::new(DelayedSummary::default()),
            shutdown: CancellationToken::new(),
        };
        let arena = ArenaKey::from("group");
        let mut input = percept(&arena, 1);
        input.content = "old".into();
        input.label = SecurityLabel {
            integrity: IntegrityLevel::PrincipalVerified,
            confidentiality: ConfidentialityScope::ArenaScoped(arena.clone()),
        };
        memory
            .retain_verified(
                VerifiedTurns {
                    arena,
                    episode_input: input,
                    turns: vec![],
                },
                &runtime,
                CancellationToken::new(),
            )
            .await?;
        let offered = judge
            .offered
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        assert!(offered.iter().any(|id| id == "memory.retain"));
        assert!(!offered
            .iter()
            .any(|id| id.starts_with("memory.invalidate/")));
        let snapshot = db.store.snapshot().await?;
        let row = snapshot
            .episodes
            .iter()
            .find(|row| row.episode.episode_id == private)
            .ok_or("missing private episode")?;
        assert!(row.invalidated_at.is_none());
        // The new group episode was classified by the disclosure judge's fallback.
        let stored = snapshot
            .episodes
            .iter()
            .find(|row| row.episode.episode_id != private)
            .ok_or("missing retained episode")?;
        assert_eq!(
            (stored.episode.disclosure, stored.episode.disclosure_source),
            (Disclosure::Discretionary, DisclosureSource::Default)
        );
        drop(memory);
        drop(runtime);
        Arc::try_unwrap(db)
            .map_err(|_| "store shared")?
            .close()
            .await;
        Ok(())
    }

    #[derive(Default)]
    struct RecordingSummary {
        prompts: Mutex<Vec<String>>,
    }

    impl GeneratorPort for RecordingSummary {
        fn generate<'a>(
            &'a self,
            input: &'a GeneratorInput<'a>,
            _qos: QoSClass,
            _cancel: CancellationToken,
        ) -> BoxFuture<'a, Result<GenerationOutput, PcsError>> {
            Box::pin(async move {
                self.prompts
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .push(input.prompt.to_owned());
                Ok(GenerationOutput {
                    text: json!({
                        "topics":[]
                    })
                    .to_string(),
                    usage_tokens: 0,
                })
            })
        }

        fn stream<'a>(
            &'a self,
            _input: &'a GeneratorInput<'a>,
            _qos: QoSClass,
            _cancel: CancellationToken,
        ) -> BoxFuture<'a, Result<SegmentStream, PcsError>> {
            Box::pin(async { Err(PcsError::Config("complete output only".into())) })
        }
    }

    #[tokio::test]
    async fn successive_rebases_preserve_sources_without_rehearsing_old_summaries(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("rebase.sqlite3");
        let db = Arc::new(graph_ltm(path.clone()).await?);
        let arena: ArenaKey = "chat".into();
        let mut absent = test_entity("absent", "小夏");
        absent.aliases.push("老夏".into());
        db.upsert_entity(absent.clone()).await?;
        let (reader, writer) = create_state_slot(Contexts::new());
        let memory = MemoryOrchestrator::new(reader, writer, db.clone(), vec![absent]);
        let generator = RecordingSummary::default();
        let label = SecurityLabel {
            confidentiality: ConfidentialityScope::PrincipalPrivate,
            integrity: IntegrityLevel::TrustedPeer,
        };
        for n in 1..=74 {
            let mut incoming = percept(&arena, n);
            incoming.sender_anchor = Some(if n == 2 { "peer-b" } else { "peer-a" }.into());
            incoming.label = label.clone();
            if n == 1 {
                incoming.content = "老夏说想再合作，我只是转告。".into();
            }
            if n == 2 {
                incoming.content = "取消的是借书，不是还相机。".into();
            }
            assert!(memory.append_percept(&incoming)?);
            if n == 45 || n == 74 {
                assert!(
                    memory
                        .compact_arena(&arena, &generator, CancellationToken::new())
                        .await?
                );
                memory.flush_changes().await?;
            }
        }
        assert!(generator
            .prompts
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_empty());
        let view = memory.contexts().load();
        let summary = &view[&arena].frozen_turns[0];
        assert_eq!(summary.arena_seq, 59);
        assert!(summary.content.contains("turn-59"));
        assert!(!summary.content.contains("老夏"));
        let quoted = &view[&arena].frozen_turns[1];
        assert_eq!(quoted.arena_seq, 60);
        // Direct retention also uses only actual speakers. Name mentions
        // remain discoverable through lexical retrieval, not a profile edge.
        let mut mention = quoted.clone();
        mention.content = "我只想问小夏有没有空。".into();
        assert_eq!(
            memory.speakers(&arena, [&mention].into_iter()),
            [observed_id(&arena, "peer-a")]
        );
        drop(memory);
        Arc::try_unwrap(db)
            .map_err(|_| "memory store still shared")?
            .close()
            .await;

        let restored = graph_ltm(path).await?;
        let snapshot = restored.store.snapshot().await?;
        assert_eq!(snapshot.episodes.len(), 16);
        let original = snapshot
            .episodes
            .iter()
            .filter(|r| r.episode.content.contains("老夏"))
            .collect::<Vec<_>>();
        assert_eq!(original.len(), 1);
        let evidence = &original[0].episode;
        assert_eq!(evidence.label, label);
        assert_eq!(evidence.disclosure, Disclosure::Sealed);
        assert!(evidence.content.contains("发信人1") && evidence.content.contains("发信人2"));
        assert!(!evidence.content.contains("peer-"));
        assert_eq!(evidence.entity_ids.len(), 2);
        for anchor in ["peer-a", "peer-b"] {
            assert!(evidence.entity_ids.contains(&observed_id(&arena, anchor)));
        }
        assert!(snapshot
            .episodes
            .iter()
            .all(|r| !r.episode.content.contains("pcs-source:")));
        assert_eq!(
            restored.restored_contexts().await?[&arena].frozen_turns[0].content,
            summary.content
        );
        restored.close().await;
        Ok(())
    }

    #[tokio::test]
    async fn internal_turns_advance_sequence_but_stay_out_of_episodes_and_compaction(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let directory = tempfile::tempdir()?;
        let db = Arc::new(graph_ltm(directory.path().join("internal.sqlite3")).await?);
        let (reader, writer) = create_state_slot(Contexts::new());
        let memory = MemoryOrchestrator::new(reader, writer, db.clone(), Vec::new());
        let arena = ArenaKey::from("room");
        let quiet = ArenaKey::from("quiet");
        for seq in 1..=45 {
            let mut input = percept(&arena, seq);
            input.sender_anchor = Some("guest".into());
            if seq % 3 == 2 {
                input.origin_class = PerceptOriginClass::InternalDmn;
                input.sender_anchor = None;
                input.content = format!("idle-{seq}");
            }
            assert!(memory.append_percept(&input)?);
            let mut idle = percept(&quiet, seq);
            idle.origin_class = PerceptOriginClass::InternalDmn;
            idle.content = format!("idle-{seq}");
            assert!(memory.append_percept(&idle)?);
        }
        let window = memory
            .contexts()
            .load()
            .get(&arena)
            .cloned()
            .ok_or("missing window")?;
        assert_eq!(window.arena_seq, 45);
        assert!(window
            .frozen_turns
            .iter()
            .all(|turn| turn.internal == turn.content.starts_with("idle-")));
        assert_eq!(window.frozen_turns[1].role, TurnRole::Summary);
        let wire = serde_json::to_value(&window.frozen_turns[..2])?;
        assert!(wire[0].get("internal").is_none());
        assert_eq!(wire[1]["internal"], true);

        let outcome = VerifiedOutcome {
            cancelled: false,
            task_id: Uuid::now_v7(),
            arena_key: arena.clone(),
            trigger_seq: 45,
            label: public_label(),
            succeeded: true,
            mono_ts: MonoMs(46),
            unix_ts: UnixMs(46),
            report: Some(ActionExecutionReport {
                delivery: Some(DeliveryReceipt {
                    delivered_segments: vec![PerformativeSegment {
                        text: "reply".into(),
                        affect_tag: None,
                    }],
                    interrupted: false,
                }),
                tool_output: None,
                summary: None,
            }),
        };
        let mut triggers = Vec::new();
        let receipts = memory.record_with_triggers(&outcome, &mut triggers)?;
        // The internal turn at 44 ends the causal run of user turns.
        assert!(triggers.iter().map(|turn| turn.arena_seq).eq([45]));
        let mut turns = window.frozen_turns[42..].to_vec();
        turns.extend(receipts);
        let work = VerifiedTurns::from_outcome(&outcome, turns).ok_or("no verified turns")?;
        assert_eq!(
            work.episode_input.content,
            "[user:guest] turn-43\n[user:guest] turn-45\n[assistant] reply"
        );
        assert!(work.turns.iter().all(|turn| !turn.internal));

        let summarizer = RecordingSummary::default();
        assert!(
            memory
                .compact_arena(&arena, &summarizer, CancellationToken::new())
                .await?
        );
        let prompts = summarizer
            .prompts
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        assert!(prompts.is_empty(), "lossless text fits without a model");
        let snapshot = memory.contexts().load();
        let view = &snapshot[&arena].frozen_turns[0].content;
        assert!(view.contains("turn-1") && view.contains("turn-30"));
        assert!(!view.contains("idle-"));
        let rebased = memory.contexts().load()[&arena].clone();
        assert!(!rebased.frozen_turns[0].internal);
        assert_eq!(rebased.frozen_turns[0].role, TurnRole::Summary);

        // A prefix of only internal turns is never summarized.
        let silent = RecordingSummary::default();
        assert!(
            memory
                .compact_arena(&quiet, &silent, CancellationToken::new())
                .await?
        );
        assert!(silent
            .prompts
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_empty());
        let rebased = memory.contexts().load()[&quiet].clone();
        assert_eq!(rebased.arena_seq, 45);
        assert_eq!(rebased.frozen_turns.len(), 1 + 45 - REBASE_PREFIX);
        assert!(rebased.frozen_turns[0].internal);
        assert_eq!(rebased.frozen_turns[0].arena_seq, 30);
        let rows = db.store.snapshot().await?.episodes;
        assert!(!rows.is_empty());
        assert!(rows
            .iter()
            .all(|r| r.episode.arena_key == arena && !r.episode.content.contains("idle-")));
        drop(memory);
        Arc::try_unwrap(db)
            .map_err(|_| "memory store still shared")?
            .close()
            .await;
        Ok(())
    }
}

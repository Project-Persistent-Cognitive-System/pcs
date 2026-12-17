//! Flat cosine index with validity and information-flow prefiltering.

use std::{
    cmp::{Ordering, Reverse},
    collections::{BinaryHeap, HashMap},
};

use pcs_core::{
    clock::UnixMs,
    error::PcsError,
    security::{ConfidentialityScope, SecurityLabel},
};
use uuid::Uuid;

#[derive(Debug, Clone)]
pub struct EpisodeVisibility {
    pub episode_id: Uuid,
    pub label: SecurityLabel,
    pub recorded_at: UnixMs,
    pub valid_from: UnixMs,
    pub invalidated_at: Option<UnixMs>,
}

impl EpisodeVisibility {
    pub fn can_recall(&self, clearance: &ConfidentialityScope, now: UnixMs) -> bool {
        self.invalidated_at.is_none()
            && self.recorded_at <= now
            && self.valid_from <= now
            && self.label.can_flow_to(clearance)
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct VectorSearchHit {
    pub episode_id: Uuid,
    pub score: f32,
}

struct Ranked(VectorSearchHit);

impl Ord for Ranked {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0
            .score
            .total_cmp(&other.0.score)
            .then_with(|| other.0.episode_id.cmp(&self.0.episode_id))
    }
}

impl PartialOrd for Ranked {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for Ranked {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for Ranked {}

pub struct FilteredFlatVectorIndex {
    dimension: usize,
    vectors: Vec<f32>,
    metadata: Vec<EpisodeVisibility>,
    valid_bitmap: Vec<bool>,
    positions: HashMap<Uuid, usize>,
}

impl FilteredFlatVectorIndex {
    pub fn new(dimension: usize) -> Result<Self, PcsError> {
        if dimension == 0 {
            return Err(storage("vector index dimension must be positive"));
        }
        Ok(Self {
            dimension,
            vectors: Vec::new(),
            metadata: Vec::new(),
            valid_bitmap: Vec::new(),
            positions: HashMap::new(),
        })
    }

    pub fn insert(&mut self, metadata: EpisodeVisibility, vector: &[f32]) -> Result<(), PcsError> {
        if self.positions.contains_key(&metadata.episode_id) {
            return Err(storage("duplicate vector episode ID"));
        }
        let unit = normalized(vector, self.dimension)?;
        self.insert_normalized(metadata, &unit);
        Ok(())
    }

    /// Accept only data prepared by `normalized` for this index's own dimension.
    pub(super) fn insert_normalized(&mut self, metadata: EpisodeVisibility, unit: &[f32]) {
        self.positions
            .insert(metadata.episode_id, self.metadata.len());
        self.valid_bitmap.push(metadata.invalidated_at.is_none());
        self.vectors.extend_from_slice(unit);
        self.metadata.push(metadata);
    }

    pub fn invalidate(&mut self, episode_id: Uuid, at: UnixMs) -> bool {
        let Some(&index) = self.positions.get(&episode_id) else {
            return false;
        };
        if !self.valid_bitmap[index] {
            return false;
        }
        self.valid_bitmap[index] = false;
        self.metadata[index].invalidated_at = Some(at);
        true
    }

    pub fn search(
        &self,
        query: &[f32],
        limit: usize,
        clearance: &ConfidentialityScope,
        now: UnixMs,
    ) -> Result<Vec<VectorSearchHit>, PcsError> {
        self.search_where(query, limit, |entry| entry.can_recall(clearance, now))
    }

    /// For graph inspection only. Scope and lifetime are checked before exposing
    /// the normalized slice; inspection never invokes a model or marks access.
    pub(super) fn visible_vector(
        &self,
        id: Uuid,
        clearance: &ConfidentialityScope,
        now: UnixMs,
    ) -> Option<&[f32]> {
        let index = *self.positions.get(&id)?;
        if !self.metadata.get(index)?.can_recall(clearance, now) {
            return None;
        }
        let offset = index.checked_mul(self.dimension)?;
        self.vectors
            .get(offset..offset.checked_add(self.dimension)?)
    }

    /// Rank only valid entries accepted by `eligible`. The predicate decides
    /// visibility before any vector data of that entry is read.
    pub fn search_where(
        &self,
        query: &[f32],
        limit: usize,
        eligible: impl Fn(&EpisodeVisibility) -> bool,
    ) -> Result<Vec<VectorSearchHit>, PcsError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let query = normalized(query, self.dimension)?;
        let mut ranked = BinaryHeap::<Reverse<Ranked>>::new();
        for (position, entry) in self.metadata.iter().enumerate() {
            if !self.valid_bitmap[position] || !eligible(entry) {
                continue;
            }
            // All temporal and clearance checks above precede access to vector data.
            let offset = position * self.dimension;
            let vector = &self.vectors[offset..offset + self.dimension];
            let score = vector
                .iter()
                .zip(&query)
                .map(|(value, q)| value * q)
                .sum::<f32>()
                .clamp(-1.0, 1.0);
            let hit = Ranked(VectorSearchHit {
                episode_id: entry.episode_id,
                score,
            });
            if ranked.len() < limit {
                ranked.push(Reverse(hit));
            } else if let Some(mut worst) = ranked.peek_mut() {
                if hit > worst.0 {
                    *worst = Reverse(hit);
                }
            }
        }
        Ok(ranked
            .into_sorted_vec()
            .into_iter()
            .map(|Reverse(hit)| hit.0)
            .collect())
    }
}

pub(super) fn normalized(vector: &[f32], dimension: usize) -> Result<Vec<f32>, PcsError> {
    if vector.len() != dimension || vector.iter().any(|value| !value.is_finite()) {
        return Err(storage("vector length or component is invalid"));
    }
    let magnitude = vector
        .iter()
        .map(|value| f64::from(*value).powi(2))
        .sum::<f64>()
        .sqrt();
    if magnitude == 0.0 {
        return Ok(vector.to_vec());
    }
    Ok(vector
        .iter()
        .map(|value| (f64::from(*value) / magnitude) as f32)
        .collect())
}

fn storage(message: &str) -> PcsError {
    PcsError::Storage(message.into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use pcs_core::security::IntegrityLevel;

    fn entry(n: u128, scope: ConfidentialityScope, valid: i64) -> EpisodeVisibility {
        EpisodeVisibility {
            episode_id: Uuid::from_u128(n),
            label: SecurityLabel {
                integrity: IntegrityLevel::TrustedPeer,
                confidentiality: scope,
            },
            recorded_at: UnixMs(10),
            valid_from: UnixMs(valid),
            invalidated_at: None,
        }
    }

    #[test]
    fn test_sparse_arena_pre_filtered_recall_and_bitemporal_invalidation() -> Result<(), PcsError> {
        let mut index = FilteredFlatVectorIndex::new(2)?;
        let hidden = ConfidentialityScope::ArenaScoped("arena-a".into());
        let clearance = ConfidentialityScope::ArenaScoped("arena-b".into());
        for n in 0..9_900 {
            index.insert(entry(n, hidden.clone(), 10), &[1.0, 0.0])?;
        }
        // All visible matches rank below the private population without prefiltering.
        for n in 9_900..10_000 {
            index.insert(entry(n, ConfidentialityScope::Public, 10), &[0.5, 0.5])?;
        }
        index.insert(entry(10_000, ConfidentialityScope::Public, 30), &[1.0, 0.0])?;
        let query = [1.0, 0.0];
        let result = index.search(&query, 100, &clearance, UnixMs(20))?;
        assert!(result
            .iter()
            .map(|hit| hit.episode_id.as_u128())
            .eq(9_900..10_000));
        assert!(index.search(&query, 100, &clearance, UnixMs(5))?.is_empty());
        assert!(index.invalidate(Uuid::from_u128(9_900), UnixMs(21)));
        let result = index.search(&query, 100, &clearance, UnixMs(21))?;
        assert!(result
            .iter()
            .map(|hit| hit.episode_id.as_u128())
            .eq(9_901..10_000));
        let later = index.search(&query, 100, &clearance, UnixMs(30))?;
        assert_eq!(later.len(), 100);
        assert_eq!(
            later.first().map(|hit| hit.episode_id),
            Some(Uuid::from_u128(10_000))
        );
        assert!(later.iter().all(|hit| hit.episode_id.as_u128() >= 9_901));
        Ok(())
    }
}

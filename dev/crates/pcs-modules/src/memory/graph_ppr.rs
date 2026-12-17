//! Information-flow-filtered episode/entity diffusion and ACT-R activation.

use std::collections::{BTreeMap, HashMap};

use pcs_core::{clock::UnixMs, schema::EntityId, security::ConfidentialityScope};
use petgraph::{
    stable_graph::{NodeIndex, StableUnGraph},
    visit::{EdgeRef, NodeIndexable},
};
use uuid::Uuid;

use super::vector_index::EpisodeVisibility;

type Node = NodeIndex<usize>;

enum MemoryNode {
    Episode(EpisodeVisibility),
    Entity,
}

#[derive(Default)]
pub struct BipartiteMemoryGraph {
    graph: StableUnGraph<MemoryNode, f64, usize>,
    episodes: HashMap<Uuid, Node>,
    entities: HashMap<EntityId, Node>,
}

impl BipartiteMemoryGraph {
    pub fn insert_episode(&mut self, metadata: EpisodeVisibility, entities: &[EntityId]) {
        if self.episodes.contains_key(&metadata.episode_id) {
            return;
        }
        let id = metadata.episode_id;
        let episode = self.graph.add_node(MemoryNode::Episode(metadata));
        self.episodes.insert(id, episode);
        for id in entities {
            let entity = *self
                .entities
                .entry(id.clone())
                .or_insert_with(|| self.graph.add_node(MemoryNode::Entity));
            self.graph.update_edge(episode, entity, 1.0);
        }
    }

    pub fn invalidate(&mut self, id: Uuid, at: UnixMs) -> bool {
        let Some(&node) = self.episodes.get(&id) else {
            return false;
        };
        let Some(MemoryNode::Episode(episode)) = self.graph.node_weight_mut(node) else {
            return false;
        };
        if episode.invalidated_at.is_some() {
            return false;
        }
        episode.invalidated_at = Some(at);
        true
    }

    fn visible_episodes(&self, clearance: &ConfidentialityScope, now: UnixMs) -> Vec<bool> {
        let mut eligible = vec![false; self.graph.node_bound()];
        for &node in self.episodes.values() {
            eligible[node.index()] = matches!(self.graph.node_weight(node),
                Some(MemoryNode::Episode(episode)) if episode.can_recall(clearance, now));
        }
        eligible
    }
}

/// Personalized PageRank with restart. Build the eligible induced graph before
/// computing any transition, including degrees and dangling mass.
#[derive(Debug, Default)]
pub struct PprDiffusion {
    pub episode_scores: BTreeMap<Uuid, f64>,
    pub entity_scores: BTreeMap<EntityId, f64>,
}

pub fn compute_ppr_scores(
    memory: &BipartiteMemoryGraph,
    episode_seeds: &[(Uuid, f64)],
    entity_seeds: &[(EntityId, f64)],
    clearance: &ConfidentialityScope,
    now: UnixMs,
) -> PprDiffusion {
    const DAMPING: f64 = 0.85;
    const MAX_ITERATIONS: usize = 32;
    const CONVERGENCE: f64 = 1e-9;
    let graph = &memory.graph;
    let mut eligible = memory.visible_episodes(clearance, now);
    for &entity in memory.entities.values() {
        eligible[entity.index()] = graph.neighbors(entity).any(|node| eligible[node.index()]);
    }
    let eligible_seeds = episode_seeds
        .iter()
        .filter_map(|(id, weight)| Some((*memory.episodes.get(id)?, *weight)))
        .chain(
            entity_seeds
                .iter()
                .filter_map(|(id, weight)| Some((*memory.entities.get(id)?, *weight))),
        )
        .filter(|(node, weight)| eligible[node.index()] && weight.is_finite() && *weight > 0.0)
        .collect::<Vec<_>>();
    let largest = eligible_seeds.iter().map(|(_, w)| *w).fold(0.0, f64::max);
    if largest == 0.0 {
        return PprDiffusion::default();
    }
    let mut restart = vec![0.0; eligible.len()];
    for (node, weight) in eligible_seeds {
        restart[node.index()] += weight / largest;
    }
    let total = restart.iter().sum::<f64>();
    for value in &mut restart {
        *value /= total;
    }

    let mut edges = vec![Vec::<(usize, f64)>::new(); eligible.len()];
    for node in graph.node_indices().filter(|node| eligible[node.index()]) {
        let neighbors = &mut edges[node.index()];
        for edge in graph
            .edges(node)
            .filter(|edge| eligible[edge.target().index()])
        {
            neighbors.push((edge.target().index(), *edge.weight()));
        }
        let degree = neighbors.iter().map(|(_, weight)| *weight).sum::<f64>();
        for (_, weight) in neighbors {
            *weight /= degree;
        }
    }

    let mut rank = restart.clone();
    let mut next = vec![0.0; rank.len()];
    for _ in 0..MAX_ITERATIONS {
        let dangling = rank
            .iter()
            .zip(&edges)
            .filter(|(_, neighbors)| neighbors.is_empty())
            .map(|(score, _)| *score)
            .sum::<f64>();
        let restart_mass = 1.0 - DAMPING + DAMPING * dangling;
        for (score, seed) in next.iter_mut().zip(&restart) {
            *score = restart_mass * seed;
        }
        for (from, neighbors) in edges.iter().enumerate() {
            for &(to, weight) in neighbors {
                next[to] += DAMPING * rank[from] * weight;
            }
        }
        let change = rank
            .iter()
            .zip(&next)
            .map(|(a, b)| (a - b).abs())
            .sum::<f64>();
        std::mem::swap(&mut rank, &mut next);
        if change < CONVERGENCE {
            break;
        }
    }
    let episode_scores = memory
        .episodes
        .iter()
        .filter_map(|(&id, &node)| {
            let score = rank[node.index()];
            (eligible[node.index()] && score > 0.0).then_some((id, score))
        })
        .collect();
    let entity_scores = memory
        .entities
        .iter()
        .filter_map(|(id, node)| {
            let score = rank[node.index()];
            (eligible[node.index()] && score > 0.0).then(|| (id.clone(), score))
        })
        .collect();
    PprDiffusion {
        episode_scores,
        entity_scores,
    }
}

/// ACT-R power law with the available sufficient summary: access count and
/// last access time. Group the accesses at the last observed time.
pub fn actr_base_activation(access_count: u64, last_accessed_at: UnixMs, now: UnixMs) -> f64 {
    let seconds = now.0.saturating_sub(last_accessed_at.0).max(0) as f64 / 1_000.0;
    (access_count.max(1) as f64).ln() - 0.5 * seconds.max(1.0).ln()
}

#[cfg(test)]
mod tests {
    use super::*;
    use pcs_core::security::{IntegrityLevel, SecurityLabel};

    fn metadata(n: u128, confidentiality: ConfidentialityScope) -> EpisodeVisibility {
        EpisodeVisibility {
            episode_id: Uuid::from_u128(n),
            label: SecurityLabel {
                integrity: IntegrityLevel::TrustedPeer,
                confidentiality,
            },
            recorded_at: UnixMs(10),
            valid_from: UnixMs(10),
            invalidated_at: None,
        }
    }

    #[test]
    fn private_and_invalid_bridges_cannot_transmit_activation() {
        let mut graph = BipartiteMemoryGraph::default();
        let public = ConfidentialityScope::Public;
        let scoped = ConfidentialityScope::ArenaScoped("private".into());
        let a = EntityId::from("left");
        let b = EntityId::from("right");
        graph.insert_episode(metadata(1, public.clone()), std::slice::from_ref(&a));
        graph.insert_episode(metadata(2, scoped.clone()), &[a.clone(), b.clone()]);
        graph.insert_episode(metadata(3, public.clone()), std::slice::from_ref(&b));
        graph.insert_episode(metadata(4, public.clone()), &[a, b]);
        let seed = [(Uuid::from_u128(1), 1.0)];
        let active = compute_ppr_scores(&graph, &seed, &[], &public, UnixMs(20)).episode_scores;
        assert!(active.contains_key(&Uuid::from_u128(3)));
        assert!(!active.contains_key(&Uuid::from_u128(2)));
        assert!(graph.invalidate(Uuid::from_u128(4), UnixMs(21)));
        let after = compute_ppr_scores(&graph, &seed, &[], &public, UnixMs(21)).episode_scores;
        assert_eq!(
            after.keys().copied().collect::<Vec<_>>(),
            vec![Uuid::from_u128(1)]
        );
        let authorized = compute_ppr_scores(&graph, &seed, &[], &scoped, UnixMs(21)).episode_scores;
        assert!(authorized.contains_key(&Uuid::from_u128(2)));
        assert!(authorized.contains_key(&Uuid::from_u128(3)));
        assert!(!authorized.contains_key(&Uuid::from_u128(4)));
    }

    #[test]
    fn frequent_recent_access_has_higher_activation() {
        let now = UnixMs(100_000);
        assert!(
            actr_base_activation(4, UnixMs(98_000), now)
                > actr_base_activation(1, UnixMs(98_000), now)
        );
        assert!(
            actr_base_activation(1, UnixMs(98_000), now) > actr_base_activation(1, UnixMs(0), now)
        );
    }
}

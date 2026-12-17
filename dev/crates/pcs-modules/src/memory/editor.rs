//! Principal control-plane views over committed, native, arena-local memory.
//! Never run model inference, cross-scope disclosure or ACT-R rehearsal here.

use std::collections::BTreeSet;

use super::{
    observed_id, sqlite_actor::Edit, Arc, ArenaKey, ConfidentialityScope, Deserialize, Disclosure,
    DisclosureSource, Entity, EntityId, EpisodeSource, IntegrityLevel, LongTermEpisode,
    PoisonError, SearchCache, SecurityLabel, SqliteGraphLtm, StoredEpisode, UnixMs, Uuid, Value,
    WriteCommand, SEED_LORE,
};
use serde_json::json;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Graph {
    cursor: Option<Uuid>,
    limit: Option<usize>,
    episode_id: Option<Uuid>,
    entity_id: Option<String>,
    #[serde(default)]
    include_invalidated: bool,
    #[serde(default)]
    include_similarity: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Change {
    content: String,
    entity_ids: Vec<String>,
    disclosure: Disclosure,
    reason: Option<String>,
}

struct Scope {
    arena: ArenaKey,
    clearance: ConfidentialityScope,
    now: UnixMs,
}

impl Scope {
    fn native(&self, row: &StoredEpisode) -> bool {
        let ep = &row.episode;
        // Seed imports use the synthetic arena "seed" for public/private lore.
        // Project them only in that exact scope. Principal clearance alone is
        // deliberately insufficient to merge every arena into this graph.
        let in_arena = ep.arena_key == self.arena
            || (row.inspection_source == SEED_LORE
                && ep.arena_key.as_ref() == "seed"
                && ep.label.confidentiality == self.clearance);
        in_arena
            && ep.label.can_flow_to(&self.clearance)
            && ep.created_unix_ms <= self.now
            && ep.valid_from_unix_ms <= self.now
    }

    fn visible_entity(&self, entity: &Entity) -> bool {
        !entity.entity_id.as_ref().starts_with("obs:")
            || entity
                .hard_anchors
                .get("observed")
                .is_some_and(|anchor| observed_id(&self.arena, anchor) == entity.entity_id)
    }
}

impl SqliteGraphLtm {
    /// The app verifies the principal and supplies a clearance from the live arena cap.
    pub async fn control_request(
        &self,
        op: &str,
        id: &str,
        arena: &str,
        clearance: &ConfidentialityScope,
        now: UnixMs,
        mut body: Value,
    ) -> Result<Value, u16> {
        let fields = body.as_object_mut().ok_or(422u16)?;
        if arena.trim().is_empty() || fields.remove("arena_key").is_some_and(|v| v != arena) {
            return Err(422);
        }
        let scope = Scope {
            arena: arena.into(),
            clearance: clearance.clone(),
            now,
        };
        match op {
            "graph" => {
                let query: Graph = serde_json::from_value(body).map_err(|_| 422u16)?;
                let permit = self
                    .searches
                    .clone()
                    .acquire_owned()
                    .await
                    .map_err(|_| 503u16)?;
                let cache = self.cache.clone();
                tokio::task::spawn_blocking(move || {
                    let _permit = permit;
                    let cache = cache.read().unwrap_or_else(PoisonError::into_inner);
                    query.page(&scope, &cache)
                })
                .await
                .map_err(|_| 500u16)?
            }
            "create" | "revise" => {
                let change: Change = serde_json::from_value(body).map_err(|_| 422u16)?;
                let previous = if op == "revise" {
                    Some(Uuid::parse_str(id).map_err(|_| 422u16)?)
                } else {
                    None
                };
                self.edit(scope, previous, change).await
            }
            _ => Err(404),
        }
    }

    async fn edit(
        &self,
        scope: Scope,
        previous_id: Option<Uuid>,
        change: Change,
    ) -> Result<Value, u16> {
        if change.content.trim().is_empty()
            || change.content.len() > 16 * 1024
            || change.entity_ids.len() > 64
            || change.reason.is_some() != previous_id.is_some()
            || change
                .reason
                .as_ref()
                .is_some_and(|r| r.trim().is_empty() || r.len() > 1024)
        {
            return Err(422);
        }
        let linked: BTreeSet<EntityId> = change
            .entity_ids
            .iter()
            .map(|id| id.as_str().into())
            .collect();
        if linked.len() != change.entity_ids.len() {
            return Err(422);
        }
        let integrity = {
            let cache = self.cache.read().unwrap_or_else(PoisonError::into_inner);
            if !linked.iter().all(|id| {
                cache
                    .entities
                    .get(id)
                    .is_some_and(|e| scope.visible_entity(e))
            }) {
                return Err(422);
            }
            if let Some(id) = previous_id {
                let old = cache
                    .episodes
                    .get(&id)
                    .filter(|row| {
                        scope.native(row) && row.episode.label.confidentiality == scope.clearance
                    })
                    .ok_or(404u16)?;
                if old.invalidated_at.is_some() {
                    return Err(409);
                }
                old.episode.label.integrity
            } else {
                IntegrityLevel::PrincipalVerified
            }
        };
        let edit = Edit {
            previous_id,
            reason: change.reason,
            original_tier: change.disclosure,
        };
        let id = Uuid::now_v7();
        let episode = LongTermEpisode {
            episode_id: id,
            arena_key: scope.arena,
            label: SecurityLabel {
                integrity,
                confidentiality: scope.clearance,
            },
            source: EpisodeSource::DirectObserved,
            confidence: 1.0,
            base_salience: 0.5,
            content: change.content,
            entity_ids: linked.into_iter().collect(),
            created_unix_ms: scope.now,
            valid_from_unix_ms: scope.now,
            disclosure: change.disclosure,
            disclosure_source: DisclosureSource::Principal,
            // Never reuse an embedding or attachment belonging to a previous
            // version. Text enters the same lexical/PPR path as unembedded seeds.
            attachments: Vec::new(),
            embedding: None,
        };
        let mut row = StoredEpisode::newly_stored(episode.clone());
        row.inspection_source = "manual";
        row.edit = Some(edit.clone());
        let cache = Arc::clone(&self.cache);
        let changed = self
            .store
            .write_with_commit(
                WriteCommand::EditEpisode { episode, edit },
                move |changed| {
                    if changed {
                        let mut cache = cache.write().unwrap_or_else(PoisonError::into_inner);
                        if let Some(previous) = previous_id {
                            cache.invalidate(previous, scope.now);
                        }
                        cache.insert(row, None);
                    }
                },
            )
            .await
            .map_err(|_| 500u16)?;
        if !changed {
            return Err(409);
        }
        Ok(json!({"episode_id":id}))
    }
}

fn previous(row: &StoredEpisode) -> Option<Uuid> {
    row.edit.as_ref().and_then(|edit| edit.previous_id)
}

impl Graph {
    fn page(&self, scope: &Scope, cache: &SearchCache) -> Result<Value, u16> {
        let limit = self.limit.unwrap_or(50);
        if !(1..=100).contains(&limit) || (self.episode_id.is_some() && self.entity_id.is_some()) {
            return Err(422);
        }
        let eligible = |row: &StoredEpisode| {
            scope.native(row) && (self.include_invalidated || row.invalidated_at.is_none())
        };
        let focal = self
            .episode_id
            .map(|id| {
                cache
                    .episodes
                    .get(&id)
                    .filter(|row| eligible(row))
                    .ok_or(404u16)
            })
            .transpose()?;
        let mut ids = BTreeSet::new();
        if let Some(key) = &self.entity_id {
            let id = EntityId::from(key.as_str());
            if !cache
                .entities
                .get(&id)
                .is_some_and(|e| scope.visible_entity(e))
            {
                return Err(404);
            }
            ids.insert(id);
        }
        if let Some(row) = focal {
            ids.extend(
                row.episode
                    .entity_ids
                    .iter()
                    .filter(|id| {
                        cache
                            .entities
                            .get(*id)
                            .is_some_and(|e| scope.visible_entity(e))
                    })
                    .cloned(),
            );
        }
        let mut nearby = BTreeSet::new();
        if let Some(id) = self.episode_id.filter(|_| self.include_similarity) {
            if let Some(v) = cache
                .vectors
                .visible_vector(id, &scope.clearance, scope.now)
            {
                let hits = cache
                    .vectors
                    .search_where(v, 8, |entry| {
                        entry.episode_id != id
                            && cache
                                .episodes
                                .get(&entry.episode_id)
                                .is_some_and(|row| eligible(row) && row.invalidated_at.is_none())
                    })
                    .map_err(|_| 500u16)?;
                nearby.extend(hits.iter().filter(|h| h.score > 0.0).map(|h| h.episode_id));
            }
        }
        let mut page = cache
            .episodes
            .range(..self.cursor.unwrap_or(Uuid::max()))
            .rev()
            .filter(|(id, row)| {
                if !eligible(row) || Some(**id) == self.episode_id {
                    return false;
                }
                if self.episode_id.is_none() && self.entity_id.is_none() {
                    return true;
                }
                row.episode.entity_ids.iter().any(|id| ids.contains(id))
                    || nearby.contains(*id)
                    || focal.is_some_and(|root| {
                        previous(root) == Some(**id) || previous(row) == self.episode_id
                    })
            })
            .take(limit + 1)
            .map(|(_, row)| row)
            .collect::<Vec<_>>();
        let next = if page.len() > limit {
            page.pop();
            page.last().map(|row| row.episode.episode_id)
        } else {
            None
        };
        // Keep the focal node on every page so the client can render the edges.
        if let Some(row) = focal {
            page.insert(0, row);
        }
        let mut edges = Vec::new();
        let mut episodes = Vec::new();
        let mut vectors = Vec::<(Uuid, &[f32])>::new();
        for row in &page {
            let ep = &row.episode;
            let linked = ep
                .entity_ids
                .iter()
                .filter(|id| {
                    cache
                        .entities
                        .get(*id)
                        .is_some_and(|e| scope.visible_entity(e))
                })
                .collect::<Vec<_>>();
            ids.extend(linked.iter().copied().cloned());
            for id in &linked {
                edges.push(json!({"source":ep.episode_id,"target":id,"kind":"entity"}));
            }
            let predecessor = previous(row).filter(|id| {
                cache
                    .episodes
                    .get(id)
                    .is_some_and(|prior| scope.native(prior))
            });
            if let Some(id) =
                predecessor.filter(|old| page.iter().any(|p| p.episode.episode_id == *old))
            {
                edges.push(json!({"source":id,"target":ep.episode_id,"kind":"revision"}));
            }
            if self.include_similarity && row.invalidated_at.is_none() {
                if let Some(v) =
                    cache
                        .vectors
                        .visible_vector(ep.episode_id, &scope.clearance, scope.now)
                {
                    for (other_id, other) in &vectors {
                        let score = v
                            .iter()
                            .zip(*other)
                            .map(|(a, b)| a * b)
                            .sum::<f32>()
                            .clamp(-1., 1.);
                        if score > 0. {
                            edges.push(json!({"source":other_id,"target":ep.episode_id,"kind":"similarity","score":score}));
                        }
                    }
                    vectors.push((ep.episode_id, v));
                }
            }
            episodes.push(json!({
                "episode_id":ep.episode_id,"arena_key":scope.arena,"label":ep.label,
                "content":ep.content,"entity_ids":linked,"disclosure":ep.disclosure,
                "created_unix_ms":ep.created_unix_ms,"valid_until_unix_ms":row.invalidated_at,
                "source_type":row.inspection_source,"previous_id":predecessor,
                "reason":row.edit.as_ref().and_then(|edit|edit.reason.as_ref()),
                "original_disclosure":row.edit.as_ref().map(|edit|edit.original_tier),
                "disclosure_decided_by":ep.disclosure_source,
                "invalidation_reason":row.invalidation_reason,
                "audit":row.audit,
            }));
        }
        let entities = ids.iter().filter_map(|id|cache.entities.get(id))
            .map(|entity|json!({"entity_id":entity.entity_id,"canonical_name":entity.canonical_name}))
            .collect::<Vec<_>>();
        Ok(json!({"episodes":episodes,"entities":entities,"edges":edges,"next_cursor":next}))
    }
}

//! Local source references for one existing planning request. No model can
//! provide an entity key, select an arena or change an access grant.
use pcs_core::{
    agency::{IdentityEvidence, Witness},
    schema::{ArenaContextSnapshot, TurnEntry, TurnRole},
    security::ArenaKey,
};
use serde::Deserialize;
use serde_json::{json, Value};

use super::compiler::{ElsewhereTurn, PromptContext, PRINCIPAL_ANCHORS};

pub(super) fn witness(
    key: &ArenaKey,
    context: &ArenaContextSnapshot,
    turn: &TurnEntry,
) -> Option<Witness> {
    let anchor = turn.sender_anchor.as_deref()?;
    if !matches!(
        turn.observation_kind,
        pcs_core::schema::ObservationKind::Direct | pcs_core::schema::ObservationKind::Transcript
    ) || turn.internal
        || turn.role != TurnRole::User
        || PRINCIPAL_ANCHORS.contains(&anchor)
        || turn.content.chars().count() > super::hub::ELSEWHERE_CHARS
        || !turn.attachments.is_empty()
    {
        return None;
    }
    let actor = context.speaker(&turn.label.confidentiality, anchor)?;
    Some(Witness {
        arena: key.clone(),
        actor: actor.entity_id.clone(),
        event: turn.observation?,
        at: turn.unix_ts,
    })
}

fn compatible(a: &Witness, b: &Witness) -> bool {
    a.arena != b.arena && a.actor != b.actor && a.event != b.event
}

#[derive(Default, Debug, PartialEq, Eq)]
pub(super) struct Sources(Vec<Option<Witness>>);

impl Sources {
    pub fn select(turns: &[ElsewhereTurn]) -> Self {
        let rows: Vec<_> = turns.iter().map(|turn| turn.witness.clone()).collect();
        let mut eligible = vec![None; rows.len()];
        for (i, a) in rows.iter().enumerate() {
            if let Some(a) = a {
                for (j, b) in rows.iter().enumerate().skip(i + 1) {
                    if let Some(b) = b.as_ref().filter(|b| compatible(a, b)) {
                        eligible[i] = Some(a.clone());
                        eligible[j] = Some(b.clone());
                    }
                }
            }
        }
        Self(eligible)
    }

    pub fn annotate(&self, row: usize, record: &mut Value, context: &PromptContext<'_>) {
        let Some(Some(a)) = self.0.get(row) else {
            return;
        };
        record["ref"] = json!(row + 1);
        // Local names save tokens and reveal neither durable IDs nor profile keys.
        if a.actor.as_ref().starts_with("obs:") {
            let first = self
                .0
                .iter()
                .position(|w| {
                    w.as_ref()
                        .is_some_and(|w| w.actor == a.actor && w.arena == a.arena)
                })
                .unwrap_or(row);
            record["speaker"] = json!(format!("来者{}", first + 1));
        }
        for (i, b) in self.0.iter().take(row).enumerate() {
            let Some(b) = b.as_ref().filter(|b| compatible(a, b)) else {
                continue;
            };
            let reading = match context.mind.agency.identity_signals(
                a,
                b,
                &context.label.confidentiality,
                context.unix_now,
            ) {
                (false, false) => continue,
                (true, false) => "曾疑为同一人",
                (false, true) => "曾有不同人的线索",
                (true, true) => "身份线索冲突",
            };
            record["prior"] = json!({"ref":i+1,"impression":reading});
            break;
        }
    }

    pub fn available(&self) -> bool {
        self.0.iter().any(Option::is_some)
    }

    pub fn schema(&self, schema: &Value) -> Option<Value> {
        let ids: Vec<_> = self
            .0
            .iter()
            .enumerate()
            .filter_map(|(i, w)| w.as_ref().map(|_| i + 1))
            .collect();
        if ids.len() < 2 {
            return None;
        }
        let mut result = schema.clone();
        result["properties"]["identity"] = json!({
            "type":"object","additionalProperties":false,"required":["left","right","same"],
            "properties":{"left":{"enum":ids},"right":{"enum":ids},"same":{"type":"boolean"}}
        });
        Some(result)
    }

    pub fn resolve(&self, response: &Value) -> Option<IdentityEvidence> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Claim {
            left: usize,
            right: usize,
            same: bool,
        }
        let claim = Claim::deserialize(response.get("identity")?).ok()?;
        let left = self.0.get(claim.left.checked_sub(1)?)?.as_ref()?;
        let right = self.0.get(claim.right.checked_sub(1)?)?.as_ref()?;
        compatible(left, right).then(|| IdentityEvidence {
            pair: [left.clone(), right.clone()],
            same: claim.same,
        })
    }
}

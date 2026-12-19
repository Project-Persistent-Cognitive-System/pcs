//! Conservative offline fallback. Native Jev requests use the shared model router.

use pcs_core::{
    error::PcsError,
    future::BoxFuture,
    ports::JudgePort,
    schema::{Gear, JudgeInput, JudgeVerdict, ModelTaskRole, QoSClass},
    security::IntegrityLevel,
};

#[derive(Default)]
pub struct FallbackFastJudgeDriver;

impl JudgePort for FallbackFastJudgeDriver {
    fn evaluate<'a>(
        &'a self,
        _task: ModelTaskRole,
        input: &'a JudgeInput<'a>,
        _qos: QoSClass,
    ) -> BoxFuture<'a, Result<JudgeVerdict, PcsError>> {
        Box::pin(async move {
            if input.media_refs().next().is_some() {
                return Err(PcsError::Inference {
                    message: "offline judge cannot consume media".into(),
                    retriable: false,
                });
            }
            let salience = input
                .percepts
                .iter()
                .filter(|p| !p.content.trim().is_empty())
                .map(|p| match p.label.integrity {
                    IntegrityLevel::PrincipalVerified => 1.0,
                    IntegrityLevel::TrustedPeer => 0.6,
                    IntegrityLevel::UntrustedExternal => {
                        let text = p.content.trim();
                        if text.contains(['?', '？']) || text.chars().take(12).count() == 12 {
                            0.62
                        } else {
                            0.52
                        }
                    }
                })
                .fold(0.0_f64, f64::max);
            Ok(JudgeVerdict {
                reception: None,
                affect_impulse: 0,
                salience,
                gear: if salience == 0.0 {
                    Gear::Gear0
                } else {
                    Gear::Gear2
                },
                gear_confidence: 0.0,
                needs_deep_recall: false,
                preferred_action_id: None,
                action_confidence: 0.0,
            })
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pcs_core::{
        clock::{MonoMs, UnixMs},
        schema::{PerceptOriginClass, PersonaManifest, StampedPercept},
        security::{ConfidentialityScope, SecurityLabel},
    };

    #[tokio::test]
    async fn fallback_external_text_uses_higher_salience_for_questions_and_long_inputs(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let persona: PersonaManifest =
            toml::from_str(include_str!("../../../config/personas/default.toml"))?;
        for (content, expected_salience, gear) in [
            (" \t ", 0.0, Gear::Gear0),
            ("你好", 0.52, Gear::Gear2),
            ("一二三四五六七八九十甲", 0.52, Gear::Gear2),
            ("一二三四五六七八九十甲乙", 0.62, Gear::Gear2),
            ("你好？", 0.62, Gear::Gear2),
            ("hello?", 0.62, Gear::Gear2),
        ] {
            let percepts = [StampedPercept {
                observation_kind: Default::default(),
                attachments: Vec::new(),
                percept_id: Default::default(),
                arena_key: "public".into(),
                arena_seq: 1,
                sender_anchor: None,
                origin_class: PerceptOriginClass::External,
                label: SecurityLabel {
                    integrity: IntegrityLevel::UntrustedExternal,
                    confidentiality: ConfidentialityScope::Public,
                },
                content: content.into(),
                mono_ts: MonoMs(0),
                unix_ts: UnixMs(0),
            }];
            let input = JudgeInput {
                assess_reception: true,
                persona: &persona,
                frozen_turns: &[],
                percepts: &percepts,
                actions: &[],
            };
            let result = FallbackFastJudgeDriver
                .evaluate(ModelTaskRole::AttentionJudge, &input, QoSClass::Background)
                .await?;
            assert_eq!(result.salience, expected_salience, "{content:?}");
            assert_eq!(result.reception, None);
            assert_eq!(result.gear, gear);
        }
        Ok(())
    }
}

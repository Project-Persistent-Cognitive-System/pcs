//! Read-only shared cognitive services.

pub mod compiler;
pub mod hub;
mod identity;
pub mod projection;

pub use compiler::{CompiledPrompt, ContextCompiler, PromptContext};
pub use hub::CorticalHub;

/// Private payload for the core port's string instruction on the review route.
#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ReviewRequest {
    pub query: Option<String>,
    pub instruction: String,
}

#[cfg(test)]
pub(crate) mod tests {
    use std::{collections::BTreeMap, sync::Arc};

    use pcs_core::{
        clock::{MonoMs, UnixMs},
        schema::{
            ArenaContextSnapshot, ExecutionState, RuntimeSnapshot, SeedLoreFile, TurnEntry,
            TurnRole,
        },
        security::{ArenaKey, ConfidentialityScope, IntegrityLevel, SecurityLabel},
        state::{create_state_slot, StateWriter, WorldState},
    };
    use serde_json::json;

    use super::{ContextCompiler, PromptContext};
    use crate::mind::MindModule;

    pub(crate) fn runtime_snapshot() -> Result<RuntimeSnapshot, serde_json::Error> {
        let tier = json!({"endpoint":"","model":"offline","api_key_env":""});
        let drives = json!({"energy":0.5,"certainty":0.5,"competence":0.5,"affiliation":0.5});
        Ok(RuntimeSnapshot {
            config: serde_json::from_value(json!({
                "schema_version":"0.4","active_persona":"persona.toml","seed_lore_file":"seeds.toml",
                "sqlite_path":"test.sqlite3","config_debounce_ms":100,
                "control_plane":{"enabled":false,"bind_addr":"127.0.0.1:8787","auth_token_env":"","allow_unauthenticated_local_control":false},
                "qos":{"max_concurrent_requests":1,"realtime_reserved_slots":1,"preempt_wait_ms":80},
                "system_one":{"provider":"mock","endpoint":"","api_key_env":"","model":"offline","confidence_low":0.35,"confidence_high":0.8},
                "system_two":{"tiers":{"deliberative":tier,"expressive":tier,"fast_utility":tier}},
                "embedding":{"provider":"mock","endpoint":"","api_key_env":"","model":"offline","dimension":2}
            }))?,
            persona: serde_json::from_value(json!({
                "persona_id":"test","display_name":"test","identity_summary":"static persona",
                "core_values":[],"speaking_style":"direct","dialogue_examples":[],
                "dynamics_prior":{
                    "eps_min":0.02,"eps_max":0.98,"gamma_0":0.35,"alpha_cbf":0.05,"dmn_idle_threshold_ms":180000,
                    "metabolic_token_cost_scale":0.00002,"external_metabolic_cap_per_min":0.08,"external_energy_floor":0.30,
                    "stress_sensitivity":0.40,"setpoints":drives,"recovery_rates":drives
                }
            }))?,
            seeds: SeedLoreFile::default(),
        })
    }

    pub(crate) fn world() -> Result<(WorldState, StateWriter<ExecutionState>), serde_json::Error> {
        let config = runtime_snapshot()?;
        let mind = MindModule::initial_state(&config.persona.dynamics_prior, MonoMs(0));
        let (config, _) = create_state_slot(config);
        let (mind, _) = create_state_slot(mind);
        let (contexts, _) = create_state_slot(BTreeMap::new());
        let (execution, writer) = create_state_slot(ExecutionState::default());
        Ok((
            WorldState {
                config,
                mind,
                contexts,
                execution,
            },
            writer,
        ))
    }

    #[test]
    fn compiler_appends_stable_prefix_and_uses_unaligned_trigger_tail(
    ) -> Result<(), serde_json::Error> {
        let (world, _) = world()?;
        let arena_key = ArenaKey::from("room");
        let label = SecurityLabel {
            confidentiality: ConfidentialityScope::Public,
            integrity: IntegrityLevel::UntrustedExternal,
        };
        let turn = |seq, content: &str| TurnEntry {
            observation_kind: Default::default(),
            observation: None,
            attachments: Vec::new(),
            sender_anchor: None,
            interrupted: false,
            internal: false,
            arena_seq: seq,
            role: TurnRole::User,
            content: content.into(),
            label: label.clone(),
            unix_ts: UnixMs(0),
        };
        let first = turn(1, "original history");
        let second = turn(2, "trigger during lag");
        let third = turn(3, "subsequent trigger");
        let config = world.config.load();
        let mind = world.mind.load();
        let after_first = ArenaContextSnapshot {
            arena_seq: 1,
            frozen_turns: Arc::from([first.clone()]),
            ..Default::default()
        };
        let initial = PromptContext {
            arena_key: &arena_key,
            persona: &config.persona,
            arena: &after_first,
            mind: &mind,
            label: &label,
            recalled: &[],
            activated_entities: &[],
            actions: &[],
            trigger_seq: 2,
            trigger_tail: std::slice::from_ref(&second),
            mono_now: MonoMs(100),
            unix_now: UnixMs(100),
            principal_name: None,
            elsewhere: &[],
        };
        let prior = ContextCompiler::compile_dialogue(&initial, "reply");
        let after_second = ArenaContextSnapshot {
            arena_seq: 2,
            frozen_turns: Arc::from([first, second.clone()]),
            ..Default::default()
        };
        let next = ContextCompiler::compile_executive(
            &PromptContext {
                arena: &after_second,
                trigger_seq: 3,
                trigger_tail: std::slice::from_ref(&third),
                ..initial
            },
            "another action",
        );
        assert_eq!(prior.persona.as_bytes(), next.persona.as_bytes());
        assert!(next
            .frozen_turns
            .as_bytes()
            .starts_with(prior.frozen_turns.as_bytes()));
        assert!(prior.ephemeral_tail.contains("trigger during lag"));
        assert_eq!(next.render().matches("trigger during lag").count(), 1);
        assert!(!next.render().contains("inner-context"));

        // The same indexed window must keep the prefix stable. Neither a
        // hidden trigger nor a future trigger can select an older excerpt.
        let mut rows = vec![json!([
            1,
            "PCS",
            1,
            format!("灯塔线索{}", "甲".repeat(100))
        ])];
        rows.extend((2..=28).map(|i| json!([i, "PCS", i, "云".repeat(40)])));
        let mut summary = turn(1, &json!({"@pcs.excerpts.v1":rows}).to_string());
        summary.role = TurnRole::Summary;
        let indexed = ArenaContextSnapshot {
            arena_seq: 1,
            frozen_turns: Arc::from([summary]),
            ..Default::default()
        };
        let with_query = |trigger: TurnEntry| {
            ContextCompiler::compile_executive(
                &PromptContext {
                    arena: &indexed,
                    trigger_tail: std::slice::from_ref(&trigger),
                    ..initial
                },
                "核对",
            )
        };
        let seen = with_query(turn(2, "灯塔在哪"));
        assert!(seen.ephemeral_tail.contains("灯塔线索"));
        assert!(!seen.render().contains("@pcs.excerpts"));
        let mut hidden = turn(2, "灯塔在哪");
        hidden.label.confidentiality = ConfidentialityScope::PrincipalPrivate;
        for other in [hidden, turn(3, "灯塔在哪"), turn(2, "天气如何")] {
            let unseen = with_query(other);
            assert_eq!(seen.frozen_turns, unseen.frozen_turns);
            assert!(!unseen.render().contains("灯塔线索"));
        }
        Ok(())
    }
    #[test]
    fn principal_sees_labelled_peer_and_guest_evidence_but_not_their_inner_state(
    ) -> Result<(), Box<dyn std::error::Error>> {
        use pcs_core::schema::{RecalledEpisode, TemporalGoal};
        let (world, _) = world()?;
        let arena_key = ArenaKey::from("group");
        let config = world.config.load();
        let mut mind = (*world.mind.load()).clone();
        let principal = SecurityLabel {
            integrity: IntegrityLevel::PrincipalVerified,
            confidentiality: ConfidentialityScope::ArenaScoped("group".into()),
        };
        let peer = SecurityLabel {
            integrity: IntegrityLevel::TrustedPeer,
            ..principal.clone()
        };
        let guest = SecurityLabel {
            integrity: IntegrityLevel::UntrustedExternal,
            confidentiality: ConfidentialityScope::Public,
        };
        let private = SecurityLabel {
            confidentiality: ConfidentialityScope::PrincipalPrivate,
            ..peer.clone()
        };
        mind.temporal_goals = Arc::from([TemporalGoal {
            progress: Default::default(),
            description: "hidden goal".into(),
            origin_label: guest.clone(),
            target_entity_id: None,
            due_unix_ms: None,
        }]);
        let turn = |arena_seq, role, label: &SecurityLabel, text: &str| TurnEntry {
            observation_kind: Default::default(),
            observation: None,
            attachments: Vec::new(),
            arena_seq,
            role,
            label: label.clone(),
            content: text.into(),
            sender_anchor: None,
            interrupted: false,
            internal: false,
            unix_ts: UnixMs(0),
        };
        let arena = ArenaContextSnapshot {
            arena_seq: 4,
            frozen_turns: Arc::from([
                turn(1, TurnRole::User, &peer, "peer history"),
                turn(2, TurnRole::Assistant, &guest, "delivered reply"),
                turn(3, TurnRole::User, &private, "hidden history"),
                turn(4, TurnRole::User, &principal, "same level"),
            ]),
            ..Default::default()
        };
        let recall = |label: &SecurityLabel, text: &str| RecalledEpisode {
            attachments: Vec::new(),
            content: text.into(),
            label: label.clone(),
            episode_id: uuid::Uuid::nil(),
            score: 1.0,
            ppr_score: 0.0,
            created_unix_ms: UnixMs(0),
            valid_from_unix_ms: UnixMs(0),
            source_type: "verified_turn".into(),
            access_count: 1,
            entity_ids: vec![],
            arena_key: None,
            disclosure: Default::default(),
            disclosure_source: Default::default(),
            release: Default::default(),
            released_from: None,
        };
        let context = PromptContext {
            arena_key: &arena_key,
            persona: &config.persona,
            arena: &arena,
            mind: &mind,
            label: &principal,
            activated_entities: &[],
            recalled: &[
                recall(&peer, "peer recall"),
                recall(&guest, "guest recall"),
                recall(&principal, "same recall"),
                recall(&private, "hidden recall"),
            ],
            actions: &[],
            trigger_seq: 5,
            trigger_tail: &[turn(5, TurnRole::User, &guest, "guest tail")],
            mono_now: MonoMs(0),
            unix_now: UnixMs(0),
            principal_name: None,
            elsewhere: &[],
        };
        for prompt in [
            ContextCompiler::compile_dialogue(&context, "reply"),
            ContextCompiler::compile_executive(&context, "plan"),
        ] {
            let rows = prompt
                .frozen_turns
                .lines()
                .map(serde_json::from_str::<serde_json::Value>)
                .collect::<Result<Vec<_>, _>>()?;
            assert_eq!(
                rows,
                [
                    json!({"role":"User","trust":"peer","content":"peer history"}),
                    json!({"role":"Assistant","trust":"untrusted","content":"delivered reply"}),
                    json!({"role":"User","content":"same level"})
                ]
            );
            assert!(prompt
                .frozen_turns
                .ends_with("{\"role\":\"User\",\"content\":\"same level\"}\n"));
            let records = prompt
                .ephemeral_tail
                .lines()
                .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
                .collect::<Vec<_>>();
            for row in [
                json!({"role":"User","trust":"untrusted","content":"guest tail"}),
                json!({"recall":"peer recall","where":"本场域","when":"刚刚","source_integrity":"peer"}),
                json!({"recall":"guest recall","where":"公开场域","when":"刚刚","source_integrity":"untrusted"}),
                json!({"recall":"same recall","where":"本场域","when":"刚刚"}),
            ] {
                assert!(records.contains(&row), "{row}");
            }
            assert!(!prompt.render().contains("hidden"));
        }
        Ok(())
    }

    #[test]
    fn public_prompt_filters_private_observed_names_and_preserves_due_goals_and_relations(
    ) -> Result<(), Box<dyn std::error::Error>> {
        use pcs_core::schema::{
            ActionDescriptor, ActivatedEntity, Entity, EntityFacet, TemporalGoal,
        };
        let (world, _) = world()?;
        let arena_key = ArenaKey::from("room");
        let config = world.config.load();
        let mut mind = (*world.mind.load()).clone();
        let public = SecurityLabel {
            integrity: IntegrityLevel::UntrustedExternal,
            confidentiality: ConfidentialityScope::Public,
        };
        let private = SecurityLabel {
            confidentiality: ConfidentialityScope::PrincipalPrivate,
            ..public.clone()
        };
        mind.root_drives = [0.1, 0.1, 0.2, 0.2].into();
        mind.modulators.arousal = 0.85;
        let mut arena = ArenaContextSnapshot::default();
        let mut known = Entity {
            entity_id: "acct".into(),
            canonical_name: "朋友".into(),
            aliases: vec![],
            hard_anchors: BTreeMap::new(),
            baseline_style: String::new(),
            public_profile: "公开画像".into(),
            scoped_facets: BTreeMap::new(),
        };
        known.scoped_facets.insert(
            ConfidentialityScope::Public,
            EntityFacet {
                trust: 0.7,
                warmth: 0.6,
                facet_summary: "修过灯塔".into(),
                updated_unix_ms: UnixMs(0),
            },
        );
        let hidden = Entity {
            entity_id: "obs:abc".into(),
            canonical_name: "私密身份标记".into(),
            ..known.clone()
        };
        arena
            .entities
            .insert(known.entity_id.clone(), Arc::new(known));
        arena
            .entities
            .insert(hidden.entity_id.clone(), Arc::new(hidden));
        arena.frozen_turns = Arc::from([
            TurnEntry {
                observation_kind: Default::default(),
                observation: None,
                attachments: Vec::new(),
                arena_seq: 1,
                role: TurnRole::User,
                sender_anchor: Some("私密身份标记".into()),
                interrupted: false,
                internal: false,
                content: "私密名字来源".into(),
                label: private.clone(),
                unix_ts: UnixMs(1),
            },
            TurnEntry {
                observation_kind: Default::default(),
                observation: None,
                attachments: Vec::new(),
                arena_seq: 2,
                role: TurnRole::Assistant,
                sender_anchor: Some("a".into()),
                interrupted: true,
                internal: false,
                content: "已播".into(),
                label: public.clone(),
                unix_ts: UnixMs(2),
            },
        ]);
        let hints = vec![
            ActivatedEntity {
                entity_id: "candidate".into(),
                canonical_name: "待核实旧识".into(),
                ppr_score: 0.1
            };
            2
        ];
        let actions = [ActionDescriptor {
            action_id: "tool/secret-schema".into(),
            description: String::new(),
            parameters_schema: json!({}),
            min_integrity: IntegrityLevel::UntrustedExternal,
            track_id: None,
        }];
        let ctx = PromptContext {
            arena_key: &arena_key,
            persona: &config.persona,
            arena: &arena,
            mind: &mind,
            label: &private,
            activated_entities: &hints,
            recalled: &[],
            actions: &actions,
            trigger_seq: 2,
            trigger_tail: &[],
            mono_now: MonoMs(5),
            unix_now: UnixMs(5),
            principal_name: None,
            elsewhere: &[],
        };
        let quiet = ContextCompiler::compile_dialogue(&ctx, "回应").render();
        for text in [
            "非常疲惫",
            "不够确定",
            "经历受阻",
            "安静独处",
            "注意力高度集中",
        ] {
            assert!(quiet.contains(text));
        }
        mind.temporal_goals = Arc::from([TemporalGoal {
            progress: Default::default(),
            description: "到期回信".into(),
            target_entity_id: None,
            origin_label: public.clone(),
            due_unix_ms: Some(UnixMs(3)),
        }]);
        let ctx = PromptContext {
            arena_key: &arena_key,
            persona: &config.persona,
            arena: &arena,
            mind: &mind,
            label: &public,
            activated_entities: &hints,
            recalled: &[],
            actions: &actions,
            trigger_seq: 2,
            trigger_tail: &[],
            mono_now: MonoMs(5),
            unix_now: UnixMs(5),
            principal_name: None,
            elsewhere: &[],
        };
        let spoken = ContextCompiler::compile_dialogue(&ctx, "回应");
        assert_eq!(
            spoken.frozen_turns,
            "{\"role\":\"Assistant\",\"sender\":\"a\",\"interrupted\":true,\"content\":\"已播\"}\n"
        );
        let rendered = spoken.render();
        for forbidden in [
            "私密身份标记",
            "私密名字来源",
            "非常疲惫",
            "tool/secret-schema",
            "arousal",
            "0.85",
        ] {
            assert!(!rendered.contains(forbidden));
        }
        assert!(rendered.contains("已到期的待办需要尽快跟进：到期回信"));
        assert!(rendered.contains("深厚信赖、温和熟稔"));
        assert_eq!(rendered.matches("待核实旧识").count(), 1);
        assert!(ContextCompiler::compile_executive(&ctx, "规划")
            .render()
            .contains("tool/secret-schema"));
        Ok(())
    }
    #[test]
    fn concerns_are_bounded_executive_data_and_cannot_cross_a_scope(
    ) -> Result<(), Box<dyn std::error::Error>> {
        use pcs_core::agency::{Deliberation, Encounter};
        use uuid::Uuid;

        let (world, _) = world()?;
        let mut mind = (*world.mind.load()).clone();
        let mut persona = world.config.load().persona.clone();
        persona.dynamics_prior.motivation = Some(Default::default());
        let label = SecurityLabel {
            confidentiality: ConfidentialityScope::PrincipalPrivate,
            integrity: IntegrityLevel::PrincipalVerified,
        };
        let arena = ArenaKey::from("studio");
        let mut goals = Vec::new();
        for (n, lean) in ["open", "avoid", "approach", "open"]
            .into_iter()
            .enumerate()
        {
            let mut thought = json!({
                "topic":format!("topic-{n}"),"need":"certainty","lean":lean,
                "note":format!("observation-{n}")
            });
            if n == 0 {
                thought["pursue"] = json!("independent-purpose");
                thought["until"] = json!("exit-evidence");
            }
            assert!(Arc::make_mut(&mut mind.agency).consider(
                Encounter {
                    arena: &arena,
                    label: &label,
                    now: UnixMs(100),
                    wave: Uuid::now_v7(),
                    may_initiate: false,
                    acted: false,
                    sender: None
                },
                &Deliberation {
                    reflection: serde_json::from_value(thought)?,
                    observation: Some(Uuid::now_v7())
                },
                &mut goals
            ));
        }
        assert_eq!(goals.len(), 1);
        let id = goals[0].progress.id.to_string();
        mind.temporal_goals = goals.into();
        let context = PromptContext {
            arena_key: &arena,
            persona: &persona,
            arena: &ArenaContextSnapshot::default(),
            mind: &mind,
            label: &label,
            actions: &[],
            activated_entities: &[],
            recalled: &[],
            trigger_tail: &[],
            trigger_seq: 0,
            mono_now: MonoMs(100),
            unix_now: UnixMs(100),
            principal_name: None,
            elsewhere: &[],
        };
        let executive = ContextCompiler::compile_executive(&context, "");
        let tail = &executive.ephemeral_tail;
        assert!(!tail.contains("observation-0"));
        assert_eq!(tail.matches("observation-").count(), 3);
        for signal in ["倾向继续接触", "有些抗拒", "尚未确定"] {
            assert!(tail.contains(signal));
        }
        let protected = [
            "observation-",
            "independent-purpose",
            "exit-evidence",
            id.as_str(),
        ];
        let hidden = |s: &str| protected.iter().all(|term| !s.contains(term));
        assert!(protected.iter().all(|term| tail.contains(term)));
        assert!(hidden(&executive.persona) && hidden(&executive.frozen_turns));
        for prompt in [
            ContextCompiler::compile_dialogue(&context, ""),
            ContextCompiler::compile_selected(&context, "", false),
            ContextCompiler::compile_selected(&context, "", true),
            ContextCompiler::compile_executive(
                &PromptContext {
                    arena_key: &ArenaKey::from("other"),
                    ..context
                },
                "",
            ),
            ContextCompiler::compile_executive(
                &PromptContext {
                    label: &SecurityLabel {
                        integrity: IntegrityLevel::TrustedPeer,
                        ..label.clone()
                    },
                    ..context
                },
                "",
            ),
            ContextCompiler::compile_executive(
                &PromptContext {
                    persona: &world.config.load().persona,
                    ..context
                },
                "",
            ),
        ] {
            assert!(hidden(&prompt.render()));
        }
        Ok(())
    }

    #[test]
    fn compiler_emits_inner_context_on_low_energy_without_traces_and_keeps_overdue_goals(
    ) -> Result<(), Box<dyn std::error::Error>> {
        use pcs_core::schema::TemporalGoal;

        let (world, _) = world()?;
        let arena_key = ArenaKey::from("room");
        let mut mind = (*world.mind.load()).clone();
        mind.root_drives.energy = 0.123456;
        let label = SecurityLabel {
            confidentiality: ConfidentialityScope::PrincipalPrivate,
            integrity: IntegrityLevel::PrincipalVerified,
        };
        let goal = |text: &str, due| TemporalGoal {
            progress: Default::default(),
            description: text.to_owned(),
            due_unix_ms: due,
            origin_label: label.clone(),
            target_entity_id: None,
        };
        mind.temporal_goals = Arc::from([
            goal("回信", Some(UnixMs(99))),
            goal("赴约", Some(UnixMs(101))),
            goal("整理手记", None),
        ]);
        assert!(mind.emotion_traces.is_empty());
        let config = world.config.load();
        let context = PromptContext {
            arena_key: &arena_key,
            persona: &config.persona,
            arena: &ArenaContextSnapshot::default(),
            mind: &mind,
            label: &label,
            actions: &[],
            activated_entities: &[],
            recalled: &[],
            trigger_tail: &[],
            trigger_seq: 0,
            mono_now: MonoMs(100),
            unix_now: UnixMs(100),
            principal_name: None,
            elsewhere: &[],
        };
        let prompt = ContextCompiler::compile_dialogue(&context, "回应").ephemeral_tail;
        for expected in [
            "<inner-context>",
            "精神非常疲惫",
            "已到期的待办需要尽快跟进：回信",
            "记挂着待跟进的事：赴约",
            "记挂着待跟进的事：整理手记",
        ] {
            assert!(prompt.contains(expected), "{expected}");
        }
        assert!(!prompt.contains("0.123456"));
        Ok(())
    }

    #[test]
    fn compiler_dialogue_excludes_action_schemas_and_renders_facet_qualitative_labels(
    ) -> Result<(), Box<dyn std::error::Error>> {
        use pcs_core::schema::{ActionDescriptor, Entity, EntityFacet};

        let (world, _) = world()?;
        let arena_key = ArenaKey::from("room");
        let mut arena = ArenaContextSnapshot::default();
        let profile = "中文画像".repeat(38);
        for (id, text) in [
            ("a", profile.clone()),
            ("b", "超长".repeat(250)),
            ("c", "小传".into()),
        ] {
            let facet = EntityFacet {
                trust: -0.8,
                warmth: 0.9,
                facet_summary: "同好".into(),
                updated_unix_ms: UnixMs(0),
            };
            let entity = Entity {
                entity_id: id.into(),
                canonical_name: id.into(),
                aliases: vec![],
                hard_anchors: BTreeMap::new(),
                baseline_style: String::new(),
                public_profile: text,
                scoped_facets: BTreeMap::from([(ConfidentialityScope::Public, facet)]),
            };
            arena
                .entities
                .insert(entity.entity_id.clone(), Arc::new(entity));
        }
        let action = ActionDescriptor {
            action_id: "tool/notes".into(),
            description: String::new(),
            track_id: None,
            min_integrity: IntegrityLevel::TrustedPeer,
            parameters_schema: json!({"title":"工具 Schema 标记"}),
        };
        let label = SecurityLabel {
            confidentiality: ConfidentialityScope::Public,
            integrity: IntegrityLevel::TrustedPeer,
        };
        let context = PromptContext {
            arena_key: &arena_key,
            persona: &world.config.load().persona,
            mind: &world.mind.load(),
            arena: &arena,
            label: &label,
            actions: &[action],
            activated_entities: &[],
            recalled: &[],
            trigger_tail: &[],
            trigger_seq: 0,
            mono_now: MonoMs(0),
            unix_now: UnixMs(0),
            principal_name: None,
            elsewhere: &[],
        };
        let dialogue = ContextCompiler::compile_dialogue(&context, "回应").ephemeral_tail;
        let (_, after) = dialogue
            .split_once("<memory>\n")
            .ok_or("missing memory block")?;
        let (cards, _) = after
            .split_once("</memory>")
            .ok_or("unterminated memory block")?;
        assert!(cards.len() <= 1024 && cards.len() > 256);
        assert!(cards.contains(&profile) && cards.contains("小传"));
        assert!(cards.contains("需保持戒备、亲近自然") && !cards.contains("超长"));
        for line in cards.lines() {
            serde_json::from_str::<serde_json::Value>(line)?;
        }
        assert!(!dialogue.contains("工具 Schema 标记"));
        assert!(ContextCompiler::compile_executive(&context, "规划")
            .ephemeral_tail
            .contains("工具 Schema 标记"));
        Ok(())
    }

    fn context_turn(
        seq: u64,
        role: TurnRole,
        internal: bool,
        label: &SecurityLabel,
        content: &str,
    ) -> TurnEntry {
        TurnEntry {
            observation_kind: Default::default(),
            observation: None,
            attachments: Vec::new(),
            arena_seq: seq,
            role,
            sender_anchor: None,
            interrupted: false,
            internal,
            content: content.into(),
            label: label.clone(),
            unix_ts: UnixMs(0),
        }
    }

    #[test]
    fn internal_trigger_becomes_an_inner_thought_and_internal_history_disappears(
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (world, _) = world()?;
        let arena_key = ArenaKey::from("room");
        let config = world.config.load();
        let mind = world.mind.load();
        let label = SecurityLabel {
            confidentiality: ConfidentialityScope::PrincipalPrivate,
            integrity: IntegrityLevel::PrincipalVerified,
        };
        let history = [
            context_turn(1, TurnRole::User, false, &label, "hello"),
            context_turn(2, TurnRole::Summary, true, &label, "idle-old"),
            context_turn(3, TurnRole::User, false, &label, "again"),
        ];
        let trigger = context_turn(4, TurnRole::Summary, true, &label, "idle-now");
        let lagging = ArenaContextSnapshot {
            arena_seq: 3,
            frozen_turns: Arc::from(history.clone()),
            ..Default::default()
        };
        let mut appended = history.to_vec();
        appended.push(trigger.clone());
        let aligned = ArenaContextSnapshot {
            arena_seq: 4,
            frozen_turns: Arc::from(appended),
            ..Default::default()
        };
        for arena in [&lagging, &aligned] {
            let context = PromptContext {
                arena_key: &arena_key,
                persona: &config.persona,
                arena,
                mind: &mind,
                label: &label,
                activated_entities: &[],
                recalled: &[],
                actions: &[],
                trigger_seq: 4,
                trigger_tail: std::slice::from_ref(&trigger),
                mono_now: MonoMs(0),
                unix_now: UnixMs(0),
                principal_name: None,
                elsewhere: &[],
            };
            let dialogue = ContextCompiler::compile_dialogue(&context, "回应");
            assert!(dialogue.frozen_turns.contains("again"));
            assert!(!dialogue.render().contains("idle-old"));
            let (inner, observed) = dialogue
                .ephemeral_tail
                .split_once("<observed>\n")
                .ok_or("missing observed")?;
            assert!(inner.contains(&format!(
                "{}idle-now",
                "（这是你自己空闲时的念头，不是对方说的话）"
            )));
            assert!(inner.contains("<inner-context>"));
            assert!(observed.starts_with("</observed>"));
            let executive = ContextCompiler::compile_executive(&context, "规划");
            assert!(!executive.render().contains("idle-old"));
            assert!(!executive.render().contains("不是对方说的话"));
            let (_, observed) = executive
                .ephemeral_tail
                .split_once("<observed>\n")
                .ok_or("missing observed")?;
            assert!(observed.contains("idle-now"));

            let mut persona = config.persona.clone();
            persona.dynamics_prior.motivation = Some(Default::default());
            let personal = PromptContext {
                persona: &persona,
                ..context
            };
            let appraisal = ContextCompiler::compile_plan(
                &personal,
                "adopt?",
                Some(&json!({"properties":{"adopt":{"type":"boolean"}}})),
                None,
            );
            assert!(!appraisal.render().contains("actions"));
            assert!(appraisal.render().contains("adopt?"));
            let plan = ContextCompiler::compile_plan(
                &personal,
                "plan",
                Some(&json!({"properties":{"actions":{"maxItems":0}}})),
                None,
            );
            assert!(plan.render().contains("actions"));
            assert_eq!(
                plan.render(),
                ContextCompiler::compile_executive(&personal, "plan").render()
            );
            for compiled in [
                appraisal,
                plan,
                ContextCompiler::compile_dialogue(&personal, "say"),
                ContextCompiler::compile_selected(&personal, "fill", false),
                ContextCompiler::compile_selected(&personal, "review", true),
            ] {
                assert_eq!(compiled.frozen_turns, executive.frozen_turns);
                let (inner, observed) = compiled
                    .ephemeral_tail
                    .split_once("<observed>\n")
                    .ok_or("missing observed")?;
                assert!(inner.contains("我的内在提示或推测"));
                assert!(inner.contains("idle-now"));
                assert!(!inner.contains("idle-old"));
                assert!(observed.starts_with("</observed>"));
            }

            // Two sources may say the exact same thing. Preserve both once,
            // even if only the first has reached the published snapshot.
            let mixed = [
                trigger.clone(),
                context_turn(5, TurnRole::User, false, &label, "idle-now"),
            ];
            let joint = PromptContext {
                trigger_tail: &mixed,
                trigger_seq: 5,
                ..personal
            };
            let plan = ContextCompiler::compile_executive(&joint, "plan");
            let (inner, observed) = plan
                .ephemeral_tail
                .split_once("<observed>\n")
                .ok_or("missing observed")?;
            let (observed, _) = observed.split_once("</observed>").ok_or("unclosed")?;
            assert_eq!(inner.matches("idle-now").count(), 1);
            assert_eq!(observed.matches("idle-now").count(), 1);
            assert!(observed.contains(r#""role":"Observation""#));
            let mut anchored = mixed.clone();
            anchored[1].sender_anchor = Some("peer:42".into());
            let other = PromptContext {
                trigger_tail: &anchored,
                ..joint
            };
            let attributed = ContextCompiler::compile_executive(&other, "plan");
            assert!(attributed
                .ephemeral_tail
                .contains(r#""role":"对方","sender":"peer:42""#));
            assert_eq!(attributed.frozen_turns, plan.frozen_turns);
            let dialogue = ContextCompiler::compile_dialogue(&other, "say");
            assert!(dialogue
                .ephemeral_tail
                .contains(r#""role":"User","sender":"peer:42""#));
            assert!(!observed.contains("我的内在提示或推测"));
        }
        Ok(())
    }

    #[test]
    fn memory_cards_name_place_time_speakers_and_seal_pointers_in_the_tail(
    ) -> Result<(), Box<dyn std::error::Error>> {
        use pcs_core::schema::{
            ActivatedEntity, Disclosure, Entity, RecallRelease, RecalledEpisode,
        };
        let (world, _) = world()?;
        let arena_key = ArenaKey::from("group");
        let config = world.config.load();
        let mind = world.mind.load();
        let group = ConfidentialityScope::ArenaScoped("group".into());
        let label = SecurityLabel {
            confidentiality: group.clone(),
            integrity: IntegrityLevel::TrustedPeer,
        };
        let peer = Entity {
            entity_id: "ent_peer".into(),
            canonical_name: "阿南".into(),
            aliases: vec![],
            hard_anchors: BTreeMap::from([("qq".into(), "10001".into())]),
            baseline_style: String::new(),
            public_profile: String::new(),
            scoped_facets: BTreeMap::new(),
        };
        let arena = ArenaContextSnapshot {
            entities: BTreeMap::from([(peer.entity_id.clone(), Arc::new(peer))]),
            ..Default::default()
        };
        const MINUTE: i64 = 60_000;
        let now = UnixMs(10 * 24 * 60 * MINUTE);
        let recall = |content: &str,
                      scope: &ConfidentialityScope,
                      release: RecallRelease,
                      from: Option<ConfidentialityScope>,
                      age: i64,
                      entities: &[&str]| RecalledEpisode {
            attachments: Vec::new(),
            content: content.into(),
            label: SecurityLabel {
                confidentiality: scope.clone(),
                integrity: IntegrityLevel::TrustedPeer,
            },
            episode_id: uuid::Uuid::nil(),
            score: 1.0,
            ppr_score: 0.0,
            created_unix_ms: UnixMs(now.0 - age),
            valid_from_unix_ms: UnixMs(now.0 - age),
            source_type: "direct_observed".into(),
            access_count: 1,
            entity_ids: entities.iter().map(|id| (*id).into()).collect(),
            arena_key: None,
            disclosure: Disclosure::Discretionary,
            disclosure_source: Default::default(),
            release,
            released_from: from,
        };
        let other = ConfidentialityScope::ArenaScoped("other".into());
        let private = ConfidentialityScope::PrincipalPrivate;
        let recalled = [
            recall(
                "[user:qq:10001] 说起灯塔\n[user:cli:principal] 我也去\n[user:stranger] 嗯",
                &group,
                RecallRelease::Native,
                None,
                5 * MINUTE,
                &[],
            ),
            recall(
                "我叫小南",
                &group,
                RecallRelease::Shareable,
                Some(private.clone()),
                3 * 60 * MINUTE,
                &[],
            ),
            recall(
                "最近搬家",
                &group,
                RecallRelease::Discretionary,
                Some(other.clone()),
                3 * 24 * 60 * MINUTE,
                &[],
            ),
            recall(
                "",
                &group,
                RecallRelease::Pointer,
                Some(private.clone()),
                MINUTE,
                &["ent_peer", "old_friend", "unknown"],
            ),
            recall("", &group, RecallRelease::Pointer, Some(other), MINUTE, &[]),
            recall(
                "公开消息",
                &ConfidentialityScope::Public,
                RecallRelease::Native,
                None,
                MINUTE,
                &[],
            ),
        ];
        let activated = [ActivatedEntity {
            entity_id: "old_friend".into(),
            canonical_name: "老友".into(),
            ppr_score: 0.2,
        }];
        let context = PromptContext {
            arena_key: &arena_key,
            persona: &config.persona,
            arena: &arena,
            mind: &mind,
            label: &label,
            activated_entities: &activated,
            recalled: &recalled,
            actions: &[],
            trigger_seq: 0,
            trigger_tail: &[],
            mono_now: MonoMs(0),
            unix_now: now,
            principal_name: Some("委托人"),
            elsewhere: &[],
        };
        let guidance = "<memory> 只列出此刻召回到的内容；没有出现的人或事，只说明这里没有召回到，不代表不存在，不要断言“没有这个人”或“从没发生过”。`sealed` 条目表示有一条不便在此透露的记录：不要猜测或复述内容，可以说明这里不方便说。带 `discretion` 的条目来自更私密的场合，除非确有必要且对方可信，不要主动提及。";
        for prompt in [
            ContextCompiler::compile_dialogue(&context, "回应"),
            ContextCompiler::compile_executive(&context, "规划"),
        ] {
            assert!(!prompt.persona.contains("<memory>"));
            assert!(!prompt.frozen_turns.contains("<memory>"));
            let (_, after) = prompt
                .ephemeral_tail
                .split_once("<memory>\n")
                .ok_or("missing memory block")?;
            let (cards, rest) = after.split_once("</memory>").ok_or("unterminated memory")?;
            // Entity profile and hint cards precede the recalled episodes.
            let cards = cards
                .lines()
                .map(serde_json::from_str::<serde_json::Value>)
                .collect::<Result<Vec<_>, _>>()?
                .into_iter()
                .filter(|card| card.get("recall").is_some() || card.get("sealed").is_some())
                .collect::<Vec<_>>();
            assert_eq!(
                cards,
                [
                    json!({"recall":"[阿南] 说起灯塔\n[委托人] 我也去\n[user:stranger] 嗯","where":"本场域","when":"5 分钟前"}),
                    json!({"recall":"我叫小南","where":"私聊","when":"3 小时前"}),
                    json!({"recall":"最近搬家","where":"场域 other","when":"3 天前","discretion":"来自更私密的场合：除非对话确实需要且对方可信，不要主动提及"}),
                    json!({"sealed":"关于阿南、老友有一条私聊的记录，内容未获授权在此透露"}),
                    json!({"sealed":"关于这个话题有一条场域 other的记录，内容未获授权在此透露"}),
                    json!({"recall":"公开消息","where":"公开场域","when":"刚刚"}),
                ]
            );
            let task = rest
                .lines()
                .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
                .find_map(|line| line.get("task").and_then(|t| t.as_str()).map(str::to_owned))
                .ok_or("missing task")?;
            assert!(task.ends_with(guidance), "{task}");
            assert!(!prompt.render().contains("<elsewhere>"));
        }

        let mut persona = config.persona.clone();
        persona.dynamics_prior.motivation = Some(Default::default());
        // Re-reading a quotation must not turn a literal lookalike tag
        // into the verified participant's name.
        let mut quotation = recalled[0].clone();
        quotation.source_type = "self_inferred".into();
        let quoted = PromptContext {
            recalled: std::slice::from_ref(&quotation),
            ..context
        };
        let tail = ContextCompiler::compile_executive(&quoted, "核对").ephemeral_tail;
        assert!(tail.contains("[user:qq:10001] 说起灯塔"));
        assert!(!tail.contains("[阿南] 说起灯塔"));

        let mut forged = recalled[0].clone();
        forged.content = "sealed discretion".into();
        let mut hidden = recalled[3].clone();
        hidden.label.confidentiality = ConfidentialityScope::PrincipalPrivate;
        for (items, sealed, discretion) in [
            (&recalled[..0], false, false),
            (&recalled[..2], false, false),
            (&recalled[2..3], false, true),
            (&recalled[3..5], true, false),
            (&recalled[..], true, true),
            (&[forged, hidden][..], false, false),
        ] {
            let view = PromptContext {
                persona: &persona,
                recalled: items,
                ..context
            };
            for prompt in [
                ContextCompiler::compile_dialogue(&view, "say"),
                ContextCompiler::compile_executive(&view, "plan"),
                ContextCompiler::compile_selected(&view, "fill", false),
                ContextCompiler::compile_selected(&view, "review", true),
            ] {
                let tail = &prompt.ephemeral_tail;
                assert!(tail.contains("不代表不存在"));
                assert_eq!(tail.contains("不要猜测或复述内容"), sealed);
                assert_eq!(tail.contains("的条目来自更私密的场合"), discretion);
                assert_eq!(tail.contains(guidance), sealed && discretion);
            }
        }
        Ok(())
    }

    #[test]
    fn elsewhere_block_renders_only_in_principal_private_prompts(
    ) -> Result<(), Box<dyn std::error::Error>> {
        use super::compiler::ElsewhereTurn;
        let (world, _) = world()?;
        let arena_key = ArenaKey::from("private");
        let config = world.config.load();
        let mind = world.mind.load();
        let now = UnixMs(3_600_000);
        let group = ConfidentialityScope::ArenaScoped("group".into());
        let elsewhere = [
            ElsewhereTurn {
                witness: None,
                kind: Default::default(),
                scope: group.clone(),
                role: TurnRole::User,
                speaker: Some("peer:An".into()),
                said: "明天见".into(),
                unix_ts: UnixMs(now.0 - 180_000),
            },
            ElsewhereTurn {
                witness: None,
                kind: Default::default(),
                scope: group,
                role: TurnRole::Assistant,
                speaker: None,
                said: "好的".into(),
                unix_ts: UnixMs(now.0 - 60_000),
            },
            ElsewhereTurn {
                witness: None,
                kind: Default::default(),
                scope: ConfidentialityScope::Public,
                role: TurnRole::User,
                speaker: None,
                said: "有人吗".into(),
                unix_ts: now,
            },
        ];
        let label = SecurityLabel {
            confidentiality: ConfidentialityScope::PrincipalPrivate,
            integrity: IntegrityLevel::PrincipalVerified,
        };
        let scoped_label = SecurityLabel {
            confidentiality: ConfidentialityScope::ArenaScoped("private".into()),
            ..label.clone()
        };
        let context = PromptContext {
            arena_key: &arena_key,
            persona: &config.persona,
            arena: &ArenaContextSnapshot::default(),
            mind: &mind,
            label: &label,
            activated_entities: &[],
            recalled: &[],
            actions: &[],
            trigger_seq: 0,
            trigger_tail: &[],
            mono_now: MonoMs(0),
            unix_now: now,
            principal_name: None,
            elsewhere: &elsewhere,
        };
        let prompt = ContextCompiler::compile_dialogue(&context, "回应");
        assert!(!prompt.frozen_turns.contains("<elsewhere>"));
        let (_, after) = prompt
            .ephemeral_tail
            .split_once("<elsewhere>\n")
            .ok_or("missing elsewhere block")?;
        let (lines, _) = after.split_once("</elsewhere>").ok_or("unterminated")?;
        let lines = lines
            .lines()
            .map(serde_json::from_str::<serde_json::Value>)
            .collect::<Result<Vec<_>, _>>()?;
        assert_eq!(
            lines,
            [
                json!({"where":"场域 group","when":"3 分钟前","speaker":"peer:An","said":"明天见"}),
                json!({"where":"场域 group","when":"刚刚","speaker":"你","said":"好的"}),
                json!({"where":"公开场域","when":"刚刚","speaker":"对方","said":"有人吗"}),
            ]
        );
        let scoped = PromptContext {
            label: &scoped_label,
            ..context
        };
        for prompt in [
            ContextCompiler::compile_dialogue(&scoped, "回应"),
            ContextCompiler::compile_executive(&scoped, "规划"),
        ] {
            assert!(!prompt.render().contains("elsewhere"));
            assert!(!prompt.render().contains("明天见"));
        }
        Ok(())
    }
}

#[cfg(test)]
mod phase_probe {
    use super::*;
    use pcs_core::{
        bus::ControlEvent,
        schema::{ConsciousWave, Gear, PerceptOriginClass, TurnEntry, TurnRole},
        security::{create_arena_registry, IntegrityLevel},
        state::create_state_slot,
    };
    use std::num::NonZeroUsize;
    struct Clock(u64, i64);
    impl TimeSource for Clock {
        fn mono_now(&self) -> MonoMs {
            MonoMs(self.0)
        }
        fn unix_now(&self) -> UnixMs {
            UnixMs(self.1)
        }
        fn sleep(&self, _: Duration) -> BoxFuture<'_, ()> {
            Box::pin(async {})
        }
    }

    #[test]
    fn daily_phase_contrasts() -> Result<(), Box<dyn std::error::Error>> {
        for hour in [7, 19] {
            for (kind, amp, deficit, fatigue, age, expected) in [
                ("none", 0.3, 0., 0., 180000, false),
                ("optional", 0.3, 0.08, 0., 180000, hour == 7),
                ("optional_no_rhythm", 0., 0.08, 0., 180000, true),
                ("optional_strong", 0.3, 0.12, 0., 180000, true),
                ("fresh_tired", 0.3, 0., 0.4, 180000, hour == 7),
                ("due_tired", 0.3, 0., 0.4, 180000, true),
                ("before_due_considered", 0.3, 0., 0.4, 180000, false),
                ("due_early_idle", 0.3, 0., 0.4, 179999, false),
                ("due_public", 0.3, 0., 0.4, 180000, false),
            ] {
                let wall = hour * 3600000;
                let (reg, verifier) = create_arena_registry();
                let scope = if kind == "due_public" {
                    ConfidentialityScope::Public
                } else {
                    ConfidentialityScope::PrincipalPrivate
                };
                let cap = reg.mint_or_rotate("m1e".into(), scope.clone())?;
                let label = SecurityLabel {
                    integrity: IntegrityLevel::PrincipalVerified,
                    confidentiality: scope,
                };
                let mut p = super::closed_prior();
                p.motivation.as_mut().ok_or("config")?.rhythm_amplitude = amp;
                let (reader, writer) = create_state_slot(MindModule::initial_state(&p, MonoMs(0)));
                let mut mind = MindModule::new(reader.clone(), writer, p);
                let router = PerceptRouter::new(verifier, NonZeroUsize::MIN, |_| {});
                mind.observe(&cap, &label, MonoMs(0));
                mind.advance(
                    MonoMs(age),
                    [-fatigue, 0., 0., -deficit],
                    MetabolicUsage::default(),
                );
                if kind.starts_with("due")
                    || kind == "fresh_tired"
                    || kind == "before_due_considered"
                {
                    let mut goal = TemporalGoal {
                        description: "m1e".into(),
                        target_entity_id: None,
                        origin_label: label.clone(),
                        due_unix_ms: match kind {
                            "fresh_tired" => None,
                            "before_due_considered" => Some(UnixMs(wall + 1)),
                            _ => Some(UnixMs(wall)),
                        },
                        progress: pcs_core::schema::GoalProgress {
                            arena: Some(cap.key().clone()),
                            ..Default::default()
                        },
                    };
                    goal.initialize(UnixMs(wall - 180000));
                    if kind != "fresh_tired" {
                        goal.progress.considered = goal.progress.revision;
                    }
                    mind.set_affective_context(Arc::from([]), vec![goal].into());
                }
                let fired = mind.poll_idle(&router, &Clock(age, wall))?;
                let state = reader.load();
                let goal = state.temporal_goals.first().map(|g| {
                    (
                        g.progress.due_seen,
                        g.progress.revision,
                        g.progress.considered,
                    )
                });
                let gap = (state.root_drives.affiliation - 0.55).powi(2)
                    + (state.root_drives.certainty - 0.65).powi(2);
                println!("M1E hour={} kind={} amp={:.1} G={:.7} E={:.3} age={} fired={} due_rev_considered={:?}", (hour+8)%24,kind,amp,gap,state.root_drives.energy,age,fired,goal);
                assert_eq!(fired, expected, "{hour} {kind}");
                // Routing reserves the cue. Only a matching conscious broadcast
                // can commit review. Do not infer thought from delivery.
                if kind.starts_with("due") {
                    assert_eq!(goal, Some((true, 2, 1)));
                } else if kind == "fresh_tired" {
                    assert_eq!(goal, Some((false, 1, 0)));
                }
                if kind == "due_early_idle" {
                    assert!(router.drain_attention(cap.key()).is_empty());
                    assert!(mind.poll_idle(&router, &Clock(180000, wall + 1))?);
                }
                let mut frames = router.drain_attention(cap.key());
                let routed = fired || kind == "due_early_idle";
                assert_eq!(frames.len(), usize::from(routed));
                if let Some(frame) = frames.pop() {
                    let p = &frame.latest;
                    assert_eq!(frame.arena_cap, cap);
                    assert_eq!(p.label, label);
                    assert!(matches!(p.origin_class, PerceptOriginClass::InternalDmn));
                    assert!(!mind.poll_idle(&router, &Clock(p.mono_ts.0, p.unix_ts.0))?);
                    let event = ControlEvent::ConsciousBroadcast(ConsciousWave {
                        identity: None,
                        wave_id: uuid::Uuid::now_v7(),
                        arena_cap: frame.arena_cap,
                        effective_label: p.label.clone(),
                        gear: Gear::Gear2,
                        needs_deep_recall: false,
                        trigger_seq: p.arena_seq,
                        trigger_tail: Arc::from([TurnEntry {
                            observation_kind: Default::default(),
                            observation: None,
                            attachments: p.attachments.clone(),
                            arena_seq: p.arena_seq,
                            role: TurnRole::Summary,
                            sender_anchor: p.sender_anchor.clone(),
                            interrupted: false,
                            internal: true,
                            content: p.content.clone(),
                            label: p.label.clone(),
                            unix_ts: p.unix_ts,
                        }]),
                        actions: vec![],
                        deliberation: None,
                        mono_ts: p.mono_ts,
                    });
                    mind.handle_control(&event, p.mono_ts);
                    assert!(!mind.pending_dmn.contains_key(cap.key()));
                    if let Some((due, revision, _)) = goal {
                        let after = reader.load();
                        let g = &after.temporal_goals[0].progress;
                        assert_eq!((g.due_seen, g.revision, g.considered), (due, revision, revision));
                        println!("M1E-REVIEW hour={} kind={kind} considered={revision}", (hour+8)%24);
                    }
                }
            }
        }
        Ok(())
    }
}

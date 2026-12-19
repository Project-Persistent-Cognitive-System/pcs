//! Counterfactuals at the signed-wave boundary. These tests do not exercise a model.
use super::*;
use pcs_core::{
    agency::{Deliberation, Inclination, Need, Reflection, Release},
    schema::{ConsciousWave, Gear, TurnEntry, TurnRole},
};

struct Time(u64, UnixMs);
impl TimeSource for Time {
    fn mono_now(&self) -> MonoMs {
        MonoMs(self.0)
    }
    fn unix_now(&self) -> UnixMs {
        self.1
    }
    fn sleep(&self, duration: Duration) -> BoxFuture<'_, ()> {
        Box::pin(tokio::time::sleep(duration))
    }
}

fn thought(topic: &str, lean: Inclination) -> Reflection {
    Reflection {
        topic: topic.into(),
        note: "An open question".into(),
        need: Need::Certainty,
        lean,
        pursue: None,
        until: None,
        revisit_seconds: None,
        release: None,
    }
}

fn sign(
    cap: &ArenaCap,
    label: &SecurityLabel,
    clock: &Time,
    seq: u64,
    observation: Option<Uuid>,
    reflection: Option<Reflection>,
) -> ConsciousWave {
    let internal = observation.is_none();
    ConsciousWave {
        identity: None,
        deliberation: reflection.map(|reflection| Deliberation {
            reflection,
            observation,
        }),
        wave_id: Uuid::now_v7(),
        arena_cap: cap.clone(),
        effective_label: label.clone(),
        gear: Gear::Gear2,
        needs_deep_recall: false,
        trigger_seq: seq,
        trigger_tail: Arc::from([TurnEntry {
            observation_kind: Default::default(),
            observation: None,
            attachments: Vec::new(),
            arena_seq: seq,
            role: if internal {
                TurnRole::Summary
            } else {
                TurnRole::User
            },
            sender_anchor: None,
            interrupted: false,
            internal,
            content: "observation".into(),
            label: label.clone(),
            unix_ts: clock.1,
        }]),
        actions: vec![],
        mono_ts: clock.mono_now(),
    }
}

fn fresh(
    clock: &Time,
    cap: &ArenaCap,
    label: &SecurityLabel,
    restore: Option<&MindCheckpoint>,
) -> MindModule {
    let prior = closed_prior();
    let state = restore.map_or_else(
        || MindModule::initial_state(&prior, clock.mono_now()),
        |cp| MindModule::restore_from_checkpoint(cp, clock.1, clock.mono_now(), &prior),
    );
    let (read, write) = create_state_slot(state);
    let mut mind = MindModule::new(read, write, prior);
    mind.wall = clock.1;
    mind.register_arena_source(cap, label, clock.mono_now());
    mind
}

#[test]
fn an_interpretation_is_not_an_immediate_reason_to_infer_again(
) -> Result<(), Box<dyn std::error::Error>> {
    let (reg, verify) = create_arena_registry();
    let cap = reg.mint_or_rotate("studio".into(), ConfidentialityScope::PrincipalPrivate)?;
    let label = idle_label(&cap);
    let router = PerceptRouter::new(verify, NonZeroUsize::MIN, |_| {});
    let clock = Time(0, UnixMs(0));
    let mut mind = fresh(&clock, &cap, &label, None);
    mind.review(&sign(
        &cap,
        &label,
        &clock,
        1,
        Some(Uuid::now_v7()),
        Some(thought("contrast", Inclination::Approach)),
    ));
    for seconds in [180, 360, 900, 1800] {
        assert!(!mind.poll_idle(
            &router,
            &Time(seconds * 1000, UnixMs(seconds as i64 * 1000))
        )?);
    }
    assert!(mind.poll_idle(&router, &Time(14_400_000, UnixMs(14_400_000)))?);
    assert!(matches!(mind.pending_dmn[cap.key()].cue, Cue::Concern(..)));
    Ok(())
}

#[test]
fn receipts_distinguish_an_opportunity_a_choice_and_an_applied_result(
) -> Result<(), Box<dyn std::error::Error>> {
    let (reg, verify) = create_arena_registry();
    let cap = reg.mint_or_rotate("studio".into(), ConfidentialityScope::PrincipalPrivate)?;
    let label = idle_label(&cap);
    for outcome in [
        "absent",
        "decline",
        "adopt",
        "stale",
        "late",
        "wrong_topic",
        "settled",
    ] {
        let router = PerceptRouter::new(verify.clone(), NonZeroUsize::MIN, |_| {});
        let start = Time(0, UnixMs(0));
        let later = Time(14_400_000, UnixMs(14_400_000));
        let mut mind = fresh(&start, &cap, &label, None);
        let mut stream = router.telemetry().subscribe();
        mind.telemetry = Some(router.telemetry().clone());
        let mut take = || -> Result<Decision, Box<dyn std::error::Error>> {
            loop {
                if let TelemetryEvent::AgencyDecision(d) = stream.try_recv()?.as_ref() {
                    return Ok(d.clone());
                }
            }
        };
        let original = thought("private topic", Inclination::Approach);
        mind.review(&sign(
            &cap,
            &label,
            &start,
            1,
            Some(Uuid::now_v7()),
            Some(original.clone()),
        ));
        let recorded = take()?;
        assert_eq!(recorded.disposition, Disposition::Recorded);
        mind.wall = later.1;
        assert!(mind.poll_idle(&router, &later)?);
        let offer = take()?;
        assert_eq!(offer.disposition, Disposition::Offered);
        assert_eq!(offer.concern_id, recorded.concern_id);
        assert!(offer.wave_id.is_none());
        let scores = offer.competition.ok_or("missing competition")?;
        assert!(scores.candidates > 0 && scores.value > 0. && scores.value >= scores.alternative);
        assert_eq!(mind.reader.load().agency.concerns[0].reviewed, 0);
        if outcome == "stale" {
            mind.review(&sign(
                &cap,
                &label,
                &later,
                2,
                Some(Uuid::now_v7()),
                Some(original.clone()),
            ));
            assert_eq!(take()?.concern_revision, Some(2));
        }
        let mut answer = original;
        answer.note = "private judgment".into();
        if outcome == "late" {
            mind.external(&cap, &label, later.mono_now());
        }
        if outcome == "settled" {
            let mut state = (*mind.reader.load()).clone();
            assert!(Arc::make_mut(&mut state.agency).settle(
                cap.key(),
                &label,
                mind.pending_dmn[cap.key()].cue
            ));
            mind.writer.publish(state);
        }
        if outcome == "wrong_topic" {
            answer.topic = "different".into();
            mind.review(&sign(
                &cap,
                &label,
                &later,
                2,
                Some(Uuid::now_v7()),
                Some(answer.clone()),
            ));
            assert_ne!(take()?.concern_id, offer.concern_id);
        }
        if matches!(outcome, "adopt" | "late" | "stale" | "wrong_topic") {
            answer.pursue = Some("check for a difference".into());
            answer.until = Some("a difference is measured".into());
        }
        let wave = sign(
            &cap,
            &label,
            &later,
            offer.trigger_seq,
            None,
            (outcome != "absent").then_some(answer),
        );
        mind.review(&wave);
        let receipt = take()?;
        assert_eq!(receipt.wave_id, Some(wave.wave_id));
        assert_eq!(receipt.concern_id, offer.concern_id);
        assert_eq!(receipt.concern_revision, Some(1));
        assert_eq!(
            receipt.proposed,
            matches!(outcome, "adopt" | "late" | "stale" | "wrong_topic")
        );
        assert_eq!(
            receipt.reflection_recorded,
            matches!(outcome, "adopt" | "decline")
        );
        assert!(!serde_json::to_string(&receipt)?.contains("private"));
        let after = mind.reader.load();
        assert_eq!(after.agency.concerns[0].note, "An open question");
        assert_eq!(after.temporal_goals.len(), usize::from(outcome == "adopt"));
        assert_eq!(
            receipt.disposition,
            match outcome {
                "adopt" => Disposition::Adopted,
                "decline" => Disposition::Declined,
                "stale" | "late" | "settled" => Disposition::Stale,
                "wrong_topic" => Disposition::Unapplied,
                _ => Disposition::NoDecision,
            }
        );
        if outcome == "adopt" {
            let p = &after.temporal_goals[0].progress;
            assert_eq!(
                (receipt.goal_id, receipt.goal_revision),
                (Some(p.id), Some(p.revision))
            );
            let evidence = GoalEvidence {
                goal: p.id,
                revision: p.revision,
                id: Uuid::now_v7(),
                task_id: None,
                arena: cap.key().clone(),
                label: label.clone(),
                at: later.1,
                result: GoalChange::Fulfilled,
            };
            assert!(mind.learn(&evidence, later.mono_now()));
            assert!(!mind.learn(&evidence, later.mono_now()));
            assert!(
                matches!(stream.try_recv()?.as_ref(), TelemetryEvent::GoalEvidenceApplied {
                evidence_id, goal_id, status:GoalStatus::Completed, task_id:None, ..
            } if *goal_id == p.id && *evidence_id == evidence.id)
            );
            assert!(stream.try_recv().is_err());
        }
    }
    Ok(())
}

#[test]
fn a_deferred_contact_does_not_suppress_unrelated_interests(
) -> Result<(), Box<dyn std::error::Error>> {
    use pcs_core::{
        feedback::{Assessment, EvidenceSource, Prediction},
        schema::Reception,
    };
    let (reg, _) = create_arena_registry();
    let cap = reg.mint_or_rotate("studio".into(), ConfidentialityScope::PrincipalPrivate)?;
    let label = SecurityLabel {
        integrity: IntegrityLevel::TrustedPeer,
        ..idle_label(&cap)
    };
    let start = Time(0, UnixMs(0));
    let later = UnixMs(36_000_000);
    let end = UnixMs(later.0 + 1_000);
    for (need, sender, suppressed) in [
        (Need::Affiliation, "same", true),
        (Need::Affiliation, "other", false),
        (Need::Competence, "same", false),
    ] {
        let mut mind = fresh(&start, &cap, &label, None);
        let mut interest = thought("studio", Inclination::Approach);
        interest.need = need;
        let mut wave = sign(
            &cap,
            &label,
            &start,
            1,
            Some(Uuid::now_v7()),
            Some(interest),
        );
        Arc::make_mut(&mut wave.trigger_tail)[0].sender_anchor = Some(sender.into());
        mind.review(&wave);
        assert_eq!(
            mind.reader.load().agency.concerns[0].contact.as_deref(),
            (need == Need::Affiliation).then_some(sender)
        );
        let task_id = Uuid::now_v7();
        let mut state = (*mind.reader.load()).clone();
        Arc::make_mut(&mut state.interactions).record(Attempt {
            task_id,
            action: "speak".into(),
            arena: cap.key().clone(),
            label: label.clone(),
            sender: Some("same".into()),
            trigger_seq: 1,
            issued_at: UnixMs(0),
            observed_at: UnixMs(500),
            delivered_segments: 1,
            complete: true,
            prediction: Prediction::default(),
            revision: 0,
            assessment: None,
        });
        mind.writer.publish(state);
        let opportunity = |m: &MindModule, now| {
            m.opportunity(&m.dmn_sources[cap.key()], now)
                .map(|(cue, _)| cue)
        };
        assert!(matches!(opportunity(&mind, later), Some(Cue::Concern(..))));
        assert!(mind.feedback(&Feedback {
            task_id,
            revision: 0,
            arena: cap.key().clone(),
            label: label.clone(),
            sender: "same".into(),
            assessment: Assessment {
                id: Uuid::now_v7(),
                at: UnixMs(1000),
                source: EvidenceSource::Report,
                reception: Some(Reception::Decline),
                defer_until: Some(end)
            }
        }));
        assert_eq!(opportunity(&mind, later).is_none(), suppressed);
        assert!(matches!(opportunity(&mind, end), Some(Cue::Concern(..))));
        let c = &mind.reader.load().agency.concerns[0];
        assert_eq!(c.samples.len(), 1);
        assert!(c.preference(end) > 0.);
    }
    let raw = idle_label(&cap);
    let mut mind = fresh(&start, &cap, &raw, None);
    let mut message = thought("studio", Inclination::Approach);
    message.need = Need::Affiliation;
    let mut wave = sign(&cap, &raw, &start, 1, Some(Uuid::now_v7()), Some(message));
    Arc::make_mut(&mut wave.trigger_tail)[0].sender_anchor = Some("same".into());
    mind.review(&wave);
    assert!(mind.reader.load().agency.concerns[0].contact.is_none());
    Ok(())
}

#[test]
fn stale_review_does_not_consume_or_restart_a_different_intention(
) -> Result<(), Box<dyn std::error::Error>> {
    let (reg, verify) = create_arena_registry();
    let cap = reg.mint_or_rotate("library".into(), ConfidentialityScope::PrincipalPrivate)?;
    let label = idle_label(&cap);
    let router = PerceptRouter::new(verify, NonZeroUsize::MIN, |_| {});
    let mut clock = Time(0, UnixMs(0));
    let mut mind = fresh(&clock, &cap, &label, None);
    let mut intent = thought("echo", Inclination::Approach);
    intent.pursue = Some("distinguish two sources".into());
    intent.until = Some("a counterexample".into());
    mind.review(&sign(
        &cap,
        &label,
        &clock,
        1,
        Some(Uuid::now_v7()),
        Some(intent.clone()),
    ));
    clock = Time(300_000, UnixMs(300_000));
    assert!(mind.poll_idle(&router, &clock)?);
    let seq = mind.pending_dmn[cap.key()].seq;
    let progress = mind.reader.load().temporal_goals[0].progress.clone();
    let mut e = GoalEvidence {
        goal: progress.id,
        id: Uuid::now_v7(),
        revision: 1,
        arena: cap.key().clone(),
        label: label.clone(),
        at: clock.1,
        task_id: None,
        result: GoalChange::Blocked,
    };
    assert!(mind.learn(&e, clock.mono_now()));
    let mut release = thought("echo", Inclination::Avoid);
    release.release = Some(Release {
        goal: progress.id,
        revision: 2,
    });
    mind.review(&sign(&cap, &label, &clock, seq, None, Some(release)));
    assert_eq!(
        mind.reader.load().temporal_goals[0].progress.status,
        GoalStatus::Blocked
    );
    e.id = Uuid::now_v7();
    e.revision = 2;
    e.result = GoalChange::Resume;
    assert!(mind.learn(&e, clock.mono_now()));
    clock = Time(900_000, UnixMs(900_000));
    assert!(mind.poll_idle(&router, &clock)?);
    let active = mind.pending_dmn[cap.key()].seq;
    mind.review(&sign(&cap, &label, &clock, seq, None, None));
    assert_eq!(mind.reader.load().temporal_goals[0].progress.considered, 0);
    intent.topic = "renamed".into();
    mind.review(&sign(&cap, &label, &clock, active, None, Some(intent)));
    let after = mind.reader.load();
    assert_eq!(after.temporal_goals.len(), 1);
    assert_eq!(after.temporal_goals[0].progress.considered, 3);
    assert_eq!(after.agency.concerns[0].samples.len(), 1);
    assert_eq!(after.agency.concerns.len(), 1);
    Ok(())
}

#[test]
fn drive_without_incoming_work_can_adopt_then_release_after_recovery(
) -> Result<(), Box<dyn std::error::Error>> {
    let (reg, verify) = create_arena_registry();
    let cap = reg.mint_or_rotate("studio".into(), ConfidentialityScope::PrincipalPrivate)?;
    let label = idle_label(&cap);
    let router = PerceptRouter::new(verify, NonZeroUsize::MIN, |_| {});
    let mut clock = Time(0, UnixMs(0));
    let mut mind = fresh(&clock, &cap, &label, None);
    clock = Time(43_200_000, UnixMs(43_200_000));
    mind.wall = clock.1;
    mind.advance(clock.mono_now(), [0.; 4], MetabolicUsage::default());
    assert!(mind.poll_idle(&router, &clock)?);
    let pending = &mind.pending_dmn[cap.key()];
    assert!(matches!(pending.cue, Cue::Drive(_)));
    let mut intent = thought("rhythm", Inclination::Approach);
    intent.pursue = Some("derive the pattern".into());
    intent.until = Some("the pattern ceases".into());
    intent.revisit_seconds = Some(600);
    let wave = sign(&cap, &label, &clock, pending.seq, None, Some(intent));
    assert!(mind.handle_control(&ControlEvent::ConsciousBroadcast(wave), clock.mono_now()));
    let saved = mind.checkpoint(clock.mono_now(), clock.1);
    assert_eq!(saved.temporal_goals[0].progress.status, GoalStatus::Waiting);
    assert!(saved.agency.concerns[0].samples.is_empty());
    assert!(mind.issued.is_empty());
    clock = Time(0, UnixMs(43_300_000));
    mind = fresh(&clock, &cap, &label, Some(&saved));
    clock = Time(300_000, UnixMs(43_600_000));
    assert!(!mind.poll_idle(&router, &clock)?);
    clock = Time(600_000, UnixMs(43_900_000));
    mind.wall = clock.1;
    assert!(mind.poll_idle(&router, &clock)?);
    let pending = &mind.pending_dmn[cap.key()];
    let p = &mind.reader.load().temporal_goals[0].progress;
    assert_eq!(pending.cue, Cue::Goal(p.id, p.revision));
    let mut release = thought("rhythm", Inclination::Avoid);
    release.release = Some(Release {
        goal: p.id,
        revision: p.revision,
    });
    let wave = sign(&cap, &label, &clock, pending.seq, None, Some(release));
    mind.handle_control(&ControlEvent::ConsciousBroadcast(wave), clock.mono_now());
    let result = mind.reader.load();
    assert_eq!(
        result.temporal_goals[0].progress.status,
        GoalStatus::Revoked
    );
    assert!(result.agency.concerns[0].samples.is_empty());
    assert!(mind.issued.is_empty());
    Ok(())
}

#[test]
fn only_an_active_relevant_method_can_outweigh_reconsideration(
) -> Result<(), Box<dyn std::error::Error>> {
    use pcs_core::schema::{
        ActionDescriptor, ActivityPhase, ActivityState, ExecutionState, ExpectationStats,
        GoalProgress, RunningTask,
    };

    let (reg, _) = create_arena_registry();
    let cap = reg.mint_or_rotate("studio".into(), ConfidentialityScope::PrincipalPrivate)?;
    let label = idle_label(&cap);
    let wall = UnixMs(7 * 3_600_000);
    let clock = Time(0, wall);
    let (read, mut writer) = create_state_slot(ExecutionState::default());
    let mut mind = fresh(&clock, &cap, &label, None).with_execution(read);
    let mut state = (*mind.reader.load()).clone();
    // Same recovered goal after a setback and a subsequent resume. At peak time,
    // a viable alternative beats the ordinary switching cost by a small margin.
    let id = Uuid::now_v7();
    let proof = Uuid::now_v7();
    let mut goal = TemporalGoal {
        description: "finish measuring".into(),
        origin_label: label.clone(),
        target_entity_id: None,
        due_unix_ms: None,
        progress: GoalProgress {
            id,
            arena: Some(cap.key().clone()),
            revision: 3,
            credits: vec![(Uuid::now_v7(), proof)],
            estimates: vec![ExpectationStats {
                arena: cap.key().clone(),
                action: "measure".into(),
                observations: vec![(proof, false)],
            }],
            ..Default::default()
        },
    };
    goal.initialize(wall);
    state.temporal_goals = Arc::from([goal]);
    state.root_drives.affiliation -= 0.07;
    mind.writer.publish(state);
    let mut execution = ExecutionState::default();
    let actions = ["measure", "other"].map(|name| ActionDescriptor {
        action_id: name.into(),
        description: name.into(),
        parameters_schema: serde_json::json!({}),
        min_integrity: label.integrity,
        track_id: Some(name.into()),
    });
    execution
        .action_space
        .insert(cap.key().clone(), Arc::from(actions));
    let task_id = Uuid::now_v7();
    let opportunity = |m: &MindModule| {
        m.opportunity(&m.dmn_sources[cap.key()], wall)
            .map(|(cue, _)| cue)
    };
    for (action, phase, expected) in [
        ("measure", ActivityPhase::Running, None),
        ("other", ActivityPhase::Running, Some(Cue::Goal(id, 3))),
        ("measure", ActivityPhase::Blocked, Some(Cue::Goal(id, 3))),
        ("measure", ActivityPhase::Yielding, Some(Cue::Goal(id, 3))),
    ] {
        execution.running_tasks.insert(
            task_id,
            RunningTask {
                task_id,
                action_id: action.into(),
                arena_key: cap.key().clone(),
                track_id: Some(action.into()),
                label: label.clone(),
                started_mono_ms: MonoMs(0),
                activity: Some(ActivityState {
                    modulators: None,
                    revision: 1,
                    committed: 1,
                    phase,
                    instruction: "continue".into(),
                    pending: false,
                    trigger_seq: 1,
                }),
            },
        );
        writer.publish(execution.clone());
        assert_eq!(opportunity(&mind), expected, "{action} {phase:?}");
    }
    // An explicit deadline can interrupt even that same useful ongoing method.
    let task = execution.running_tasks.get_mut(&task_id).ok_or("task")?;
    task.activity.as_mut().ok_or("activity")?.phase = ActivityPhase::Running;
    writer.publish(execution);
    let mut state = (*mind.reader.load()).clone();
    Arc::make_mut(&mut state.temporal_goals)[0].due_unix_ms = Some(wall);
    mind.writer.publish(state);
    assert_eq!(opportunity(&mind), Some(Cue::Goal(id, 3)));
    Ok(())
}

#[derive(Clone, Copy, Debug)]
enum Intervention {
    Full,
    NoPreference,
    NoAdoption,
}

#[test]
fn month_of_opportunity_competition() -> Result<(), Box<dyn std::error::Error>> {
    const DAY: u64 = 86_400_000;
    const STEP: u64 = 300_000;
    const START: i64 = 1_800_000_000_000;
    for variant in [
        Intervention::Full,
        Intervention::NoPreference,
        Intervention::NoAdoption,
    ] {
        for swap in [false, true] {
            let (reg, verify) = create_arena_registry();
            let cap =
                reg.mint_or_rotate("studio".into(), ConfidentialityScope::PrincipalPrivate)?;
            let label = idle_label(&cap);
            let router =
                PerceptRouter::new(verify, NonZeroUsize::new(128).ok_or("capacity")?, |_| {});
            let mut clock = Time(0, UnixMs(START));
            let mut mind = fresh(&clock, &cap, &label, None);
            let mut trace = [0usize; 3];
            let mut first_choices = vec![];
            let mut waiting = false;
            let mut late = 0;
            let mut incoming = 0;
            // Identical context and observation times. Exchange only signed appraisals.
            for time in (0..30 * DAY).step_by(STEP as usize) {
                let day = time / DAY;
                let offset = time % DAY;
                clock = Time(
                    time.saturating_sub(if day >= 6 { 6 * DAY } else { 0 }),
                    UnixMs(
                        START + time as i64
                            - if day == 10 && offset < 3_600_000 {
                                3_600_000
                            } else {
                                0
                            },
                    ),
                );
                if day == 6 && offset == 0 {
                    let cp = mind.checkpoint(MonoMs(time), clock.1);
                    mind = fresh(&clock, &cap, &label, Some(&cp));
                }
                mind.wall = clock.1;
                mind.advance(clock.mono_now(), [0.; 4], MetabolicUsage::default());
                if day < 16 && offset == 4 * 3_600_000 {
                    mind.external(&cap, &label, clock.mono_now());
                    for (i, topic) in ["optics", "rhythm"].iter().enumerate() {
                        let lean = if matches!(variant, Intervention::NoPreference) {
                            Inclination::Open
                        } else if (i == 0) ^ swap ^ (day >= 7) {
                            Inclination::Approach
                        } else {
                            Inclination::Avoid
                        };
                        let d = thought(topic, lean);
                        incoming += 1;
                        let w = sign(
                            &cap,
                            &label,
                            &clock,
                            incoming,
                            Some(Uuid::now_v7()),
                            Some(d),
                        );
                        mind.handle_control(
                            &ControlEvent::ConsciousBroadcast(w.clone()),
                            clock.mono_now(),
                        );
                        mind.handle_control(&ControlEvent::ConsciousBroadcast(w), clock.mono_now());
                    }
                    waiting = true;
                }
                if day == 16 && offset == 0 {
                    mind.external(&cap, &label, clock.mono_now());
                    for burst in 0..96 {
                        let item = if burst == 95 {
                            "unseen".into()
                        } else {
                            format!("sparse {}", burst % 4)
                        };
                        incoming += 1;
                        mind.review(&sign(
                            &cap,
                            &label,
                            &clock,
                            incoming,
                            Some(Uuid::now_v7()),
                            Some(thought(&item, Inclination::Open)),
                        ));
                    }
                }
                if !mind.poll_idle(&router, &clock)? {
                    continue;
                }
                let p = &mind.pending_dmn[cap.key()];
                let update = match p.cue {
                    Cue::Concern(id, _) => {
                        trace[0] += 1;
                        let snapshot = mind.reader.load();
                        let c = snapshot
                            .agency
                            .concerns
                            .iter()
                            .find(|c| c.id == id)
                            .ok_or("unknown opportunity")?;
                        if waiting && ["optics", "rhythm"].contains(&c.topic.as_str()) {
                            first_choices.push((day, c.topic.clone()));
                            waiting = false;
                        }
                        if c.topic == "unseen" && !matches!(variant, Intervention::NoAdoption) {
                            let mut intent = thought("unseen", Inclination::Open);
                            intent.pursue = Some("compare the observation tomorrow".into());
                            intent.until = Some("the pattern changes".into());
                            intent.revisit_seconds = Some(86_400);
                            Some(intent)
                        } else {
                            None
                        }
                    }
                    Cue::Goal(..) => {
                        trace[1] += 1;
                        None
                    }
                    Cue::Drive(_) => {
                        trace[2] += 1;
                        None
                    }
                };
                let w = sign(&cap, &label, &clock, p.seq, None, update);
                mind.handle_control(&ControlEvent::ConsciousBroadcast(w), clock.mono_now());
                if day >= 22 {
                    late += 1;
                }
            }
            assert_eq!(first_choices.len(), 16);
            let selected = |day| {
                first_choices
                    .iter()
                    .find(|(d, _)| *d == day)
                    .map(|(_, s)| s.as_str())
            };
            if matches!(variant, Intervention::NoPreference) {
                assert_eq!(selected(6), selected(15));
            } else {
                assert_eq!(selected(6), Some(if swap { "rhythm" } else { "optics" }));
                assert_eq!(selected(15), Some(if swap { "optics" } else { "rhythm" }));
            }
            assert_eq!(late, 0);
            assert_eq!(
                trace[1],
                usize::from(!matches!(variant, Intervention::NoAdoption))
            );
            let count = mind
                .reader
                .load()
                .agency
                .concerns
                .iter()
                .map(|c| c.samples.len())
                .sum::<usize>();
            assert_eq!(count, incoming as usize);
            assert!(mind.issued.is_empty());
            println!(
                "PCS_MONTH {}",
                serde_json::json!({"variant":format!("{variant:?}"),"swap":swap,
                "days":30,"step_ms":STEP,"observations":incoming,"samples":count,"concern":trace[0],
                "goal":trace[1],"drive":trace[2],"late":late,"first":first_choices})
            );
        }
    }
    Ok(())
}

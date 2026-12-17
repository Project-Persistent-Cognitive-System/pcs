use super::*;
use crate::security::{ConfidentialityScope, IntegrityLevel};
use serde_json::json;

fn event<'a>(arena: &'a ArenaKey, label: &'a SecurityLabel, day: i64) -> Encounter<'a> {
    Encounter {
        arena,
        label,
        wave: Uuid::now_v7(),
        now: UnixMs(day * DAY),
        may_initiate: false,
        acted: false,
        sender: Some("known"),
    }
}

fn private() -> SecurityLabel {
    SecurityLabel {
        confidentiality: ConfidentialityScope::PrincipalPrivate,
        integrity: IntegrityLevel::PrincipalVerified,
    }
}

fn proposal(topic: &str, lean: Inclination) -> Deliberation {
    Deliberation {
        observation: Some(Uuid::now_v7()),
        reflection: Reflection {
            topic: topic.into(),
            note: "a hypothesis".into(),
            need: Need::Certainty,
            lean,
            pursue: None,
            until: None,
            revisit_seconds: None,
            release: None,
        },
    }
}

#[test]
fn optional_reflections_cannot_supply_authority_or_incomplete_purposes(
) -> Result<(), serde_json::Error> {
    let base = json!({"topic":"  WAVE  optics  ","note":"  why   now  ","need":"certainty"});
    for extension in [
        json!({"pursue":"seek"}),
        json!({"until":"settled"}),
        json!({"revisit_seconds":60}),
        json!({"pursue":"seek","until":"settled","revisit_seconds":0}),
        json!({"pursue":"seek","until":"settled","revisit_seconds":2_592_001}),
        json!({"lean":"guaranteed"}),
        json!({"note":"\u{7}"}),
        json!({"note":"星".repeat(241)}),
        json!({"topic":" ".repeat(10)}),
        json!({"observation":Uuid::now_v7()}),
        json!({"pursue":"a","until":"b","revisit_seconds":0}),
        json!({"pursue":"a","until":"b","release":{"goal":Uuid::now_v7(),"revision":1}}),
    ] {
        let mut input = base.clone();
        if let (Some(a), Some(b)) = (input.as_object_mut(), extension.as_object()) {
            a.extend(b.clone());
        }
        assert!(serde_json::from_value::<Reflection>(input)
            .ok()
            .and_then(Reflection::checked)
            .is_none());
    }
    let checked = serde_json::from_value::<Reflection>(base)?.checked();
    assert!(checked.is_some_and(|r| r.topic == "wave optics"
        && r.note == "why now"
        && r.lean == Inclination::Open));
    Ok(())
}

#[test]
fn novel_evidence_reverses_preferences_but_recalling_does_not(
) -> Result<(), Box<dyn std::error::Error>> {
    let arena = ArenaKey::from("atelier");
    let other = ArenaKey::from("elsewhere");
    let label = private();
    let mut goals = vec![];
    let mut mind = Agency::default();
    let mut first = proposal("wave optics", Inclination::Approach);
    assert!(mind.consider(event(&arena, &label, 0), &first, &mut goals));
    let original = mind.concerns[0].clone();
    assert!((original.preference(UnixMs(0)) - 1. / 3.).abs() < 1e-10);
    assert!(!original.visible(&other, &label, UnixMs(0)));
    assert_eq!(
        original.preference(UnixMs(-DAY)),
        original.preference(UnixMs(0))
    );
    assert!(original.preference(UnixMs(7 * DAY)) < original.preference(UnixMs(0)));
    assert_eq!(original.preference(UnixMs(30 * DAY)), 0.);
    assert!(!original.visible(&arena, &label, UnixMs(30 * DAY)));
    first.reflection.lean = Inclination::Avoid;
    assert!(!mind.consider(event(&arena, &label, 1), &first, &mut goals));
    assert!(mind.consider(event(&other, &label, 1), &first, &mut goals));
    first.reflection.topic = "renamed".into();
    assert!(!mind.consider(event(&arena, &label, 2), &first, &mut goals));
    first.observation = None;
    assert!(!mind.consider(event(&arena, &label, 2), &first, &mut goals));
    first.reflection.topic = "wave optics".into();
    first.reflection.note = "private reappraisal".into();
    for _ in 0..64 {
        assert!(mind.consider(event(&arena, &label, 2), &first, &mut goals));
    }
    assert_eq!(mind.recent_decisions.len(), 32);
    assert_eq!(mind.recent_decisions[31].note, "private reappraisal");
    let checkpoint = serde_json::to_string(&mind)?;
    assert!(!checkpoint.contains("private reappraisal"));
    let mut restored: Agency = serde_json::from_str(&checkpoint)?;
    assert!(restored.recent_decisions.is_empty());
    let c = &restored.concerns[1];
    assert_eq!(c.note, original.note);
    assert_eq!((c.samples.len(), c.revision, c.updated), (1, 1, UnixMs(0)));
    assert_eq!(
        c.preference(UnixMs(2 * DAY)),
        original.preference(UnixMs(2 * DAY))
    );
    first.reflection.note = "a later external observation".into();
    for day in 3..6 {
        first.observation = Some(Uuid::now_v7());
        assert!(restored.consider(event(&arena, &label, day), &first, &mut goals));
    }
    assert!(restored.concerns[1].preference(UnixMs(6 * DAY)) < 0.);
    assert_eq!(restored.concerns[1].note, "a later external observation");
    assert_eq!(original.samples.len(), 1);
    assert!(goals.is_empty());
    Ok(())
}

#[test]
fn forgetting_a_sample_does_not_let_a_renamed_replay_reverse_a_preference(
) -> Result<(), Box<dyn std::error::Error>> {
    let arena = "atelier".into();
    let label = private();
    let mut agency = Agency::default();
    let mut goals = vec![];
    let mut first = proposal("fabric", Inclination::Approach);
    assert!(agency.consider(event(&arena, &label, 0), &first, &mut goals));
    for _ in 0..SAMPLES {
        let recent = proposal("fabric", Inclination::Avoid);
        assert!(agency.consider(event(&arena, &label, 2), &recent, &mut goals));
    }
    let visible = &agency.concerns[0];
    assert_eq!(visible.samples.len(), SAMPLES);
    assert!(visible
        .samples
        .iter()
        .all(|s| Some(s.id) != first.observation));
    let expected = -(SAMPLES as f64) / (SAMPLES as f64 + 2.);
    assert!((visible.preference(UnixMs(2 * DAY)) - expected).abs() < 1e-10);
    let checkpoint = serde_json::to_vec(&agency)?;
    let mut restored: Agency = serde_json::from_slice(&checkpoint)?;
    first.reflection.topic = "new name".into();
    first.reflection.pursue = Some("start over".into());
    first.reflection.until = Some("test".into());
    assert!(!restored.consider(event(&arena, &label, 3), &first, &mut goals));

    // Neither an older clock nor a second interpretation of the same wave
    // can smuggle an intention into the checkpoint or consume a fresh id.
    let mut fresh = proposal("fabric", Inclination::Approach);
    fresh.reflection.pursue = first.reflection.pursue;
    fresh.reflection.until = first.reflection.until;
    let mut duplicate = event(&arena, &label, 2);
    duplicate.wave = visible.wave;
    assert!(!restored.consider(duplicate, &fresh, &mut goals));
    assert!(!restored.consider(event(&arena, &label, 1), &fresh, &mut goals));
    assert!(goals.is_empty());
    assert_eq!(serde_json::to_vec(&restored)?, checkpoint);
    assert!(restored.consider(event(&arena, &label, 3), &fresh, &mut goals));
    assert_eq!(restored.concerns[0].revision, visible.revision + 1);
    assert_eq!(goals.len(), 1);
    Ok(())
}

#[test]
fn receipt_keeps_the_reviewed_goal_separate_from_another_goal_and_capacity() {
    let arena = "atelier".into();
    let label = private();
    let mut agency = Agency::default();
    let mut goals = Vec::new();
    for i in 0..=ACTIVE {
        let mut plan = proposal(&format!("topic {i}"), Inclination::Open);
        plan.reflection.pursue = Some(format!("intention {i}"));
        plan.reflection.until = Some("measured".into());
        let origin = event(&arena, &label, 0);
        let mut record = Decision::new(&arena, i as u64, None, &goals);
        record.broadcast(origin.wave, 0, Some(&plan));
        assert!(agency.adjudicate(origin, &plan, &mut goals, Some(&mut record)));
        assert!(record.reflection_recorded);
        assert_eq!(record.capacity_limited, i == ACTIVE);
        assert_eq!(
            record.disposition,
            if i == ACTIVE {
                Disposition::Unapplied
            } else {
                Disposition::Adopted
            }
        );
    }
    assert_eq!(goals.len(), ACTIVE);
    let first = goals[0].progress.id;
    let second = goals[1].progress.id;
    let mut proposal = proposal("topic 1", Inclination::Open);
    proposal.observation = None;
    proposal.reflection.pursue = Some("intention 1".into());
    proposal.reflection.until = Some("measured".into());
    let origin = event(&arena, &label, 1);
    let mut record = Decision::new(&arena, 11, Some(Cue::Goal(first, 1)), &goals);
    let source = record.concern_id;
    record.broadcast(origin.wave, 0, Some(&proposal));
    assert!(agency.adjudicate(origin, &proposal, &mut goals, Some(&mut record)));
    assert_eq!((record.goal_id, record.concern_id), (Some(first), source));
    assert_eq!(record.disposition, Disposition::Revisited);
    assert!(record
        .other_goal
        .is_some_and(|other| other.id == second && other.disposition == Disposition::Merged));
    assert_eq!(goals.len(), ACTIVE);
}

#[test]
fn an_independent_result_is_retractable_and_only_a_current_self_aim_can_be_abandoned() {
    let arena = "atelier".into();
    let label = private();
    let mut agency = Agency::default();
    let mut goals = Vec::new();
    let mut plan = proposal("resonance", Inclination::Open);
    plan.reflection.pursue = Some("check the cause".into());
    plan.reflection.until = Some("a conflicting observation".into());
    plan.reflection.revisit_seconds = Some(5);
    assert!(agency.consider(event(&arena, &label, 0), &plan, &mut goals));
    let id = goals[0].progress.id;
    let mut other = label.clone();
    other.integrity = IntegrityLevel::TrustedPeer;
    assert!(!goals[0].visible_in(&arena, &other));
    assert_eq!(goals[0].progress.status, GoalStatus::Waiting);
    assert!(goals[0].refresh(UnixMs(5_000)));
    let mut e = GoalEvidence {
        goal: id,
        id: Uuid::now_v7(),
        revision: 2,
        label: label.clone(),
        arena: arena.clone(),
        at: UnixMs(DAY),
        task_id: None,
        result: GoalChange::Setback,
    };
    let history = Default::default();
    assert!(goals[0].apply(&e, &history, &mut agency));
    assert_eq!(agency.concerns[0].preference(e.at), 0.);
    assert!(agency.concerns[0].prospects(e.at) < 0.5);
    e.result = GoalChange::Retract(e.id);
    e.id = Uuid::now_v7();
    e.revision += 1;
    assert!(goals[0].apply(&e, &history, &mut agency));
    assert_eq!(agency.concerns[0].preference(e.at), 0.);
    assert_eq!(agency.concerns[0].prospects(e.at), 0.5);
    assert!(agency.concerns[0].results.is_empty());
    assert_eq!(goals[0].progress.status, GoalStatus::Active);
    let mut release = proposal("resonance", Inclination::Open);
    release.observation = None;
    release.reflection.release = Some(Release {
        goal: id,
        revision: 3,
    });
    assert!(!agency.consider(event(&arena, &label, 1), &release, &mut goals));
    release.reflection.release = Some(Release {
        goal: id,
        revision: 4,
    });
    let mut external = goals.clone();
    external[0].progress.purpose = None;
    assert!(!agency.consider(event(&arena, &label, 1), &release, &mut external));
    assert!(!agency.consider(event(&arena, &other, 1), &release, &mut goals));
    assert!(agency.consider(event(&arena, &label, 1), &release, &mut goals));
    assert_eq!(goals[0].progress.status, GoalStatus::Revoked);
    assert!(!agency.consider(event(&arena, &label, 1), &release, &mut goals));
    assert_eq!(agency.concerns[0].samples.len(), 1);
}

#[test]
fn dense_inputs_bound_storage_without_evicting_active_aims_or_resetting_the_drive() {
    let arena = "lane".into();
    let label = private();
    let mut agency = Agency::default();
    let mut goals = vec![];
    agency.reserve(&arena, &label, Cue::Drive(3));
    assert!(agency.settle(&arena, &label, Cue::Drive(3)));
    for n in 0..1200 {
        let mut d = proposal(&format!("topic {n}"), Inclination::Approach);
        d.reflection.pursue = Some(format!("try {n}"));
        d.reflection.until = Some("observation".into());
        assert!(agency.consider(event(&arena, &label, 0), &d, &mut goals));
        agency.reserve(&arena, &label, Cue::Goal(Uuid::now_v7(), 1));
        assert!(!agency.eligible(&arena, &label, Cue::Drive(2)));
        assert!(agency.eligible(&arena, &label, Cue::Drive(4)));
    }
    assert_eq!(goals.len(), ACTIVE);
    assert_eq!(agency.concerns.len(), TOPICS);
    assert_eq!(agency.observations[0].ids.len(), TOPICS * SAMPLES);
    assert!(agency.reviews.len() <= TOPICS * 2 + 1);
    for g in &mut goals {
        assert!(g
            .progress
            .purpose
            .as_ref()
            .is_some_and(|p| agency.concerns.iter().any(|c| c.id == p.concern)));
        assert!(g.refresh(UnixMs(HORIZON_MS)));
        assert_eq!(g.progress.status, GoalStatus::Expired);
    }
    agency.reserve(&arena, &label, Cue::Drive(4));
    assert!(!agency.settle(&arena, &label, Cue::Drive(3)));
    assert!(agency.settle(&arena, &label, Cue::Drive(4)));
    assert!(!agency.eligible(&arena, &label, Cue::Drive(3)));
    agency.reset_drive(&arena, &label);
    assert!(agency.eligible(&arena, &label, Cue::Drive(1)));
}

#[test]
fn retaining_recent_terminal_aims_never_evicts_live_ones_or_revives_old_reviews(
) -> Result<(), Box<dyn std::error::Error>> {
    let arena = "lane".into();
    let label = private();
    let mut agency = Agency::default();
    let mut goals = vec![];
    let mut earliest = Uuid::nil();
    let mut expired = Uuid::nil();
    for n in 0..TOPICS + 5 {
        let mut d = proposal(&format!("item {n}"), Inclination::Open);
        d.reflection.pursue = Some(format!("aim {n}"));
        d.reflection.until = Some("end".into());
        assert!(agency.consider(event(&arena, &label, 0), &d, &mut goals));
        let g = goals.last_mut().ok_or("just adopted")?;
        assert_eq!(g.description, format!("aim {n}"));
        if n == 0 {
            earliest = g.progress.id;
        } else {
            if n == 1 {
                expired = g.progress.id;
            }
            assert!(g.refresh(UnixMs(HORIZON_MS)));
        }
    }
    assert_eq!(goals.len(), TOPICS);
    assert!(goals
        .iter()
        .any(|g| g.progress.id == earliest && !g.progress.status.terminal()));
    assert!(goals.iter().all(|g| g.progress.id != expired));
    let c = &agency.concerns[0];
    let cue = Cue::Concern(c.id, c.revision);
    agency.reserve(&arena, &label, cue);
    let d = proposal("item 0", Inclination::Avoid);
    assert!(agency.consider(event(&arena, &label, 1), &d, &mut goals));
    assert!(!agency.settle(&arena, &label, cue));
    let latest = agency.concerns.back().ok_or("updated concern")?;
    assert!(latest.reviewed < latest.revision);
    let next = Cue::Concern(latest.id, latest.revision);
    agency.reserve(&arena, &label, next);
    assert!(agency.settle(&arena, &label, next));
    assert!(!agency.settle(&arena, &label, next));
    assert!(!agency.eligible(&arena, &label, next));
    Ok(())
}

#[test]
fn fulfilling_an_unwelcome_aim_does_not_make_it_pleasant() {
    let arena = "maintenance".into();
    let label = private();
    let mut agency = Agency::default();
    let mut goals = Vec::new();
    let mut task = proposal("housekeeping", Inclination::Avoid);
    task.reflection.pursue = Some("clear the room".into());
    task.reflection.until = Some("the floor is empty".into());
    assert!(agency.consider(event(&arena, &label, 0), &task, &mut goals));
    let mut e = GoalEvidence {
        goal: goals[0].progress.id,
        id: Uuid::now_v7(),
        revision: 1,
        label,
        arena,
        at: UnixMs(0),
        task_id: None,
        result: GoalChange::Fulfilled,
    };
    let initial = agency.concerns[0].preference(e.at);
    assert!(initial < 0.);
    assert!(goals[0].apply(&e, &Default::default(), &mut agency));
    assert!(agency.concerns[0].prospects(e.at) > 0.5);
    assert_eq!(agency.concerns[0].preference(e.at), initial);
    e.result = GoalChange::Retract(e.id);
    e.id = Uuid::now_v7();
    e.revision = 2;
    assert!(goals[0].apply(&e, &Default::default(), &mut agency));
    assert_eq!(agency.concerns[0].prospects(e.at), 0.5);
    assert_eq!(agency.concerns[0].preference(e.at), initial);
}

#[test]
fn adopting_at_dispatch_consumes_only_this_decision_and_never_the_result() {
    let arena = ArenaKey::from("studio");
    let label = private();
    for (acted, later, consumed) in [
        (true, None, true),
        (false, None, false),
        (true, Some(600), false),
    ] {
        let mut a = Agency::default();
        let mut goals = vec![];
        let mut request = proposal("rhythm", Inclination::Approach);
        request.reflection.pursue = Some("compare two recordings".into());
        request.reflection.until = Some("identify the source".into());
        request.reflection.revisit_seconds = later;
        assert!(a.consider(
            Encounter {
                acted,
                ..event(&arena, &label, 1)
            },
            &request,
            &mut goals
        ));
        let g = &mut goals[0];
        assert_eq!(g.progress.revision == g.progress.considered, consumed);
        assert!(g.progress.completion.is_none() && g.progress.credits.is_empty());
        if later.is_some() {
            assert!(!g.refresh(UnixMs(DAY + 599_999)));
            assert!(g.refresh(UnixMs(DAY + 600_000)));
            assert!(g.progress.revision > g.progress.considered);
        }
    }
}

#[test]
fn a_retained_setback_survives_resume_but_can_be_corrected_once_after_restore(
) -> Result<(), Box<dyn std::error::Error>> {
    let arena = "studio".into();
    let label = private();
    let mut agency = Agency::default();
    let mut goals = Vec::new();
    let mut plan = proposal("light", Inclination::Approach);
    plan.reflection.pursue = Some("trace the pattern".into());
    plan.reflection.until = Some("explanation established".into());
    assert!(agency.consider(event(&arena, &label, 0), &plan, &mut goals));
    let history = Default::default();
    let proof = Uuid::now_v7();
    let mut e = GoalEvidence {
        goal: goals[0].progress.id,
        id: proof,
        revision: 1,
        label,
        arena,
        at: UnixMs(1),
        task_id: None,
        result: GoalChange::Setback,
    };
    assert!(goals[0].apply(&e, &history, &mut agency));
    e.result = GoalChange::Resume;
    e.id = Uuid::now_v7();
    e.revision += 1;
    assert!(goals[0].apply(&e, &history, &mut agency));
    assert!(goals[0].progress.credits.is_empty());
    let bytes = serde_json::to_vec(&(&goals[0], &agency))?;
    let (mut g, mut a): (TemporalGoal, Agency) = serde_json::from_slice(&bytes)?;
    assert!(a.concerns[0].prospects(e.at) < 0.5);
    e.result = GoalChange::Retract(proof);
    e.id = Uuid::now_v7();
    assert!(!g.apply(&e, &history, &mut a));
    e.revision += 1;
    let mut other = g.clone();
    other.progress.id = Uuid::now_v7();
    let other_e = GoalEvidence {
        goal: other.progress.id,
        ..e.clone()
    };
    assert!(!other.apply(&other_e, &history, &mut a));
    assert_eq!(a.concerns[0].results.len(), 1);
    assert!(g.apply(&e, &history, &mut a));
    assert_eq!(g.progress.status, GoalStatus::Active);
    assert_eq!(a.concerns[0].prospects(e.at), 0.5);
    e.revision += 1;
    e.id = Uuid::now_v7();
    assert!(!g.apply(&e, &history, &mut a));
    assert_eq!(agency.concerns[0].results.len(), 1);
    Ok(())
}

#[test]
fn outcome_retention_and_correction_are_independent_of_topic_preference(
) -> Result<(), Box<dyn std::error::Error>> {
    let arena = "archive".into();
    let label = private();
    let mut agency = Agency::default();
    let mut goals = Vec::new();
    let mut issued = Vec::new();
    for n in 0..=SAMPLES {
        let mut d = proposal("quiet room", Inclination::Open);
        d.reflection.need = Need::Energy;
        d.reflection.pursue = Some("take a break".into());
        d.reflection.until = Some("sufficiently rested".into());
        assert!(agency.consider(event(&arena, &label, 0), &d, &mut goals));
        let g = goals.last_mut().ok_or("missing new commitment")?;
        let e = GoalEvidence {
            id: Uuid::now_v7(),
            goal: g.progress.id,
            revision: g.progress.revision,
            at: UnixMs(n as i64),
            label: label.clone(),
            arena: arena.clone(),
            task_id: None,
            result: GoalChange::Fulfilled,
        };
        assert!(g.apply(&e, &Default::default(), &mut agency));
        issued.push(e);
    }
    let c = &agency.concerns[0];
    assert_eq!(c.results.len(), SAMPLES);
    assert_eq!(c.results[0].id, issued[1].id);
    assert_eq!(c.preference(UnixMs(90)), 0.);
    let before = c.prospects(UnixMs(90));
    let latest = goals.last_mut().ok_or("missing commitment")?;
    let e = GoalEvidence {
        revision: latest.progress.revision,
        id: Uuid::now_v7(),
        at: UnixMs(90),
        result: GoalChange::Retract(issued[SAMPLES].id),
        ..issued.pop().ok_or("missing evidence")?
    };
    assert!(latest.apply(&e, &Default::default(), &mut agency));
    let revised = &agency.concerns[0];
    assert_eq!(revised.results.len(), SAMPLES - 1);
    assert_eq!(revised.results[0].id, issued[1].id);
    assert_eq!(revised.preference(e.at), 0.);
    assert!(revised.prospects(e.at) < before);
    Ok(())
}

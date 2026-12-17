use super::*;
use crate::{
    clock::MonoMs,
    feedback::Prediction,
    schema::{ActionExecutionReport, ActionId, ToolOutput},
    security::{ConfidentialityScope, IntegrityLevel},
};
use serde_json::json;

fn label() -> SecurityLabel {
    SecurityLabel {
        confidentiality: ConfidentialityScope::PrincipalPrivate,
        integrity: IntegrityLevel::PrincipalVerified,
    }
}
fn method(name: &str) -> Method {
    Method {
        identity: name.into(),
        equivalent: Some("measure".into()),
    }
}

fn trial(at: UnixMs, returned: bool) -> (Attempt, VerifiedOutcome) {
    let id = Uuid::now_v7();
    let attempt = Attempt {
        task_id: id,
        action: "instrument".into(),
        arena: "room".into(),
        label: label(),
        sender: None,
        trigger_seq: 3,
        issued_at: at,
        observed_at: at,
        delivered_segments: 0,
        complete: false,
        prediction: Prediction::default(),
        revision: 0,
        assessment: None,
    };
    let untrusted = SecurityLabel {
        integrity: IntegrityLevel::UntrustedExternal,
        ..label()
    };
    (
        attempt,
        VerifiedOutcome {
            cancelled: false,
            task_id: id,
            arena_key: "room".into(),
            trigger_seq: 3,
            label: if returned { untrusted.clone() } else { label() },
            succeeded: returned,
            report: returned.then(|| ActionExecutionReport {
                delivery: None,
                summary: None,
                tool_output: Some(ToolOutput {
                    content: json!("payload-should-never-persist"),
                    label: untrusted,
                }),
            }),
            mono_ts: MonoMs(0),
            unix_ts: at,
        },
    )
}

#[test]
fn credit_is_once_after_started_and_cannot_be_reassigned_or_leak_across_labels(
) -> Result<(), serde_json::Error> {
    let mut p = Practice::default();
    let m = method("probe");
    let (a, receipt) = trial(UnixMs(400), true);
    let (b, _) = trial(UnixMs(400), true);
    assert!(!p.observe(&a, p.forecast(&b, &m), &receipt));
    for bad in [
        VerifiedOutcome {
            cancelled: true,
            ..receipt.clone()
        },
        VerifiedOutcome {
            trigger_seq: 4,
            ..receipt.clone()
        },
        VerifiedOutcome {
            arena_key: "next".into(),
            ..receipt.clone()
        },
        VerifiedOutcome {
            unix_ts: UnixMs(399),
            ..receipt.clone()
        },
        VerifiedOutcome {
            label: label(),
            ..receipt.clone()
        },
        VerifiedOutcome {
            report: None,
            ..receipt.clone()
        },
        VerifiedOutcome {
            succeeded: false,
            ..receipt.clone()
        },
    ] {
        assert!(!p.observe(&a, p.forecast(&a, &m), &bad));
    }
    assert!(p.observe(&a, p.forecast(&a, &m), &receipt));
    assert!(!p.observe(&a, p.forecast(&a, &m), &receipt));
    assert!(!serde_json::to_string(&p)?.contains("payload-should-never-persist"));
    assert_eq!(p.trials[0].prior, 0.5);
    assert!(p.predict(&a.arena, &label(), &m, a.issued_at) > 0.5);
    for (arena, l, variant, at) in [
        ("elsewhere".into(), label(), m.clone(), a.issued_at),
        (
            a.arena.clone(),
            receipt.label.clone(),
            m.clone(),
            a.issued_at,
        ),
        (a.arena.clone(), label(), method("updated"), a.issued_at),
        (a.arena.clone(), label(), m.clone(), UnixMs(399)),
        (a.arena.clone(), label(), m, UnixMs(400 + WINDOW)),
    ] {
        assert_eq!(p.predict(&arena, &l, &variant, at), 0.5);
    }
    Ok(())
}

fn directory(ids: &[&str]) -> ExecutionState {
    let mut state = ExecutionState::default();
    let room = ArenaKey::from("room");
    let mut map = std::collections::BTreeMap::new();
    let mut actions = Vec::new();
    for &id in ids {
        let mut m = method(id);
        if id == "unique" {
            m.equivalent = None;
        }
        map.insert(ActionId::from(id), m);
        actions.push(ActionDescriptor {
            action_id: id.into(),
            track_id: None,
            description: "same words".into(),
            parameters_schema: if id == "different" {
                json!({"required":["other"]})
            } else {
                json!({})
            },
            min_integrity: if id == "peer" {
                IntegrityLevel::TrustedPeer
            } else {
                IntegrityLevel::PrincipalVerified
            },
        });
    }
    Arc::make_mut(&mut state.methods).insert(room.clone(), map);
    state.action_space.insert(room, actions.into());
    state
}

#[test]
fn only_named_substitutes_with_compatible_input_are_compressed() {
    let state = directory(&["a", "b", "unique", "different", "peer"]);
    let room = ArenaKey::from("room");
    let mut p = Practice::default();
    let names = |p: &Practice, l: SecurityLabel, now: i64| {
        state
            .choices(&room, &l, Some(p), UnixMs(now))
            .iter()
            .map(|a| a.action_id.as_ref().to_owned())
            .collect::<Vec<_>>()
    };
    assert_eq!(names(&p, label(), 0), ["a", "unique", "different", "peer"]);
    assert_eq!(
        names(
            &p,
            SecurityLabel {
                integrity: IntegrityLevel::TrustedPeer,
                ..label()
            },
            0
        ),
        ["peer"]
    );
    for (i, id) in ["a", "unique"].into_iter().enumerate() {
        let (a, r) = trial(UnixMs(i as i64), false);
        assert!(p.observe(&a, p.forecast(&a, &method(id)), &r));
    }
    assert_eq!(names(&p, label(), 2), ["b", "unique", "different", "peer"]);
    let choice = state.choices(&room, &label(), Some(&p), UnixMs(2));
    assert!(choice[1].description.contains("失败"));
    assert_eq!(
        names(&p, label(), WINDOW + 2),
        ["a", "unique", "different", "peer"]
    );
}

#[test]
fn recovering_after_reversal_needs_observations_not_a_reward_for_waiting() {
    let mut p = Practice::default();
    let room = ArenaKey::from("room");
    let methods = [method("alpha"), method("beta")];
    let mut successes = [0usize; 3];
    let mut forecast_error = 0.;
    let mut late = None;
    let mut after_rollback = None;
    for n in 0..192 {
        let now = UnixMs(n * 1000);
        let epoch = (n / 64) as usize;
        let selected = usize::from(
            p.predict(&room, &label(), &methods[1], now)
                > p.predict(&room, &label(), &methods[0], now),
        );
        let good = selected == usize::from(epoch != 1);
        successes[epoch] += usize::from(good);
        let (a, result) = trial(now, good);
        let forecast = p.forecast(&a, &methods[selected]);
        forecast_error += (forecast.prior - f64::from(good)).powi(2);
        if n == 30 {
            late = Some((a, forecast, result));
            continue;
        }
        if n == 34 {
            let Some((a0, f0, r0)) = late.take() else {
                panic!("delayed sample")
            };
            let prior = f0.prior;
            assert!(p.observe(&a0, f0, &r0));
            assert_eq!(p.trials.back().map(|t| t.prior), Some(prior));
        }
        if n == 129 {
            after_rollback = Some(p.predict(&room, &label(), &methods[0], UnixMs(-1)));
        }
        assert!(p.observe(&a, forecast, &result));
    }
    assert_eq!(after_rollback, Some(0.5));
    assert_eq!(p.trials.len(), HISTORY);
    println!(
        "PCS_REVERSAL hits={successes:?} brier={}",
        forecast_error / 192.
    );
    assert!(successes.into_iter().all(|n| n >= 54));
    assert!(forecast_error / 192. < 0.25);
}

// Each policy sees only its own previous choices. The latent state is used
// exclusively by the outcome generator, after the choice and forecast.
#[test]
fn reliability_benefits_from_persistent_conditions_but_cannot_see_hidden_inputs() {
    let state = directory(&["b", "a"]);
    let room = ArenaKey::from("room");
    let blank = Practice::default();
    for span in [48, 1] {
        for offset in [0, 1] {
            let mut hits = [0usize; 2];
            let mut error = [0.; 2];
            for (i, learn) in [false, true].into_iter().enumerate() {
                let mut history = Practice::default();
                for n in 0..192 {
                    let now = UnixMs(1000 * n);
                    let prior = if learn { &history } else { &blank };
                    let view = state.choices(&room, &label(), learn.then_some(prior), now);
                    assert_eq!(view.len(), 1);
                    let id = &view[0].action_id;
                    let chosen = &state.methods[&room][id];
                    let (mut attempt, mut outcome) = trial(now, true);
                    attempt.action = id.clone();
                    let forecast = prior.forecast(&attempt, chosen);
                    let valid = ["a", "b"][((n / span + offset) % 2) as usize];
                    let ok = id.as_ref() == valid;
                    if !ok {
                        outcome.succeeded = false;
                        outcome.report = None;
                        outcome.label = label();
                    }
                    hits[i] += usize::from(ok);
                    error[i] += (forecast.prior - f64::from(ok)).powi(2) / 192.;
                    assert!(history.observe(&attempt, forecast, &outcome));
                }
            }
            println!(
                "PCS_HIDDEN span={span} offset={offset} hits={hits:?} brier={error:?} oracle=192"
            );
            assert_eq!(hits[0], 96);
            assert!((error[0] - 0.25).abs() < 1e-12);
            if span == 48 {
                assert!(hits[1] > hits[0]);
                assert!(error[1] < error[0]);
            } else {
                // At most one missed opportunity on either starting phase.
                assert!(hits[1] + 1 >= hits[0]);
            }
        }
    }
}

#[test]
fn near_ties_compare_to_the_same_peak_regardless_of_registration_order() {
    // Posteriors 1/2, 4/7, 2/3. The first pair and the last pair are each
    // close, but the lowest and highest are not. Within range, b beats c.
    let mut p = Practice::default();
    let now = UnixMs(100);
    for (name, results) in [
        ("b", &[true, true, false, true, false][..]),
        ("c", &[true][..]),
    ] {
        for &ok in results {
            let (a, o) = trial(now, ok);
            assert!(p.observe(&a, p.forecast(&a, &method(name)), &o));
        }
    }
    for ids in [
        ["a", "b", "c"],
        ["b", "a", "c"],
        ["c", "b", "a"],
        ["a", "c", "b"],
        ["b", "c", "a"],
        ["c", "a", "b"],
    ] {
        let catalog = directory(&ids);
        let view = catalog.choices(&"room".into(), &label(), Some(&p), now);
        assert_eq!(view.len(), 1);
        assert_eq!(view[0].action_id.as_ref(), "b");
    }
}

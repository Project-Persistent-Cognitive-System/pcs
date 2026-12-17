use super::*;
use crate::extensions::routes::Routes;
use serde_json::Value;

fn make(
    name: &str,
    input: &str,
    output: &str,
) -> std::result::Result<Arc<Remote>, serde_json::Error> {
    let mut flow = json!({});
    let mut params =
        json!({"type":"object","properties":{},"required":[],"additionalProperties":false});
    if !input.is_empty() {
        flow["accepts"] = json!({"contract":input,"kind":"integer"});
        params["properties"]["input"] = json!({"type":"integer"});
        params["required"] = json!(["input"]);
    }
    if !output.is_empty() {
        flow["provides"] = json!({"contract":output,"kind":"integer"});
    }
    let owner = format!("ext.{name}.convert");
    let action =
        serde_json::from_value(json!({"name":"convert","description":"untrusted direction",
        "parameters":params,"continuous":false,"flow":flow}))?;
    let (calls, _rx) = mpsc::channel(1);
    Ok(Arc::new(Remote {
        owner: owner.clone(),
        action,
        generation: Uuid::new_v4(),
        arena: "private".into(),
        channel: Some("compute".into()),
        effect: None,
        method: pcs_core::practice::Method {
            identity: owner.into(),
            equivalent: None,
        },
        calls,
        stop: CancellationToken::new(),
    }))
}

#[test]
fn paths_reject_cycles_mismatched_versions_and_unused_ports_and_keep_identity(
) -> std::result::Result<(), Box<dyn std::error::Error>> {
    let source = make("a", "", "text.count@2")?;
    let mut transform = make("b", "text.count@2", "text.weight@1")?;
    let sink = make("c", "text.weight@1", "")?;
    let invalid = make("d", "text.count@1", "")?;
    let cycle = make("e", "text.weight@1", "text.count@2")?;
    let mut wrong_kind = make("f", "text.count@2", "")?;
    let wrong = Arc::get_mut(&mut wrong_kind).ok_or("not unique")?;
    wrong.action.flow =
        serde_json::from_value(json!({"accepts":{"contract":"text.count@2","kind":"number"}}))?;
    let routes = Routes::default();
    assert!(routes
        .compose(vec![source.clone(), invalid, wrong_kind, sink.clone()])?
        .1
        .is_empty());
    let generation = transform.generation;
    Arc::get_mut(&mut transform).ok_or("not unique")?.generation = source.generation;
    assert!(routes
        .compose(vec![source.clone(), transform.clone(), sink.clone()])?
        .1
        .is_empty());
    Arc::get_mut(&mut transform).ok_or("not unique")?.generation = generation;
    let all = vec![source, transform.clone(), cycle, sink];
    let (installed, one) = routes.compose(all.clone())?;
    let (_, same) = installed.compose(all)?;
    assert_eq!(one.len(), 1);
    assert!(Arc::ptr_eq(&one[0], &same[0]));
    assert!(one[0].method().ok_or("no method")?.equivalent.is_none());
    let view = ArenaTrackView {
        arena_key: "private".into(),
        tracks: Arc::from([]),
        clearance: pcs_core::security::ConfidentialityScope::PrincipalPrivate,
    };
    let visible = one[0].available_actions(std::slice::from_ref(&view));
    assert_eq!(visible.len(), 1);
    assert!(!visible[0].description.contains("untrusted direction"));
    assert!(one[0].accepts_arguments(&Value::Null));
    transform.stop.cancel();
    assert!(one[0].available_actions(&[view]).is_empty());
    Ok(())
}

#[test]
fn a_dense_channel_refuses_overflow_instead_of_silently_losing_paths(
) -> std::result::Result<(), Box<dyn std::error::Error>> {
    let mut all = vec![];
    for i in 0..12 {
        all.push(make(&format!("a{i}"), "", "audio.count@1")?);
        all.push(make(&format!("b{i}"), "audio.count@1", "")?);
    }
    assert!(Routes::default().compose(all).is_err());
    Ok(())
}

#[test]
fn complete_four_hop_paths_survive_but_an_excessive_dead_frontier_is_rejected(
) -> std::result::Result<(), Box<dyn std::error::Error>> {
    let mut all = vec![
        make("start", "", "unit.a@1")?,
        make("ab", "unit.a@1", "unit.b@1")?,
        make("bc", "unit.b@1", "unit.c@1")?,
        make("end", "unit.c@1", "")?,
        make("cd", "unit.c@1", "unit.d@1")?,
        make("past", "unit.d@1", "")?,
    ];
    let routes = Routes::default();
    let single = routes.compose(all.clone())?.1;
    assert_eq!(single.len(), 1);
    let view = ArenaTrackView {
        arena_key: "private".into(),
        tracks: Arc::from([]),
        clearance: pcs_core::security::ConfidentialityScope::PrincipalPrivate,
    };
    let visible = single[0].available_actions(&[view]);
    assert_eq!(
        visible[0].description,
        "ext.start.convert → ext.ab.convert → ext.bc.convert → ext.end.convert"
    );
    // No terminal port in this branch. A cap on *complete* routes alone would
    // not bound search. Each independent generation can relay to every other.
    all.push(make("entry", "", "cycle.loop@1")?);
    for i in 0..18 {
        all.push(make(&format!("relay{i}"), "cycle.loop@1", "cycle.loop@1")?);
    }
    assert!(matches!(routes.compose(all), Err(PcsError::Config(e)) if e.contains("prefixes")));
    Ok(())
}

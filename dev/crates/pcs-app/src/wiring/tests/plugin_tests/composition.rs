use super::*;
use pcs_core::{
    bus::TaskLifecycle,
    clock::{MonoMs, UnixMs},
    schema::ConsciousWave,
};
use uuid::Uuid;

type TestResult<T> = Result<T, Box<dyn std::error::Error>>;

fn clearance() -> SecurityLabel {
    SecurityLabel {
        integrity: IntegrityLevel::PrincipalVerified,
        confidentiality: ConfidentialityScope::Public,
    }
}

async fn routes(
    host: &TestHost,
    count: usize,
    replaced: &[ActionDescriptor],
) -> TestResult<Vec<ActionDescriptor>> {
    let key = ArenaKey::from("public");
    Ok(tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let state = host.app.world.execution.load();
            let paths: Vec<_> = state.action_space[&key]
                .iter()
                .filter(|d| d.action_id.as_ref().starts_with("ext."))
                .cloned()
                .collect();
            if paths.len() == count
                && paths
                    .iter()
                    .all(|d| replaced.iter().all(|r| r.action_id != d.action_id))
            {
                assert!(paths
                    .iter()
                    .all(|d| d.action_id.as_ref().starts_with("ext.route.data.")));
                break paths;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await?)
}

fn choose(host: &TestHost, practice: bool) -> TestResult<ActionDescriptor> {
    let key = ArenaKey::from("public");
    let state = host.app.world.execution.load();
    let mind = host.app.world.mind.load();
    let history = practice.then_some(mind.agency.practice.as_ref());
    let now = mind
        .agency
        .practice
        .trials
        .back()
        .map_or(UnixMs(0), |s| s.at);
    let choices = state.choices(&key, &clearance(), history, now);
    let mut alternatives = choices
        .iter()
        .filter(|d| d.action_id.as_ref().starts_with("ext."));
    let selected = alternatives.next().ok_or("no composed choice")?;
    assert!(
        alternatives.next().is_none(),
        "substitutes leaked to planning"
    );
    Ok(selected.clone())
}

fn sign(host: &TestHost, action: &ActionDescriptor, args: Value) -> TestResult<Uuid> {
    let task_id = Uuid::now_v7();
    let cap = host
        .app
        .replay_host
        .arena_registrar
        .get_active_cap(&"public".into())
        .ok_or("arena")?;
    host.app
        .control
        .publish(ControlEvent::ConsciousBroadcast(ConsciousWave {
            identity: None,
            wave_id: Uuid::now_v7(),
            arena_cap: cap,
            effective_label: clearance(),
            gear: Gear::Gear2,
            needs_deep_recall: false,
            trigger_seq: 0,
            trigger_tail: Arc::from([]),
            mono_ts: MonoMs(1),
            deliberation: None,
            actions: vec![ActionEnvelope {
                task_id,
                action_id: action.action_id.clone(),
                track_id: action.track_id.clone(),
                args,
                cancel_tasks: vec![],
            }],
        }))?;
    Ok(task_id)
}

async fn rejected(audit: &SubscriberMailbox, task: Uuid) -> TestResult<()> {
    tokio::time::timeout(Duration::from_secs(4), async {
        while let Some(event) = audit.recv().await {
            match event.as_ref() {
                ControlEvent::TaskLifecycle(TaskLifecycle::Failed { task_id, .. })
                    if *task_id == task =>
                {
                    return Ok::<_, &'static str>(())
                }
                ControlEvent::TaskLifecycle(TaskLifecycle::Started { task_id }) => {
                    assert_ne!(*task_id, task)
                }
                ControlEvent::OutcomeVerified(o) => assert_ne!(o.task_id, task),
                _ => (),
            }
        }
        Err("closed before rejection")
    })
    .await??;
    Ok(())
}

async fn attempt(
    host: &TestHost,
    audit: &SubscriberMailbox,
    a: &ActionDescriptor,
    bpm: u32,
) -> TestResult<bool> {
    let n = host.app.world.mind.load().agency.practice.trials.len();
    let id = sign(host, a, json!({"bpm":bpm}))?;
    let outcome = next_outcome(audit).await?;
    assert_eq!(id, outcome.task_id);
    assert!(!outcome.cancelled);
    if outcome.succeeded {
        let report = outcome.report.ok_or("missing report")?;
        assert!(report.delivery.is_none());
        let tool = report.tool_output.ok_or("missing output")?;
        assert_eq!(tool.label.integrity, IntegrityLevel::UntrustedExternal);
        assert_eq!(
            tool.content,
            json!({"beat_ms":60000./f64::from(bpm),"bar_ms":240000./f64::from(bpm)})
        );
    } else {
        assert!(outcome.report.is_none());
    }
    // A failed physical invocation is a technical observation. Its content
    // and any successful intermediate steps are never social receipts.
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let snapshot = host.app.world.mind.load();
            let trials = &snapshot.agency.practice.trials;
            if let Some(t) = trials.back().filter(|t| t.task == id) {
                assert_eq!(trials.len(), n + 1);
                assert_eq!(t.returned, outcome.succeeded);
                assert!(snapshot
                    .interactions
                    .attempts
                    .iter()
                    .all(|a| a.task_id != id));
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    Ok(outcome.succeeded)
}

// Every action below traverses the real directory, supervisor, lease, monitor
// and mind. Only deliberation is controlled. The model experiment runs separately.
#[tokio::test]
#[ignore = "requires the local Python SDK and interpreter"]
async fn real_composed_practice() -> TestResult<()> {
    let dir = tempfile::tempdir()?;
    let project = config_fixture(dir.path()).await?;
    let kit = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../plugin-kit");
    let root = dir.path().join("config");
    let manage = |args: &[&str]| -> TestResult<Value> {
        let out = std::process::Command::new("python")
            .current_dir(&kit)
            .args(["-B", "pcs_plugin.py", "--config"])
            .arg(&root)
            .args(args)
            .output()?;
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        Ok(serde_json::from_slice(&out.stdout)?)
    };
    let packet = dir.path().join("meter.pcsp");
    let file = packet.to_str().ok_or("path")?;
    let package = manage(&[
        "pack",
        "examples/meter.json",
        "examples/meter.py",
        file,
        "--sdk",
    ])?;
    let sha = package["sha256"].as_str().ok_or("sha")?;
    manage(&["install", file, "--sha256", sha])?;
    for (name, port, setting, arena, channel) in [
        ("slow", "tempo", json!({"maximum":120}), "public", "music"),
        ("fast", "tempo", json!({"minimum":121}), "public", "music"),
        ("change", "period", json!({}), "public", "music"),
        ("bar", "bar", json!({}), "public", "music"),
        ("private", "bar", json!({}), "private", "music"),
        ("isolated", "bar", json!({}), "public", "other"),
        ("no-share", "bar", json!({}), "public", ""),
    ] {
        let config = dir.path().join(format!("{name}.json"));
        std::fs::write(&config, setting.to_string())?;
        let share = format!("{port}={channel}");
        let effect = format!("{port}={port}");
        let mut args = vec![
            "enable",
            name,
            "--sha256",
            sha,
            "--trust-code",
            "--arena",
            arena,
            "--action",
            port,
            "--effect",
            &effect,
            "--settings",
            config.to_str().ok_or("path")?,
        ];
        if !channel.is_empty() {
            args.extend(["--share", &share]);
        }
        manage(&args)?;
    }
    crate::extensions::preflight(root.clone()).await?;
    let host = TestHost::start(project, true).await?;
    let audit = host.app.control.subscribe("composition-audit")?;
    let paths = routes(&host, 2, &[]).await?;
    let cold = choose(&host, false)?;
    assert_eq!(cold.action_id, choose(&host, true)?.action_id);
    rejected(&audit, sign(&host, &cold, json!({"bpm":"80"}))?).await?;
    // Condition on which range the stable tie-break selected; the disjoint
    // calibration bands ensure that neither installation order can game the test.
    let slow = attempt(&host, &audit, &cold, 80).await?;
    let unsupported = if slow { 160 } else { 80 };
    if slow {
        assert!(!attempt(&host, &audit, &cold, unsupported).await?);
    }
    if slow && choose(&host, true)?.action_id == cold.action_id {
        assert!(!attempt(&host, &audit, &cold, unsupported).await?);
    }
    let learned = choose(&host, true)?;
    assert_ne!(cold.action_id, learned.action_id);
    let mut hits = [0, 0];
    // Finish the learning arm before the first control. Control outcomes
    // are recorded by this host too, but cannot influence either arm's choices.
    for (i, warm) in [true, false].into_iter().enumerate() {
        for bpm in [
            unsupported,
            unsupported + 8,
            unsupported + 16,
            unsupported + 24,
        ] {
            let selected = choose(&host, warm)?;
            if !warm {
                assert_eq!(selected.action_id, cold.action_id);
            }
            hits[i] += usize::from(attempt(&host, &audit, &selected, bpm).await?);
        }
    }
    assert_eq!(hits, [4, 0]);
    let history = host.app.world.mind.load().agency.practice.trials.len();
    manage(&["reload", "change"])?;
    let fresh = routes(&host, 2, &paths).await?;
    assert_eq!(choose(&host, true)?.track_id, learned.track_id);
    rejected(&audit, sign(&host, &learned, json!({"bpm":unsupported}))?).await?;
    host.app.shutdown().await?;
    let host =
        TestHost::start(ProjectConfig::load(&root.join("runtime.toml")).await?, true).await?;
    let audit = host.app.control.subscribe("recovered-audit")?;
    routes(&host, 2, &fresh).await?;
    assert_eq!(
        host.app.world.mind.load().agency.practice.trials.len(),
        history
    );
    let recovered = choose(&host, true)?;
    assert_eq!(recovered.track_id, learned.track_id);
    assert!(attempt(&host, &audit, &recovered, unsupported + 12).await?);
    manage(&["disable", "bar"])?;
    routes(&host, 0, &[]).await?;
    rejected(&audit, sign(&host, &recovered, json!({"bpm":80}))?).await?;
    assert_eq!(
        host.app.world.mind.load().agency.practice.trials.len(),
        history + 1
    );
    wrong_output_and_withdrawn_receiver(&host, &audit, dir.path(), &manage).await?;
    println!("PCS_PRACTICE hits={hits:?} history={history} paths=2 choices=1 steps=3");
    host.app.shutdown().await?;
    Ok(())
}

/// A permissive receiver records every call to an isolated file. A positive
/// control is essential: an empty file alone cannot establish non-delivery.
async fn wrong_output_and_withdrawn_receiver(
    host: &TestHost,
    audit: &SubscriberMailbox,
    dir: &Path,
    manage: &impl Fn(&[&str]) -> TestResult<Value>,
) -> TestResult<()> {
    let fixture = dir.join("probe.py");
    let packet = dir.join("probe.pcsp");
    let file = packet.to_str().ok_or("packet")?;
    let journal = dir.join("effects.txt");
    let entered = dir.join("in-progress");
    let resume = dir.join("resume");
    std::fs::write(
        &fixture,
        format!(
            r#"import asyncio
from pathlib import Path
from pcs_sdk import Plugin

root=Path({})
class Probe(Plugin):
    async def execute(self,ctx,task):
        if task.action == "tempo":
            n=task.args["bpm"]
            if n == 88:
                (root/"in-progress").touch()
                while not (root/"resume").exists():
                    await asyncio.sleep(.02)
            return str(n) if n == 87 else n
        with (root/"effects.txt").open("a", encoding="utf8") as f:
            print(task.action,file=f)
        if task.action == "period":
            return 60000/float(task.args["input"])
        v=task.args["input"]
        return dict(beat_ms=v,bar_ms=v*4)
Probe().run()
"#,
            serde_json::to_string(dir)?
        ),
    )?;
    let info = manage(&[
        "pack",
        "examples/meter.json",
        fixture.to_str().ok_or("fixture")?,
        file,
        "--sdk",
    ])?;
    let sha = info["sha256"].as_str().ok_or("sha")?;
    manage(&["install", file, "--sha256", sha])?;
    for port in ["tempo", "period", "bar"] {
        manage(&[
            "enable",
            &format!("check-{port}"),
            "--sha256",
            sha,
            "--trust-code",
            "--arena",
            "public",
            "--action",
            port,
            "--share",
            &format!("{port}=probe"),
        ])?;
    }
    let active = routes(host, 1, &[]).await?;
    let a = &active[0];
    // Exercise a non-integer intermediate and a rounding-sensitive final result
    // regardless of which calibration band won the earlier cold start.
    assert!(attempt(host, audit, a, 168).await?);
    let before = std::fs::read_to_string(&journal)?;
    assert_eq!(before.lines().collect::<Vec<_>>(), ["period", "bar"]);
    // A string that happens to contain a number is still outside the contract.
    assert!(!attempt(host, audit, a, 87).await?);
    assert_eq!(std::fs::read_to_string(&journal)?, before);
    let n = host.app.world.mind.load().agency.practice.trials.len();
    let id = sign(host, a, json!({"bpm":88}))?;
    tokio::time::timeout(Duration::from_secs(5), async {
        while !entered.try_exists()? {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Ok::<_, std::io::Error>(())
    })
    .await??;
    manage(&["disable", "check-bar"])?;
    routes(host, 0, &[]).await?;
    std::fs::write(resume, [])?;
    let result = next_outcome(audit).await?;
    assert_eq!(result.task_id, id);
    assert!(!result.succeeded && result.report.is_none());
    assert_eq!(std::fs::read_to_string(&journal)?, before);
    // Wait for a following, valid trial to cross the same single writer
    // before asserting that the interrupted invocation taught us nothing.
    manage(&[
        "enable",
        "check-bar",
        "--sha256",
        sha,
        "--trust-code",
        "--arena",
        "public",
        "--action",
        "bar",
        "--share",
        "bar=probe",
    ])?;
    let fresh = routes(host, 1, &active).await?;
    assert!(attempt(host, audit, &fresh[0], 125).await?);
    assert_eq!(
        host.app.world.mind.load().agency.practice.trials.len(),
        n + 1
    );
    assert_eq!(std::fs::read_to_string(journal)?, before.repeat(2));
    Ok(())
}

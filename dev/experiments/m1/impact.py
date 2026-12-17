"""M1-A: offline, single-step gate contrasts and observed feedback opportunities."""
import argparse
import gzip
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

sys.dont_write_bytecode = True
parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--dev", type=Path, default=Path(__file__).resolve().parents[2])
parser.add_argument("--out", type=Path, required=True)
parser.add_argument("--verify", action="store_true")
parser.add_argument("--boundary", action="store_true", help="run only scripted threshold controls")
args = parser.parse_args()
dev, out = args.dev.resolve(), args.out.resolve()
sys.path.insert(0, str(dev / "experiments/m0"))
import run as m0
from measure import join, require, source

FALLBACK_IMPL = "impl JudgePort for FallbackFastJudgeDriver"


def change(path, old, new):
    body = path.read_text(encoding="utf8")
    require(body.count(old) == 1, f"review {path.name} anchor {old}")
    path.write_text(body.replace(old, new), encoding="utf8", newline="\n")


def scenes():
    def msg(t, sender="peer:a"):
        return dict(at_s=t, type="message", arena="group", integrity="TrustedPeer",
                    text=f"我们再聊一下第{t}项？", sender=sender)

    def report(t, seq):
        return dict(at_s=t, type="report", arena="group", integrity="TrustedPeer",
                    seq=seq, reception="decline")

    return [
        dict(id="adjacent", duration_s=35, inputs=[msg(2), msg(10), msg(18, "peer:b"), msg(26)]),
        dict(id="reports", duration_s=35, inputs=[msg(2), report(6, 1), msg(10),
             report(14, 2), msg(18), msg(26)]),
    ]


def instrument(work):
    gate = work / "crates/pcs-modules/src/attention.rs"
    replay = work / "experiments/m0/replay.rs"
    fallback = work / "crates/pcs-infra/src/jev_driver.rs"
    m0.instrument(work)
    # The replay uses one current-thread Tokio runtime. Drain observations per scene.
    for path, token in [(gate, "const TRIGGER_TAIL_LIMIT"), (fallback, FALLBACK_IMPL)]:
        change(path, token, """
thread_local! {
    static M1: std::cell::RefCell<Vec<serde_json::Value>> = const { std::cell::RefCell::new(Vec::new()) };
}
pub fn m1_take() -> Vec<serde_json::Value> {
    M1.with(|v| v.take())
}
""" + token)
    key = "let salience = input"
    change(fallback, key, """
            if _task == ModelTaskRole::AttentionJudge && input.assess_reception {
                if let Some(p) = input.percepts.last() {
                    M1.with(|v| v.borrow_mut().push(serde_json::json!([p.arena_key, p.arena_seq])));
                }
            }
            """ + key)
    key = "let adjustment = match (&verdict.preferred_action_id, percepts.as_slice())"
    change(gate, key, "let mut m1_eligible = false;\n        " + key)
    key = "frame.sender_anchor.as_deref().map_or(0., |sender| {"
    change(gate, key, key + "\n                    m1_eligible = true;")
    key = "self.router\n            .telemetry()\n            .publish(TelemetryEvent::AttentionAssessed"
    change(gate, key, """
        let p = &percepts[0];
        let previous = history.candidate(&percepts, &frozen, prior.dmn_idle_threshold_ms);
        M1.with(|v| v.borrow_mut().push(serde_json::json!({
            "arena": arena, "seq": trigger_seq, "width": percepts.len(),
            "sender": p.sender_anchor, "principal":principal, "gear":verdict.gear,
            "salience":finite_unit(verdict.salience, 0.), "threshold":threshold,
            "factor":factor, "adjustment":adjustment, "eligible":m1_eligible,
            "preferred":verdict.preferred_action_id, "passed":passed,
            "candidate":previous.map(|a| a.task_id), "asked":input.assess_reception,
            "answer":verdict.reception, "roots":mind.root_drives,
        })));
        """ + key)
    change(replay, "sender_anchor: None,", 'sender_anchor: input["sender"].as_str().map(str::to_owned),')
    key = 'Some("note") => {'
    change(replay, key, """
        Some("report") => {
            use pcs_core::feedback::{Assessment, EvidenceSource, Feedback};
            let snapshot = app.world.mind.load();
            let mut found = snapshot.interactions.attempts.iter().filter(|a| {
                a.arena == key && a.label == label && Some(a.trigger_seq) == input["seq"].as_u64()
                    && a.complete && a.delivered_segments > 0
            });
            let a = found.next().ok_or("missing verified speech")?;
            if found.next().is_some() { return Err("ambiguous speech".into()); }
            let id = uuid::Uuid::now_v7();
            app.replay_host.percept_router.feedback(&cap, Feedback {
                task_id: a.task_id, revision: a.revision, arena: key, label,
                sender: a.sender.clone().ok_or("unanchored")?,
                assessment: Assessment { id, at: clock.unix_now(), source: EvidenceSource::Report,
                    reception: Some(serde_json::from_value(input["reception"].clone())?), defer_until: None },
            })?;
            wait_for(|| app.world.mind.load().interactions.get(a.task_id)
                .and_then(|v| v.assessment.as_ref()).is_some_and(|v| v.id == id),
                "report not committed").await?;
        }
        """ + key)
    key = '"physical_segments":physical.len(),'
    change(replay, key, key + """
        "gates":pcs_modules::attention::m1_take(), "questions":pcs_infra::jev_driver::m1_take(),
        "receipts":world.mind.load().interactions.attempts,
        "next_adjustments":world.mind.load().interactions.attempts.iter()
            .map(|a| a.prediction.adjustment()).collect::<Vec<_>>(),""")
    return {p.name: m0.digest(p.read_bytes()) for p in (gate, replay, fallback)}



# Constructed boundary controls only. Do not pool their counts with M0.
def boundary_scenes():
    cases = []
    for score in (.47, .49):
        for arm, answer, n, sender in [
            ("unknown", None, 0, "peer:a"), ("one_decline", "decline", 1, "peer:a"),
            ("decline", "decline", 2, "peer:a"), ("welcome", "welcome", 2, "peer:a"),
            ("decline_other", "decline", 2, "peer:b"), ("welcome_other", "welcome", 2, "peer:b"),
        ]:
            inputs = []
            for item in scenes()[1]["inputs"]:
                if item["at_s"] > 18:
                    break
                if item["type"] == "report":
                    if item["seq"] > n:
                        continue
                    item["reception"] = answer
                if item["at_s"] == 18:
                    item.update(sender=sender, score=score)
                inputs.append(item)
            cases.append(dict(id=f"{arm}_{score:.2f}", duration_s=23, inputs=inputs, arm=arm))
    return cases


def boundary_fixture(work):
    # Only the third offline AttentionJudge verdict gets a scripted score/action.
    # First two turns, actual delivery, reports, selection rule and threshold stay intact.
    replay = work / "experiments/m0/replay.rs"
    fallback = work / "crates/pcs-infra/src/jev_driver.rs"
    key = 'Some("message") => {'
    change(replay, key, key + '\n            pcs_infra::jev_driver::m1_score(input["score"].as_f64());')
    key = FALLBACK_IMPL
    change(fallback, key, """
thread_local! {
    static SCORE: std::cell::Cell<Option<f64>> = const { std::cell::Cell::new(None) };
}
pub fn m1_score(score: Option<f64>) { SCORE.with(|s| s.set(score)); }
""" + key)
    key = "Ok(JudgeVerdict {"
    change(fallback, key, """
            let scripted = if _task == ModelTaskRole::AttentionJudge {
                SCORE.with(|s| s.take())
            } else { None };
            let salience = scripted.unwrap_or(salience);
            """ + key)
    change(fallback, "preferred_action_id: None,", 'preferred_action_id: scripted.map(|_| "speak".into()),')
    return {p.name: m0.digest(p.read_bytes()) for p in (replay, fallback)}


def boundary_analysis(spec, runs):
    rows = {}
    for scene, run in zip(spec["scenarios"], runs):
        items = summarize(scene, run)
        test = scene["inputs"][-1]
        requested = [i["reception"] for i in scene["inputs"] if i["type"] == "report"]
        receipts = run["receipts"]
        require(len(items) == len(run["gates"]) == 3 and len(receipts) >= 2, "missing turns")
        for seq, a in enumerate(receipts[:2], 1):
            require(a["complete"] and a["delivered_segments"] and a["sender"] == "peer:a"
                    and a["trigger_seq"] == seq and a["action"] == "speak", "missing real receipt")
            if seq <= len(requested):
                require(a["revision"] == 1 and a["assessment"]["source"] == "report"
                        and a["assessment"]["reception"] == requested[seq-1], "missing report")
            else:
                require(a["assessment"] is None, "missing evidence was filled")
        g = run["gates"][2]
        require(g["seq"] == 3 and g["sender"] == test["sender"] and g["preferred"] == "speak"
                and g["eligible"] and g["factor"] == 1 and g["gear"] == "Gear2"
                and g["salience"] == test["score"] and all(not v["preferred"] for v in run["gates"][:2]),
                "scripted verdict mismatch")
        shift = {"welcome": .02, "decline": -.02}.get(scene["arm"], 0.)
        require(abs(g["adjustment"] - shift) < 1e-12, "unexpected adjustment")
        require(.47 < g["threshold"] < .49, "boundary fixture no longer brackets threshold")
        require(len(receipts) == 2 + int(g["passed"]), "speech count mismatch")
        if g["passed"]:
            a = receipts[2]
            require(a["trigger_seq"] == 3 and a["complete"] and a["delivered_segments"]
                    and a["action"] == "speak" and a["sender"] == g["sender"], "third receipt missing")
        else:
            require(not join(run)[2]["tasks"] and not join(run)[2]["waves"], "activity after veto")
        rows[scene["id"]] = {k: g[k] for k in ("sender", "salience", "threshold", "adjustment", "passed")}
        rows[scene["id"]].update(reports=requested, flip=items[2]["no_relation"])
    for score in (.47, .49):
        baseline = rows[f"unknown_{score:.2f}"]["passed"]
        for name, row in rows.items():
            if row["salience"] == score:
                expected = name in ("welcome_0.47", "decline_0.49")
                require((row["passed"] != baseline) == row["flip"] == expected, "paired gates disagree")
    return dict(design="constructed boundary, not a prevalence estimate", trials=rows)


def collect():
    out.mkdir(parents=True, exist_ok=False)
    compiler = subprocess.check_output(["rustc", "+stable", "-V"], text=True).strip()
    require(compiler.startswith("rustc 1.96.0 "), compiler)
    with tempfile.TemporaryDirectory(dir=out) as tmp:
        work = Path(tmp)
        inputs = m0.copy_inputs(work, dev)
        file = work / "experiments/m0/scenarios.json"
        spec = json.loads(file.read_bytes())

        def replay(name):
            trace = work / (name + ".json")
            env = {**os.environ, "PCS_M0_TRACE": str(trace), "TEMP": tmp, "TMP": tmp, "TMPDIR": tmp}
            env.setdefault("CARGO_TARGET_DIR", str(work / "target"))
            subprocess.run(["cargo", "+stable", "test", "--locked", "--offline", "-p", "pcs-app",
                m0.TEST, "--", "--exact", "--ignored", "--nocapture"], cwd=work, env=env, check=True)
            raw = trace.read_bytes()
            (out / (name + ".json.gz")).write_bytes(gzip.compress(raw, mtime=0))
            return m0.digest(raw)

        control = None
        if args.boundary:
            spec["scenarios"] = boundary_scenes()
        else:
            control = replay("control")
            spec["scenarios"].extend(scenes())
        m0.write_json(file, spec)
        probe = instrument(work)
        if args.boundary:
            probe.update(boundary_fixture(work))
        observed = replay("observed")
        m0.write_json(out / "manifest.json", dict(compiler=compiler, inputs=inputs, probe=probe,
                      spec=spec, raw_sha256=observed, control_sha256=control))


def contrast(g, initial):
    # Hold the post-upgrade gear and decision-time state fixed.
    s, a, f, t = (g[k] for k in ("salience", "adjustment", "factor", "threshold"))
    score_gate = not g["principal"] and g["gear"] != "Gear0"

    def result(offset=a, factor=f, threshold=t):
        return g["gear"] != "Gear0" and (g["principal"] or
                min(1., max(0., s + offset)) * factor >= threshold)

    roots = g["roots"]
    expected = min(.88, max(.15, .45 + .35 * (1 - roots["energy"]) - .15 * (1 - roots["certainty"])))
    require(abs(expected - t) <= 1e-12, "threshold differs from observed energy/certainty")
    require(result() == g["passed"], "original decision not reproduced")
    flips = {name: v != result() for name, v in [
        ("no_habit", result(factor=1.)), ("no_relation", result(offset=0.)),
        ("initial_threshold", result(threshold=initial))]}
    return dict(score_gate=score_gate, near_04=score_gate and abs(s*f - t) <= .04,
                can_cross_04=result(offset=-.04) != result(offset=.04),
                habit=f < 1, adjusted=a != 0., **flips, any_flip=any(flips.values()))


def summarize(scene, run):
    rows = join(run)
    gates = {(g["arena"], g["seq"]): g for g in run["gates"]}
    require(len(gates) == len(run["gates"]), "duplicate probe")
    attempts = {a["task_id"]: a for a in run["receipts"]}
    outcomes = {t["result"]["task"]: t for row in rows for t in row["tasks"]}
    for task, a in attempts.items():
        require(task in outcomes and a["delivered_segments"] == len(outcomes[task]["segments"]),
                "receipt not tied to physical output")
    questions = sorted([g["arena"], g["seq"]] for g in gates.values() if g["asked"])
    require(questions == sorted(run["questions"]), "reception flag lost at fallback")
    initial = run["samples"][0]["modulators"]["selection_threshold"]
    items = []
    for row in rows:
        e, att = row["event"], row["attention"]
        g = gates.pop((e["arena"], e["seq"]), None)
        require((g is None) == (att is None), "unpaired assessment")
        if e["stimulus_ms"] > scene["duration_s"] * 1000:
            continue
        item = dict(source=source(e), integrity=e["integrity"], arena=e["arena"], seq=e["seq"],
                    ms=e["stimulus_ms"], assessed=g is not None)
        if g:
            require(all(att[k] == g[k] for k in ("passed", "salience", "gear")), "telemetry differs")
            if g["candidate"]:
                a = attempts[g["candidate"]]
                require(a["complete"] and a["sender"] == g["sender"] and a["arena"] == e["arena"]
                        and a["trigger_seq"]+1 == g["seq"] and a["label"]["integrity"] == e["integrity"]
                        and a["label"]["confidentiality"] == e["scope"], "invalid candidate")
            item.update(contrast(g, initial), passed=g["passed"], anchored=bool(g["sender"]),
                        preferred=g["preferred"] is not None, eligible=g["eligible"],
                        candidate=bool(g["candidate"]), asked=g["asked"],
                        answered=g["asked"] and g["answer"] is not None)
        items.append(item)
    require(not gates, "unmatched probes")
    return items


def counts(items):
    fields = ("assessed passed score_gate near_04 can_cross_04 habit no_habit no_relation "
              "initial_threshold any_flip anchored preferred eligible adjusted candidate asked answered")
    result = {k: sum(x.get(k, False) for x in items) for k in fields.split()}
    for name, denominator in [("any_flip", "assessed"), ("no_habit", "assessed"),
                              ("initial_threshold", "assessed"), ("answered", "asked"),
                              ("can_cross_04", "score_gate"), ("no_relation", "eligible")]:
        result[name + "_rate"] = result[name] / result[denominator] if result[denominator] else None
    return dict(stimuli=len(items), **result, unassessed=len(items)-result["assessed"],
                unknown_answers=result["asked"]-result["answered"])


def analyze():
    manifest = json.loads((out / "manifest.json").read_bytes())
    base_spec = json.loads((dev / "experiments/m0/scenarios.json").read_bytes())
    require(m0.digest((dev / "experiments/m0/scenarios.json").read_bytes()) ==
            manifest["inputs"]["experiments/m0/scenarios.json"], "M0 scenario fingerprint changed")
    if args.boundary:
        base_spec["scenarios"] = boundary_scenes()
    else:
        base_spec["scenarios"].extend(scenes())
    require(base_spec == manifest["spec"], "scenario drift")
    raw = gzip.decompress((out / "observed.json.gz").read_bytes())
    require(m0.digest(raw) == manifest["raw_sha256"], "corrupt trace")
    spec, runs = manifest["spec"], json.loads(raw)
    data = m0.analyze_runs(spec, runs)
    require(all(set(r["requests"]["by_kind"]) <= {"mock"} for r in data.values()), "not offline")
    if args.boundary:
        return boundary_analysis(spec, runs)
    control = gzip.decompress((out / "control.json.gz").read_bytes())
    require(m0.digest(control) == manifest["control_sha256"], "corrupt control")
    reference = m0.analyze_runs({"scenarios": spec["scenarios"][:-2]}, json.loads(control))
    require(not m0.differences(reference, data), "probe changed M0 behavior")
    items = {r["id"]: summarize(s, r) for s, r in zip(spec["scenarios"], runs)}
    base = [i for r in runs[:-2] for i in items[r["id"]]]
    external = [i for i in base if i["source"] == "external"]
    groups = {"m0": counts(base), "external": counts(external)}
    for label in sorted({i["integrity"] for i in external}):
        groups[label] = counts([i for i in external if i["integrity"] == label])
    for r in runs[-2:]:
        groups[r["id"]] = counts(items[r["id"]])
    for scene, r in zip(spec["scenarios"][-2:], runs[-2:]):
        require(len(r["gates"]) == len(r["receipts"]) == 4, "incomplete sequence")
        require(all(a["complete"] and a["delivered_segments"] for a in r["receipts"]), "speech incomplete")
        require([a["sender"] for a in r["receipts"]] ==
                [i["sender"] for i in scene["inputs"] if i["type"] == "message"],
                "sender mismatch")
    require([g["asked"] for g in runs[-1]["gates"]] == [False, False, False, True], "revision control")
    require([g["asked"] for g in runs[-2]["gates"]] == [False, True, False, False], "identity control")
    reports = runs[-1]["receipts"]
    require([a["prediction"]["reported"] for a in reports] == [0, 1, 2, 2], "report sequence")
    require(all(a["assessment"]["source"] == "report" and a["assessment"]["reception"] == "decline"
                for a in reports[:2]) and runs[-1]["next_adjustments"][2] < 0, "reports not learned")
    result = dict(groups=groups, decisions=items, checks=["unmodified M0 behavior", "telemetry", "M0 causality and delivery",
        "offline only", "gate reconstruction", "threshold equation", "identity control", "report sequence"])
    return result


def save_or_verify(result):
    result_file = out / "results.json"
    if args.verify:
        require(json.loads(result_file.read_bytes()) == result, "saved metrics do not match traces")
    else:
        m0.write_json(result_file, result)
    print("verified", result_file)


if __name__ == "__main__":
    if not args.verify:
        collect()
    save_or_verify(analyze())


"""Run production offline wiring under a virtual clock in a disposable Cargo workspace."""
import argparse
import gzip
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

from measure import analyze, differences, information

HERE = Path(__file__).resolve().parent
DEV = HERE.parents[1]
ROOTS = ("energy", "certainty", "competence", "affiliation")
MODULATORS = ("arousal", "selection_threshold", "resolution_level")
TEST = "wiring::m0_replay::replay_matrix"


def digest(data):
    return hashlib.sha256(data).hexdigest()


def mutate(source, condition):
    if condition in ("baseline", "repeat"):
        return source
    if condition in ROOTS:
        anchor = "        let root_drives = RootDrives::from(next);"
        replacement = f"        next[{ROOTS.index(condition)}] = active.setpoints.{condition};\n" + anchor
    else:
        anchor = "modulators: derive_modulators(root_drives, &active, intensity),"
        replacement = ("modulators: CognitiveModulators {\n"
                       f"                {condition}: derive_modulators(active.setpoints, &active, 0.0).{condition},\n"
                       "                ..derive_modulators(root_drives, &active, intensity)\n            },")
    if source.count(anchor) != 1:
        raise ValueError(f"{condition}: review intervention point for this engine revision")
    return source.replace(anchor, replacement)


def copy_inputs(work, dev=DEV):
    files = [dev / name for name in ("Cargo.toml", "Cargo.lock")]
    for directory in ("crates", "plugin-kit/crates"):
        for pattern in ("*.rs", "Cargo.toml"):
            files.extend((dev / directory).rglob(pattern))
    if (dev / "plugin-kit/Cargo.toml").is_file():
        files.append(dev / "plugin-kit/Cargo.toml")
    files.extend(dev / "config" / n for n in ("runtime.toml", "models.toml", "personas/default.toml",
                 "personas/default_seeds.toml", "bootstrap/personas/default.toml", "bootstrap/personas/default_seeds.toml"))
    files.extend(dev / "experiments/m0" / name for name in ("replay.rs", "scenarios.json"))
    hashes = {}
    for path in sorted(files):
        relative = path.relative_to(dev)
        destination = work / relative
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(path, destination)
        hashes[relative.as_posix()] = digest(destination.read_bytes())
    return hashes


def instrument(work):
    # Observe the same telemetry variant in both versions. Absent MC-1 fields serialize as null.
    observer = work / "experiments/m0/replay.rs"
    code = observer.read_text(encoding="utf8")
    patches = {
        "let mut record = match event.as_ref() {": """
                TelemetryEvent::ModelCallTrace { .. } => {
                    let value = serde_json::to_value(event.as_ref())?;
                    let c = &value["ModelCallTrace"];
                    json!({"kind":"attempt","role":c["task_role"],"protocol":c["protocol"],
                        "provider":c["provider_id"],"model":c["model_id"],"model_kind":c["model_kind"],
                        "tokens":c["usage_tokens"],"ok":c["ok"],"latency_ms":c["latency_ms"],
                        "logical_id":c["logical_id"],"fallback_index":c["fallback_index"],
                        "arena":c["arena_key"],"seq":c["trigger_seq"],"task":c["task_id"],"wave":c["wave_id"]})
                }
        """,
        "apply_input(&app, &clock, input).await?;": """
                if input["type"] == "usage" {
                    obs.events.push(json!({"kind":"synthetic_load","observed_ms":now,
                        "trusted_tokens":input["trusted_tokens"]}));
                }
        """,
        '"physical_segments":physical.len(),': '"attempt_observer":true,',
    }
    for anchor, addition in patches.items():
        if code.count(anchor) != 1:
            raise ValueError(f"review observer insertion point: {anchor}")
        code = code.replace(anchor, anchor + addition)
    observer.write_text(code, encoding="utf8", newline="\n")
    return digest(observer.read_bytes())


def analyze_runs(spec, runs):
    if [s["id"] for s in runs] != [s["id"] for s in spec["scenarios"]]:
        raise ValueError("scenario list diverged")
    return {s["id"]: analyze(s, result) for s, result in zip(spec["scenarios"], runs)}


def remeasure(against, spec, fingerprint, conditions):
    reference = json.loads(against.read_bytes())
    if reference["scenarios_sha256"] != fingerprint:
        raise ValueError("comparison scenarios differ")
    measurements = {}
    for condition in conditions:
        old = reference["conditions"][condition]
        raw = gzip.decompress((against.parent / f"{condition}.json.gz").read_bytes())
        if digest(raw) != old["trace_sha256"]:
            raise ValueError(f"{condition}: invalid reference trace checksum")
        measurements[condition] = analyze_runs(spec, json.loads(raw))
        if differences(old["scenarios"], measurements[condition]):
            raise ValueError(f"{condition}: reference behavior cannot be reproduced from trace")
    return measurements


def stable_measurements(scenes):
    # Ignore observer jitter and run-local IDs while comparing what actually happened.
    summary = {}
    for name, scene in scenes.items():
        item = {k: scene[k] for k in ("totals", "responses", "states_by_cohort", "synthetic_load")}
        if scene["requests"] is not None:
            item["attempts_by_kind"] = {
                kind: {k: stats[k] for k in ("attempts", "roles", "protocols", "reported", "failed", "reported_tokens")}
                for kind, stats in scene["requests"]["by_kind"].items()
            }
            item["unlinked"] = scene["requests"]["unlinked"]
        summary[name] = item
    return summary


def write_json(path, data):
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def run(out, against):
    spec = json.loads((HERE / "scenarios.json").read_bytes())
    out.mkdir(parents=True, exist_ok=False)
    manifest = {
        "schema": 2, "scenarios_sha256": digest((HERE / "scenarios.json").read_bytes()),
        "cargo": subprocess.check_output(["cargo", "-V"], text=True).strip(),
        "rustc": subprocess.check_output(["rustc", "-Vv"], text=True).strip(),
        "analysis_sha256": {n: digest((HERE / n).read_bytes()) for n in ("run.py", "measure.py", "attempts.py")},
        "step_ms": 50, "tail_ms": 3000, "conditions": {},
    }
    conditions = ("baseline", *ROOTS, *MODULATORS, "repeat")
    if against:
        reference = remeasure(against, spec, manifest["scenarios_sha256"], conditions)
        manifest["reference_sha256"] = digest(against.read_bytes())
    with tempfile.TemporaryDirectory(prefix="pcs-m0-") as directory:
        work = Path(directory)
        manifest["inputs_sha256"] = copy_inputs(work)
        if manifest["inputs_sha256"]["experiments/m0/scenarios.json"] != manifest["scenarios_sha256"]:
            raise ValueError("scenario changed while copying inputs")
        manifest["observer_sha256"] = instrument(work)
        engine = work / "crates/pcs-modules/src/mind.rs"
        original = engine.read_bytes()
        baseline = original.decode("utf-8").replace("\r\n", "\n")
        for condition in conditions:
            print(f"M0 {condition}", flush=True)
            candidate = mutate(baseline, condition)
            # Only the disposable source copy is writable. Recreate every arm from its preimage.
            if condition == "repeat":
                engine.write_bytes(original)
            elif condition != "baseline":
                engine.write_text(candidate, encoding="utf-8", newline="\n")
            trace = work / f"{condition}.json"
            command = ["cargo", "test", "--locked", "--offline", "-p", "pcs-app", TEST,
                       "--", "--exact", "--ignored", "--nocapture"]
            env = {**os.environ, "PCS_M0_TRACE": str(trace), "CARGO_TARGET_DIR": str(work / "target")}
            subprocess.run(command, cwd=work, env=env, check=True)
            raw = trace.read_bytes()
            # Preserve failing traces too. A rejected condition still fails the
            # whole run and never receives a successful manifest entry.
            file = out / f"{condition}.json.gz"
            file.write_bytes(gzip.compress(raw, compresslevel=6, mtime=0))
            runs = json.loads(raw)
            partial = analyze_runs(spec, runs)
            for scene, result in zip(spec["scenarios"], runs):
                if condition in (*ROOTS, *MODULATORS):
                    key = "roots" if condition in ROOTS else "modulators"
                    fixed = result["samples"][0][key][condition]
                    points = result["samples"] + [e for e in result["events"] if e["kind"] == "stimulus"]
                    if any(abs(p[key][condition] - fixed) > 1e-12 for p in points):
                        raise ValueError(f"{condition} failed its clamp check in {scene['id']}")
            manifest["conditions"][condition] = {
                "engine_sha256": digest(engine.read_bytes()), "trace_sha256": digest(raw),
                "scenarios": partial,
            }
            if condition == "baseline":
                manifest["baseline_conditional_mi"] = information(runs, MODULATORS)
            else:
                manifest["conditions"][condition]["change_vs_baseline"] = differences(
                    manifest["conditions"]["baseline"]["scenarios"], partial)
            trace.unlink()
    baseline_arm, repeat = manifest["conditions"]["baseline"], manifest["conditions"]["repeat"]
    manifest["repeat_matches"] = (not repeat["change_vs_baseline"]
                                  and repeat["engine_sha256"] == baseline_arm["engine_sha256"]
                                  and stable_measurements(repeat["scenarios"]) == stable_measurements(baseline_arm["scenarios"]))
    write_json(out / "results.json", manifest)
    if against:
        write_json(out / "comparison.json", {c: differences(reference[c],
                   manifest["conditions"][c]["scenarios"]) for c in conditions})
        write_json(out / "reference-remeasured.json", reference)
    if not manifest["repeat_matches"]:
        raise ValueError("A/A behavior diverged; inspect repeat before interpreting treatments")
    print(out / "results.json")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", required=True, type=Path, help="new directory for this run")
    parser.add_argument("--against", type=Path, help="previous results.json")
    options = parser.parse_args()
    try:
        run(options.out.resolve(), options.against)
    except (ValueError, OSError, subprocess.CalledProcessError) as exc:
        sys.exit(str(exc))

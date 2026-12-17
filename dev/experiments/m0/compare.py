"""Compare two completed M0 measurements offline, including changes in when actions occur."""
import argparse
from collections import Counter
import gzip
import hashlib
import json
from pathlib import Path
from statistics import median

from measure import differences, join, source


def read_condition(directory, name, condition, scenes):
    raw = gzip.decompress((directory / f"{name}.json.gz").read_bytes())
    if hashlib.sha256(raw).hexdigest() != condition["trace_sha256"]:
        raise ValueError(f"{directory}/{name}: invalid trace checksum")
    timing, delivered = {}, {}
    for run in json.loads(raw):
        scene = run["id"]
        task_times = {e["task"]: e["observed_ms"] for e in run["events"] if e["kind"] == "outcome"}
        groups = {}
        delivered[scene] = {}
        for row in join(run):
            for task in row["tasks"]:
                if task["id"] == "speak":
                    physical_chars = sum(len(part) for part in task["segments"])
                    if physical_chars != task["result"]["chars"]:
                        raise ValueError("speech receipt length differs from acknowledged output")
            e = row["event"]
            start = e["stimulus_ms"]
            if start > scenes[scene]["duration_s"] * 1000:
                continue
            origin = source(e)
            label = (str(start) if origin == "external" else e["content"] if origin == "reminder" else origin)
            key = f'{e["arena"]}/{label}'
            group = groups.setdefault(key, {"triggers": [], "to_gate": [], "to_outcome": []})
            for t in row["tasks"]:
                if t["segments"]:
                    delivered[scene].setdefault(key, Counter())["".join(t["segments"])] += 1
            group["triggers"].append(start)
            if row["attention"]:
                group["to_gate"].append(row["attention"]["observed_ms"] - start)
            if row["tasks"]:
                group["to_outcome"].append(max(task_times[t["result"]["task"]] for t in row["tasks"]) - start)
        timing[scene] = {}
        for key, group in groups.items():
            ts = group["triggers"]
            gaps = [b - a for a, b in zip(ts, ts[1:])]
            timing[scene][key] = {
                "first_ms": ts[0], "last_ms": ts[-1], "gap_ms": median(gaps) if gaps else None,
                "to_gate_ms": median(group["to_gate"]) if group["to_gate"] else None,
                "to_outcome_ms": median(group["to_outcome"]) if group["to_outcome"] else None,
            }
    return timing, delivered


def compare(left, right, before, after):
    spec_path = Path(__file__).with_name("scenarios.json")
    spec = spec_path.read_bytes()
    scenes = {s["id"]: s for s in json.loads(spec)["scenarios"]}
    arms, timings, texts = [], [], []
    for folder, name in [(left, before), (right, after)]:
        manifest = json.loads((folder / "results.json").read_bytes())
        if manifest["scenarios_sha256"] != hashlib.sha256(spec).hexdigest():
            raise ValueError("scenario fingerprints differ")
        arm = manifest["conditions"][name]
        arms.append(arm["scenarios"])
        timing, delivered = read_condition(folder, name, arm, scenes)
        timings.append(timing)
        texts.append(delivered)
    shifts = {}
    for scene in scenes:
        a, b = (t[scene] for t in timings)
        for key in sorted(a.keys() | b.keys()):
            old, new = a.get(key, {}), b.get(key, {})
            delta = {m: [old.get(m), new.get(m)] for m in sorted(old.keys() | new.keys())
                     if old.get(m) != new.get(m)}
            if delta:
                shifts.setdefault(scene, {})[key] = delta
    speech = {}
    for scene in scenes:
        old, new = (t[scene] for t in texts)
        for key in sorted(old.keys() | new.keys()):
            if old.get(key) != new.get(key):
                speech.setdefault(scene, {})[key] = [old.get(key, {}), new.get(key, {})]
    return {"before": before, "after": after, "behavior_deltas": differences(*arms), "speech_before_after": speech,
            "timing_ms_before_after": shifts}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("left", type=Path)
    parser.add_argument("right", type=Path)
    parser.add_argument("--before", default="baseline")
    parser.add_argument("--after", default="baseline")
    args = parser.parse_args()
    print(json.dumps(compare(args.left, args.right, args.before, args.after), indent=2, ensure_ascii=False))

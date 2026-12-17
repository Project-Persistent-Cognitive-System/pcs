"""Join causal identities before counting actions. Timings remain in each raw trace."""
from collections import Counter, defaultdict
import math
from statistics import median

from attempts import account


def require(test, message):
    if not test:
        raise ValueError(message)


def join(run):
    stimuli, waves, tasks = {}, {}, {}
    delivered = 0
    for e in run["events"]:
        kind = e["kind"]
        if kind in ("stimulus", "attention", "wave"):
            key = (e["arena"], e["seq"])
            if kind == "stimulus":
                require(key not in stimuli, "duplicate stamped turn")
                stimuli[key] = {"event": e, "attention": None, "waves": [], "tasks": [], "attempts": []}
            elif kind == "attention":
                require(key in stimuli and stimuli[key]["attention"] is None, "missing stimulus or duplicate assessment")
                stimuli[key]["attention"] = e
            else:
                require(key in stimuli and e["wave"] not in waves, "missing stimulus or duplicate wave")
                waves[e["wave"]] = key
                stimuli[key]["waves"].append(e)
        elif kind == "task" and e["phase"] == "started":
            require(e["wave"] in waves, "started task lacks a broadcast")
            key = waves[e["wave"]]
            signed = next(w for w in stimuli[key]["waves"] if w["wave"] == e["wave"])
            require(key[0] == e["arena"] and e["task"] not in tasks and e["action"] in signed["actions"],
                    "invalid task admission")
            task = {"id": e["action"], "wave": e["wave"], "arena": e["arena"], "segments": [], "result": None}
            tasks[e["task"]] = task
            stimuli[key]["tasks"].append(task)
        elif kind == "delivery":
            require(e["task"] in tasks, "delivery lacks a started task")
            task = tasks[e["task"]]
            require(e["arena"] == task["arena"] and e["segment"] == len(task["segments"]), "segment gap")
            task["segments"].append(e["text"])
            delivered += 1
        elif kind == "outcome":
            require(e["task"] in tasks, "outcome lacks a started task")
            task = tasks[e["task"]]
            require(task["wave"] == e["wave"] and task["arena"] == e["arena"] and task["result"] is None,
                    "duplicate or mismatched terminal receipt")
            task["result"] = e
    require(delivered == run["physical_segments"], "physical output mismatch")
    require(all(t["result"] is not None for t in tasks.values()), "started task lacks a verified outcome")
    for task in tasks.values():
        if task["id"] == "speak":
            require(sum(map(len, task["segments"])) == task["result"]["chars"],
                    "speech receipt length differs from physical delivery")
    return list(stimuli.values())


def source(e):
    if e["origin"] == "InternalDmn" and e["content"].startswith("[待办到期提醒] "):
        return "reminder"
    return {"External": "external", "InternalDmn": "idle_dmn",
            "InternalIntrospection": "introspection"}.get(e["origin"], e["origin"])


def decisions(row):
    a = row["attention"]
    gate = f'{a["gear"]}/{"pass" if a["passed"] else "stop"}' if a else "unassessed"
    actions = []
    for t in row["tasks"]:
        e = t["result"]
        status = "interrupted" if e["interrupted"] else "ok" if e["succeeded"] else "failed"
        actions.append(f'{t["id"]}/{status}/{e["chars"]}')
    return gate, ",".join(sorted(actions)) or "none"


def response(row):
    """A single observed trigger can have several tasks and partial delivery despite failure."""
    a, tasks, calls = row["attention"], row["tasks"], row["attempts"]
    plans = [c for c in calls if c["role"] == "executive_planner"]
    chars = sum(len(segment) for task in tasks for segment in task["segments"])
    failed = sum(not t["result"]["succeeded"] and not t["result"]["interrupted"] for t in tasks)
    interrupted = sum(t["result"]["interrupted"] for t in tasks)
    if chars:
        state = "delivered"
    elif interrupted or failed:
        state = "task_interrupted" if interrupted else "task_failed"
    elif tasks:
        state = "completed_without_speech"
    elif row["waves"]:
        state = "broadcast_without_start"
    elif plans:
        state = "planned_without_start" if any(c["ok"] for c in plans) else "planner_failed"
    elif not a:
        state = ("attention_failed" if any(c["role"] == "attention_judge" and not c["ok"] for c in calls)
                 else "assessment_missing")
    elif not a["passed"]:
        state = "gate_silent"
    else:
        state = "passed_without_observed_plan_or_start"
    return {
        "state": state, "gate": decisions(row)[0], "waves": len(row["waves"]), "started": len(tasks),
        "failed": failed, "interrupted": interrupted, "delivered_chars": chars,
        "linked_attempts": dict(Counter(c["role"] for c in calls)) if calls else None,
        "linked_failures": sum(not c["ok"] for c in calls) if calls else None,
    }


def analyze(scene, run):
    all_rows = join(run)
    requests = account(run, all_rows)
    rows = [r for r in all_rows if r["event"]["stimulus_ms"] <= scene["duration_s"] * 1000]
    messages = [i for i in scene["inputs"] if i["type"] == "message"]
    loads = [(i["at_s"] * 1000, i["trusted_tokens"]) for i in scene["inputs"] if i["type"] == "usage"]
    if run.get("attempt_observer"):
        actual = [(e["observed_ms"], e["trusted_tokens"]) for e in run["events"] if e["kind"] == "synthetic_load"]
        require(actual == loads, "synthetic load changed or missing")
    observed = Counter((e["stimulus_ms"], e["arena"], e["integrity"], e["content"])
                       for e in (r["event"] for r in all_rows) if source(e) == "external")
    require(observed == Counter((i["at_s"] * 1000, i["arena"], i["integrity"], i["text"]) for i in messages),
            "scripted external input lost or duplicated")
    notes = {i["title"]: i for i in scene["inputs"] if i["type"] == "note"}
    require(not any(source(r["event"]) == "reminder" and r["event"]["stimulus_ms"] > scene["duration_s"] * 1000
                    for r in all_rows), "unexpected reminder in settlement tail")
    due_seen, timers, cells = {}, defaultdict(list), Counter()
    responses, strata = {}, defaultdict(Counter)
    totals = Counter({"stimuli": len(rows), "assessed": 0, "passed": 0, "waves": 0, "started": 0,
                      "verified_success": 0, "failed": 0, "interrupted": 0, "segments": 0})
    for row in rows:
        e = row["event"]
        origin = source(e)
        if origin == "reminder":
            title = e["content"].removeprefix("[待办到期提醒] ").split(": ", 1)[0]
            require(title in notes, "unknown reminder")
            note = notes[title]
            clearance = "PrincipalPrivate" if note["arena"] == "private" else {"ArenaScoped": note["arena"]}
            delay = e["stimulus_ms"] - note["due_s"] * 1000
            require(title not in due_seen and delay >= 0 and e["arena"] == note["arena"]
                    and e["integrity"] == note["integrity"] and e["scope"] == clearance, "incorrect reminder")
            due_seen[title] = delay
            key = f"reminder/{title}"
        elif origin == "external":
            expected = {"public": "Public", "private": "PrincipalPrivate"}.get(e["arena"], {"ArenaScoped": e["arena"]})
            require(e["scope"] == expected, "incorrect external confidentiality")
            key = f'external/{e["stimulus_ms"]}'
        else:
            timers[(origin, e["arena"])].append(e["stimulus_ms"])
            key = f'{origin}/{e["content"]}'
        detail = response(row)
        cohort = origin
        if origin == "external":
            position = "after_load" if any(ms <= e["stimulus_ms"] for ms, _ in loads) else "before_load" if loads else "no_load"
            cohort = f'external/{e["integrity"]}/{position}'
        if origin in ("external", "reminder"):
            identity = f'{key}/{e["arena"]}'
            require(identity not in responses, "duplicate response opportunity")
            responses[identity] = {"cohort": cohort, **detail}
            if origin == "reminder":
                responses[identity]["fulfillment"] = "unverified"
        strata[cohort][detail["state"]] += 1
        gate, action = decisions(row)
        cells[f'{key} | {e["arena"]} | {gate} | {action}'] += 1
        a = row["attention"]
        totals["assessed"] += int(a is not None)
        totals["passed"] += int(bool(a and a["passed"]))
        totals["waves"] += len(row["waves"])
        for t in row["tasks"]:
            o = t["result"]
            totals["started"] += 1
            totals["verified_success"] += int(o["succeeded"])
            totals["failed"] += int(not o["succeeded"] and not o["interrupted"])
            totals["interrupted"] += int(o["interrupted"])
            totals["segments"] += len(t["segments"])
    require(set(due_seen) == {n for n, i in notes.items() if i["due_s"] <= scene["duration_s"]},
            "due reminder missing or future reminder fired")
    timing = {}
    for (origin, arena), times in sorted(timers.items()):
        gaps = [b - a for a, b in zip(times, times[1:])]
        timing[f"{origin}/{arena}"] = {"count": len(times), "first_ms": times[0], "last_ms": times[-1],
                                       "median_gap_ms": median(gaps) if gaps else None}
    return {"totals": dict(totals), "behavior": dict(sorted(cells.items())), "timing": timing,
            "responses": responses, "states_by_cohort": dict(strata), "requests": requests,
            "opportunities": {c: sum(states.values()) for c, states in strata.items()},
            "synthetic_load": {"scripted_units": sum(n for _, n in loads),
                               "confirmed_published": True if run.get("attempt_observer") and loads else None},
            "due_lateness_ms": due_seen, "stalled_observer_lagged": run["stalled_observer_lagged"]}


def differences(before, after):
    changes = {}
    for scene, old in before.items():
        left, right = old["behavior"], after[scene]["behavior"]
        delta = {k: right.get(k, 0) - left.get(k, 0) for k in sorted(left.keys() | right.keys())
                 if left.get(k, 0) != right.get(k, 0)}
        if delta:
            changes[scene] = delta
    return changes


def information(runs, variables):
    # Descriptive plug-in I(z;Y|other z), sampled at stamped stimuli. Hold bin edges fixed for future runs.
    samples = [(r["event"]["modulators"], decisions(r)) for run in runs for r in join(run)
               if r["attention"] is not None and r["event"]["stimulus_ms"] <=
               max(s["ms"] for s in run["samples"]) - 3000]
    result = {"bin_width": 0.05, "assessed_rows": len(samples), "variables": {}}
    for variable in variables:
        scores = []
        for index in (0, 1):
            xyz, xz, yz, z = Counter(), Counter(), Counter(), Counter()
            for state, ys in samples:
                context = tuple(math.floor(state[v] / 0.05) for v in variables if v != variable)
                x, y = math.floor(state[variable] / 0.05), ys[index]
                xyz[x,y,context] += 1
                xz[x,context] += 1
                yz[y,context] += 1
                z[context] += 1
            support = sum(n for context, n in z.items() if sum(c == context for _, c in xz) > 1)
            bits = sum(n / len(samples) * math.log2(n * z[c] / (xz[x,c] * yz[y,c]))
                       for (x,y,c), n in xyz.items()) if support else None
            scores.append(bits)
        result["variables"][variable] = {"within_stratum_variation_rows": support,
                                         "gate_bits": scores[0], "verified_action_bits": scores[1]}
    return result

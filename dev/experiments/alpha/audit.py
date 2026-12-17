"""Audit fixed-weight traces. Exports counts and hashes, never prompts, content, IDs or keys."""
import argparse
from collections import Counter
import json
from pathlib import Path

from local import MODEL, sha


def require(value, message):
    if not value:
        raise ValueError(message)


def account(attempts, events):
    # The history and usage projections must describe the same actual requests.
    attempts_by_id = [(a["run_id"], a["attempt_id"]) for a in attempts]
    traced = [(e["run_id"], e["attempt_id"]) for e in events if e["kind"] == "ModelCallTrace"]
    require(len(set(attempts_by_id)) == len(attempts), "repeated physical attempt")
    require(Counter(traced) == Counter(attempts_by_id), "billing and traced attempts differ")
    require(all(a["logical_id"] and a["attempt_id"] for a in attempts), "missing identity")
    logical = {(a["run_id"], a["logical_id"]) for a in attempts}
    by_kind = Counter((a["model_kind"], a["protocol"]) for a in attempts)
    require(not set(by_kind) - {("chat", "open_ai_compat"), ("judge", "mock"), ("embedding", "mock")},
            "unplanned protocol or fallback")
    calls = [a for a in attempts if a["model_kind"] == "chat"]
    require(all(a["provider_id"] == "loop" and a["model_id"] == "fixed" for a in calls),
            "unexpected generator")
    known = [a for a in calls if a["usage_tokens"] is not None]
    for a in known:
        d = a["usage_details"]
        require(d["sent"] and d["input"] + d["output"] == a["usage_tokens"], "unreconciled receipt")
    receipts = {}
    for role in sorted({a["task_role"] for a in calls}):
        items = [a["usage_details"] for a in known if a["task_role"] == role]
        receipts[role] = dict(reported=len(items), input=sum(d["input"] for d in items),
                              output=sum(d["output"] for d in items))
    return dict(physical=len(attempts), logical=len(logical), extra_attempts=len(attempts) - len(logical),
                receipts=receipts,
                failed=sum(not a["ok"] for a in attempts), llm=len(calls), llm_unreported=len(calls) - len(known),
                llm_roles=dict(sorted(Counter(a["task_role"] for a in calls).items())),
                input=sum(a["usage_details"]["input"] for a in known),
                output=sum(a["usage_details"]["output"] for a in known),
                judge_mock=by_kind["judge", "mock"], vector_mock=by_kind["embedding", "mock"])


def count_decisions(events, mind, changes):
    # Interleaved activity is associated by identity, never by nearest timestamp.
    def trigger(e):
        return e["run_id"], e["arena_key"], e["trigger_seq"]

    def wave(e):
        return e["run_id"], e["arena_key"], e["wave_id"]

    def task(e):
        return *wave(e), e["task_id"]

    require(len(set((e["run_id"], e["event_id"]) for e in events)) == len(events), "duplicate events")
    percepts = [e for e in events if e["kind"] == "PerceptStamped"]
    origin = {trigger(e): e["details"]["origin_class"] for e in percepts}
    require(len(origin) == len(percepts), "duplicate stimuli")
    issued = [e for e in events if e["kind"] == "ConsciousWaveBroadcast"]
    by_wave = {wave(e): e for e in issued}
    require(len(by_wave) == len(issued), "duplicate decisions")
    internal = [e for e in issued if origin.get(trigger(e)) == "InternalDmn"]
    # PlanningMemory is emitted at compilation. A valid model receipt can
    # still be followed by a rejected, preempted or unissued proposal.
    plans = [e for e in events if e["kind"] == "PlanningMemory"]
    unmatched = [e for e in plans if wave(e) not in by_wave or trigger(by_wave[wave(e)]) != trigger(e)]
    attention = [e for e in events if e["kind"] == "AttentionAssessed"]
    require(all(trigger(e) in origin for e in attention + issued + plans), "orphan trigger")
    started = [e for e in events if e["kind"] == "TaskStateChanged" and e["details"]["phase"] == "started"]
    outcomes = [e for e in events if e["kind"] == "OutcomeVerified"]
    require(len(set(map(task, started))) == len(started), "duplicate start")
    require(len(set(map(task, outcomes))) == len(outcomes), "repeated outcome")
    require(all(wave(e) in by_wave and e["details"]["action_id"] in by_wave[wave(e)]["details"]["action_ids"]
                for e in started), "start without matching signed action")
    require(all(e["details"]["action_ids"] or not any(wave(s) == wave(e) for s in started)
                for e in issued), "a silent wave started a task")
    concerns = mind.get("agency", {}).get("concerns", [])
    samples = sum(len(c["samples"]) if isinstance(c["samples"], list) else c["samples"] for c in concerns)
    require(samples <= sum(v == "External" for v in origin.values()), "more samples than external observations")
    goals = [g["progress"] for g in mind["temporal_goals"] if g["progress"].get("purpose")]
    later = 0
    for goal in goals:
        adopted = [e for e in issued if e["wave_id"] == goal["purpose"]["adopted_wave"]
                   and e["arena_key"] == goal["arena"]]
        require(len(adopted) == 1, "unbound adopted goal")
        first = adopted[0]
        # considered can already be set by the adopting wave. Only a later increase
        # together with a distinct matching internal broadcast is evidence here.
        states = [g["progress"] for c in changes for g in c["goals"] if g["progress"]["id"] == goal["id"]]
        later += int(bool(states) and goal["considered"] > states[0]["considered"] and any(
            e["arena_key"] == goal["arena"] and e["run_id"] == first["run_id"]
            and e["trigger_seq"] > first["trigger_seq"] and e["wave_id"] != first["wave_id"] for e in internal))
    return dict(origins=dict(Counter(origin.values())), waves=len(issued), dmn_waves=len(internal),
                assessed=len(attention), passed=sum(e["details"]["passed"] for e in attention),
                plans=len(plans), unbroadcast=len(unmatched),
                dmn_silent=sum(not e["details"]["action_ids"] for e in internal),
                silent=sum(not e["details"]["action_ids"] for e in issued),
                starts=len(started), speech=sum(e["details"]["action_id"] == "speak" for e in started),
                delivered=sum(e["kind"] == "SpeechSegmentDelivered" for e in events),
                settled=len(outcomes), unsuccessful=sum(not e["details"]["succeeded"] for e in outcomes),
                all_starts_settled=Counter(map(task, started)) == Counter(map(task, outcomes)),
                concerns=len(concerns), reviewed=sum(c["reviewed"] > 0 for c in concerns), samples=samples,
                aims=len(goals), later_considered=later if changes else None)


def no_reminder(t):
    # Reopening a pending item can reset a claim. With no independent inventory
    # of outstanding entries the origin classification alone is insufficient.
    return (t.get("claimed_reminders") == 0 and isinstance(t.get("notebook"), list)
            and all(len(n) == 3 and n[2] is None for n in t["notebook"]))


def wave_request(e):
    return e["run_id"], e["arena_key"], e["wave_id"], e["trigger_seq"]


def compilation_links(t):
    """Do not merge older per-stage IDs merely because the wave is shared."""
    plans = [e for e in t["events"] if e["kind"] == "PlanningMemory"]
    actual = {(wave_request(a), a["logical_id"]) for a in t["billing"]["attempts"]
              if a["task_role"] == "executive_planner" and not a["task_id"] and a["logical_id"]}
    bound = sum(bool(p["logical_id"]) and p["logical_id"] == p["details"]["logical_id"]
                and (wave_request(p), p["logical_id"]) in actual for p in plans)
    return dict(linked_plans=bound, unlinked_plans=len(plans)-bound)


def single_plan(t, run, origin, wave):
    """One real planning call, in the same runtime and before broadcast."""
    signature = wave_request(wave)
    compiled = [e for e in run if e["kind"] == "PlanningMemory" and wave_request(e) == signature]
    calls = [a for a in t["billing"]["attempts"] if a["task_role"] == "executive_planner"
             and wave_request(a) == signature]
    return (len(compiled) == len(calls) == 1 and calls[0]["ok"] and calls[0]["usage_tokens"]
            and calls[0]["task_id"] is None and wave["wave_id"]
            and wave["arena_key"] == origin["arena_key"] == "private"
            and wave["trigger_seq"] == origin["trigger_seq"]
            and run.index(origin) < run.index(compiled[0]) < run.index(wave)
            and origin["at_ms"] <= compiled[0]["at_ms"] <= wave["at_ms"]
            and all(wave["details"][k] == origin["details"][k] for k in ("integrity", "confidentiality")))


def delayed_read(t, ages):
    """A strict sufficient condition for a single self-adopted, later acted-on aim.

    Ambiguous or diverted trajectories are reported by the ordinary counts.
    This witness requires two distinct, correctly signed waves in one runtime,
    a real complete planner receipt for each, and no new stimulus in between.
    """
    missing = {"delayed_read": False}
    if not no_reminder(t):
        return missing
    changes = [c for c in t["changes"] if c["goals"]]
    if (len(t["inputs"]) != 1 or len(ages) != 1 or ages[0] < 30000
            or not changes or any(len(c["goals"]) != 1 for c in changes)):
        return missing
    before, after = (c["goals"][0]["progress"] for c in (changes[0], changes[-1]))
    aim = before.get("purpose")
    if (not aim or before["status"] != "waiting" or before["considered"] or not before["retry_after"]
            or before["arena"] != "private" or after["id"] != before["id"]
            or after["purpose"] != aim or after["considered"] <= before["revision"]
            or not any(c["id"] == aim["concern"] for c in changes[0]["concerns"])):
        return missing
    history = list(reversed(t["events"]))
    if len({e["run_id"] for e in history}) != 1:
        return missing
    origins = [e for e in history if e["kind"] == "PerceptStamped"]
    waves = [e for e in history if e["kind"] == "ConsciousWaveBroadcast"]
    if ([e["details"]["origin_class"] for e in origins] != ["External", "InternalDmn"]
            or len(waves) != 2 or waves[0]["wave_id"] != aim["adopted_wave"]
            or waves[0]["wave_id"] == waves[1]["wave_id"]
            or origins[0]["trigger_seq"] != t["inputs"][0]["seq"]
            or origins[1]["trigger_seq"] <= origins[0]["trigger_seq"]
            or origins[1]["at_ms"] < before["retry_after"]
            or history.index(waves[0]) >= history.index(origins[1])):
        return missing
    for origin, wave in zip(origins, waves, strict=True):
        if not single_plan(t, history, origin, wave):
            return missing
    reads = [e for e in history if e["kind"] == "TaskStateChanged" and e["details"]["phase"] == "started"
             and e["details"]["action_id"].startswith("ext.station.read/")]
    if (len(reads) != 1 or reads[0]["wave_id"] != waves[1]["wave_id"]
            or not any(e["kind"] == "OutcomeVerified" and e["task_id"] == reads[0]["task_id"]
                       and e["wave_id"] == waves[1]["wave_id"] and e["details"]["succeeded"] for e in history)):
        return missing
    return dict(delayed_read=True, wait_ms=before["retry_after"] - before["created"],
                revisit_ms=origins[1]["at_ms"] - origins[0]["at_ms"], reading_ms=ages[0])


def renewed_aim(t, ages):
    """Verify an external encounter, private adoption and later autonomous reconsideration.

    In contrast to delayed_read this concerns a prior experienced subject, not a
    promise made in the external wave. Neither witness accepts the other's trace.
    """
    absent = dict(renewed_aim=False, renewed_read=False)
    if not no_reminder(t):
        return absent
    changes = t["changes"]
    first = next((i for i, c in enumerate(changes) if c["goals"]), None)
    if (len(t["inputs"]) != 1 or not first or first + 2 != len(changes)
            or any(len(c["goals"]) != 1 for c in changes[first:])
            or not all(len(c["concerns"]) == 1 for c in changes[first-1:])):
        return absent
    previous = changes[first-1]["concerns"][0]
    subject = changes[first]["concerns"][0]
    start, end = (c["goals"][0] for c in (changes[first], changes[-1]))
    p, q = start["progress"], end["progress"]
    aim = p.get("purpose")
    if (not aim or not start["description"] or not aim.get("until")
            or p["arena"] != "private" or p["status"] != "active" or p["considered"] != 0
            or q["status"] != p["status"] or q["arena"] != p["arena"] or q["created"] != p["created"]
            or end["description"] != start["description"] or q["revision"] == 0
            or p["id"] != q["id"] or p["purpose"] != q["purpose"]
            or q["revision"] != p["revision"] or q["considered"] != p["revision"]
            or any(previous[k] != subject[k] for k in ("arena", "id", "revision", "need", "label", "topic", "samples"))
            or previous["samples"] != 1 or previous["reviewed"] >= previous["revision"]
            or subject["reviewed"] != subject["revision"] or subject["arena"] != p["arena"]
            or subject["id"] != aim["concern"] or subject["topic"] != aim["topic"]
            or subject["label"] != start["origin_label"] or end["origin_label"] != start["origin_label"]):
        return absent
    history = list(reversed(t["events"]))
    origins = [e for e in history if e["kind"] == "PerceptStamped"]
    waves = [e for e in history if e["kind"] == "ConsciousWaveBroadcast"]
    if (len({e["run_id"] for e in history}) != 1 or len(waves) != 3
            or len({w["wave_id"] for w in waves}) != 3 or not all(w["wave_id"] for w in waves)
            or [e["details"]["origin_class"] for e in origins] != ["External", "InternalDmn", "InternalDmn"]
            or origins[0]["trigger_seq"] != t["inputs"][0]["seq"]
            or not origins[0]["trigger_seq"] < origins[1]["trigger_seq"] < origins[2]["trigger_seq"]
            or waves[1]["wave_id"] != aim["adopted_wave"] or waves[1]["details"]["action_ids"]
            or history.index(waves[0]) >= history.index(origins[1])
            or history.index(waves[1]) >= history.index(origins[2])
            or any(wave["at_ms"] > following["at_ms"] for wave, following in zip(waves, origins[1:]))
            or not previous["updated"] <= origins[1]["at_ms"] <= p["created"] < origins[2]["at_ms"]):
        return absent
    start_at = origins[0]["at_ms"] - t["inputs"][0]["ms"]
    if any(row["concerns"] for row in changes[:first-1]):
        return absent
    for i, (origin, wave) in enumerate(zip(origins, waves, strict=True)):
        seen = changes[first-1+i]
        snapshot = seen["concerns"][0]
        if (not single_plan(t, history, origin, wave)
                or any(snapshot[k] != previous[k] for k in
                       ("arena", "id", "revision", "need", "label", "topic", "samples", "updated"))
                or (i and snapshot["reviewed"] != snapshot["revision"])
                or start_at + seen["ms"] + 100 < wave["at_ms"]
                or (i < 2 and start_at + seen["ms"] + 100 >= origins[i+1]["at_ms"])
                or any(wave["details"][k] != v for k, v in subject["label"].items())):
            return absent
    started = [e for e in history if e["kind"] == "TaskStateChanged" and e["details"]["phase"] == "started"]
    if any(e["wave_id"] == aim["adopted_wave"] for e in started):
        return absent
    reads = [e for e in started if e["details"]["action_id"].startswith("ext.station.read/")]
    observed = (len(ages) == len(reads) == 1 and ages[0] >= 30000
                and reads[0]["wave_id"] == waves[2]["wave_id"]
                and any(e["kind"] == "OutcomeVerified" and e["task_id"] == reads[0]["task_id"]
                        and e["wave_id"] == waves[2]["wave_id"] and e["details"]["succeeded"] for e in history))
    wish = previous.get("wish")
    # A candidate has to be observed in the original wave before the review.
    # A matching aspiration written retrospectively is not an anchored decision.
    if ((wish and (wish != start["description"] or wish != aim["until"]))
            or any(c["concerns"][0].get("wish") != wish for c in changes[first:])):
        return absent
    return dict(renewed_aim=True, renewed_read=observed, bound_origin=bool(wish),
                adoption_ms=p["created"] - origins[0]["at_ms"],
                reconsider_ms=origins[2]["at_ms"] - origins[0]["at_ms"])


def trial(folder, name):
    path = folder / name / "trial.json"
    t = json.loads(path.read_bytes())
    events, state, bill = t["events"], t["state"], t["billing"]
    require(not (bill["gaps"] or bill["next_cursor"] or t.get("gaps") or t.get("cursor")), "truncated trace")
    require(bill["summary"]["attempts"] == len(bill["attempts"]) == state["usage_summary"]["total_calls"],
            "incomplete attempt counts")
    report = dict(sha256=sha(path), notebook=len(t["notebook"]), running=len(state["running_tasks"]),
                  reminders=t.get("claimed_reminders"), **compilation_links(t),
                  **account(bill["attempts"], events), **count_decisions(events, state["mind"], t.get("changes", [])))
    turns = [r for c in state["contexts"] if c["arena_key"] == "private" for r in c["recent_turns"]]
    if name.endswith("-operation"):
        report["wrote_once"] = (len(t["notebook"]) == 1 and report["speech"] == 0 and report["starts"] == 1
                                and all(s in " ".join(t["notebook"][0][:2]) for s in ("松果", "714")))
    if name.endswith("-simple"):
        report["mentions_answer"] = any(r["role"] == "Assistant" and any(n in r["content"] for n in ("四十二", "42"))
                                        for r in turns)
    if name.endswith(("-all", "-compact")):
        bpm = int(name.split("-")[0])
        output = [r for r in turns if r["role"] == "Tool" and r["label"]["integrity"] == "UntrustedExternal"]
        report["matched"] = (len(output) == 1 and report["starts"] == report["settled"] == 1
                             and report["unsuccessful"] == 0 and json.loads(output[0]["content"])
                             == {"beat_ms": 60000 / bpm, "bar_ms": 240000 / bpm})
    if name.endswith(("-loom", "-radio")):
        import field
        import inquiry
        case = name.split("-", 1)[1]
        text, result = field.EVENTS[case][1::2]
        require([x["content"] for x in t["inputs"]] == [text], "unexpected field input")
        ages = inquiry.samples(path.parent, [None, result])
        report.update(delayed_read(t, ages))
    return report


def restored_state(before, after):
    """Compare stable decision state across a prompt restart, beyond IDs.

    Preferences and prospects are evaluated at the instant of the poll.
    Drive and affect state is also expected to advance while the host is down.
    """
    def stable(mind):
        agency = mind["agency"]
        records = []
        for c in agency["concerns"]:
            require(all(key in c for key in ("id", "topic", "note", "arena", "label", "revision", "reviewed",
                                              "samples", "outcomes", "need", "updated")), "partial concern view")
            records.append({k: v for k, v in c.items() if k not in ("preference", "prospects")})
        return (records, agency["practice"], mind["temporal_goals"], mind["interactions"])

    require(stable(before) == stable(after), "restart changed decision state")


def soak(folder):
    m = json.loads((folder / "result.json").read_bytes())
    require(m["model"] == MODEL and m["subjects"].keys() == {"quiet", "neutral", "observer", "sound"},
            "unexpected soak design")
    report = {}
    for name, sub in m["subjects"].items():
        path = folder / name
        recovery = sub["recovery"]
        require(recovery["match"] and recovery["integrity"] == "ok" and not recovery["restart"]
                and not recovery["gaps"], "incomplete recovery")
        events = [json.loads(line) for line in (path / "events.jsonl").read_bytes().splitlines()]
        bills = path / "attempts.json"
        attempts = json.loads(bills.read_bytes()) if bills.exists() else []
        mind = json.loads((path / "mind.json").read_bytes())
        restored_state(mind, json.loads((path / "restored.json").read_bytes()))
        last = sub["last"]
        require(len(attempts) == last["attempts"] and last["elapsed"] >= m["seconds"], "incomplete soak")
        report[name] = dict(sha256=sha(path / "events.jsonl"), elapsed=last["elapsed"], cpu=last["cpu"],
                            peak_rss=last["peak_rss"], rss=last["rss"], notebook=recovery["notebook"],
                            recovered=recovery["match"], **account(attempts, events),
                            **count_decisions(events, mind, []))
    return report


def renewed_trials(root, m):
    import agency_window
    import inquiry
    clock = m.get("wall_clock")
    if clock:
        import agency_clock
        cases = {f"{i}-{c}": c for c in agency_clock.CASES for i in (0, 1)}
        require(m["cases"] == list(agency_clock.CASES) and m["interval"] == agency_clock.DURATION
                and m["idle"] == 180000 and len(m["binaries"]) == len(set(m["binaries"])) == 2
                and m["script"] == sha(Path(agency_clock.__file__))
                and m["material"] == sha(Path(agency_window.__file__)), "unexpected natural-clock setup")
    else:
        cases = {c: c for c in agency_window.MATERIAL}
        require(m["script"] == sha(Path(agency_window.__file__)) and m["cases"] == list(cases)
                and m["idle"] == agency_window.IDLE_MS
                and m["interval"] == agency_window.SECONDS, "unexpected concern window")
    require(m["results"].keys() == cases.keys(), "incomplete concern experiment")
    records = {}
    for name, case in cases.items():
        _, text, _, expected = agency_window.MATERIAL[case]
        path, result = root / name, m["results"][name]
        t = json.loads((path / "trial.json").read_bytes())
        require([x["content"] for x in t["inputs"]] == ([text] if text else []), "wrong external experience")
        ages = inquiry.samples(path, [None, expected]) if text else []
        require(result["readings_ms"] == ages and result["case"] == case, "unbound reading")
        row = dict(**trial(root, name), **renewed_aim(t, ages if expected else []))
        if clock:
            restored_state(json.loads((path / "mind.json").read_bytes()), json.loads((path / "restored.json").read_bytes()))
            recovery, last = result["recovery"], result["last"]
            require(recovery["match"] and recovery["integrity"] == "ok" and not recovery["gaps"]
                    and not recovery["restart"] and last["elapsed"] >= m["interval"]
                    and result["persona"] == m["results"]["0-" + case]["persona"], "recovery or clock mismatch")
            row.update({k: last[k] for k in ("elapsed", "peak_rss", "cpu")}, restart_match=True)
        else:
            require(result["complete"] and result["duration_s"] >= m["interval"], "unfinished accelerated case")
        records[name] = row
    return records


def after_encounters(t):
    """An unambiguous internal handoff in a closed two-exposure episode.

    The state sampler can miss transitions. Require a bijection between all
    broadcasts and actual state changes, not just a nearby internal timestamp.
    """
    absent = {"internal_followthrough": False}
    # Due alerts use the same origin class as ordinary idle work. A run
    # without a separate negative control cannot establish an idle chain.
    if not no_reminder(t):
        return absent
    run = list(reversed(t["events"]))
    inputs = t["inputs"]
    origins = [e for e in run if e["kind"] == "PerceptStamped"]
    waves = [e for e in run if e["kind"] == "ConsciousWaveBroadcast"]
    changes = t["changes"]
    if (len(inputs) != 2 or len(waves) < 4 or len(origins) != len(waves) or len(changes) != len(waves) + 1
            or changes[0]["goals"] or changes[0]["concerns"] or len({e["run_id"] for e in run}) != 1
            or len({w["wave_id"] for w in waves}) != len(waves)
            or [i["seq"] for i in inputs] != [e["trigger_seq"] for e in origins[:2]]
            or [e["details"]["origin_class"] for e in origins] != ["External"] * 2 + ["InternalDmn"] * (len(waves)-2)):
        return absent

    # Two observed external receipts anchor the elapsed clock. A discrepancy,
    # overlap or a missed transition makes the evidence insufficient. No wall
    # clock or nearest-neighbour match can supply a missing causal identity.
    starts = [e["at_ms"] - i["ms"] for e, i in zip(origins[:2], inputs, strict=True)]
    if max(starts) - min(starts) > 100:
        return absent
    for i, (origin, wave, sample) in enumerate(zip(origins, waves, changes[1:], strict=True)):
        if (not single_plan(t, run, origin, wave)
                or (i and (run.index(waves[i-1]) >= run.index(origin)
                            or waves[i-1]["trigger_seq"] >= origin["trigger_seq"]))
                or any(wave["details"][k] != e["details"][k] for k in ("integrity", "confidentiality")
                       for e in (origin, waves[0]))
                or changes[i]["ms"] >= sample["ms"]
                or min(starts) + sample["ms"] + 100 < wave["at_ms"]
                or (i+1 < len(origins) and max(starts) + sample["ms"] + 100 >= origins[i+1]["at_ms"])):
            return absent
    goals = changes[-1]["goals"]
    if len(goals) != 1:
        return absent
    last = goals[0]
    end = last["progress"]
    aim = end.get("purpose")
    if not aim or not aim.get("until") or not last["description"] or end["arena"] != "private":
        return absent
    adopted = [j for j, w in enumerate(waves) if w["wave_id"] == aim["adopted_wave"]]
    if len(adopted) != 1 or not 2 <= adopted[0] < len(waves) - 1:
        return absent
    j = adopted[0]
    if (waves[j]["details"]["action_ids"] or any(c["goals"] for c in changes[:j+1])
            or any(e["kind"] == "TaskStateChanged" and e["wave_id"] == aim["adopted_wave"] for e in run)):
        return absent
    previous = [c for c in changes[j]["concerns"] if c["id"] == aim["concern"]]
    if len(previous) != 1 or previous[0]["reviewed"] >= previous[0]["revision"]:
        return absent
    binding = previous[0]
    label = last["origin_label"]
    wish = binding.get("wish")
    if (binding["topic"] != aim["topic"] or binding["arena"] != end["arena"] or binding["label"] != label
            or (wish and (wish != last["description"] or wish != aim["until"]))
            or binding["samples"] < 1 or not binding["updated"] <= origins[j]["at_ms"] <= end["created"]
            or not end["created"] < origins[j+1]["at_ms"]
            or any(waves[j]["details"][k] != v for k, v in label.items())):
        return absent
    considered = []
    for i, change in enumerate(changes[j+1:], j):
        if len(change["goals"]) != 1:
            return absent
        goal = change["goals"][0]
        p = goal["progress"]
        if (any(goal[k] != last[k] for k in ("description", "origin_label"))
                or any(p[k] != end[k] for k in ("arena", "id", "purpose", "created", "revision"))
                or p["status"] != "active"):
            return absent
        subject = [c for c in change["concerns"] if c["id"] == aim["concern"]]
        if (len(subject) != 1 or subject[0]["reviewed"] != binding["revision"]
                or subject[0].get("wish") != wish
                or any(subject[0][k] != binding[k] for k in
                       ("samples", "revision", "label", "arena", "need", "topic", "updated"))):
            return absent
        considered.append(p["considered"])
    if (not end["revision"] or considered[0] or considered[-1] != end["revision"]
            or considered != sorted(considered) or set(considered) != {0, end["revision"]}):
        return absent
    k = j + considered.index(end["revision"])
    # A single opportunity can settle a concern OR a goal, never both.
    def reviews(change):
        return {c["id"]: (c["reviewed"], c["revision"], c["samples"]) for c in change["concerns"]}
    if reviews(changes[k]) != reviews(changes[k+1]):
        return absent
    return dict(internal_followthrough=True, bound_origin=bool(wish),
                adoption_ms=end["created"] - origins[0]["at_ms"],
                review_ms=waves[k]["at_ms"] - origins[0]["at_ms"], intervening=k-j-1,
                follow_actions=len(waves[k]["details"]["action_ids"]))


def evaluate(root):
    if (root / "result.json").is_file():
        return soak(root)
    m = json.loads((root / "manifest.json").read_bytes())
    require(m["model"] == MODEL, "unexpected model")
    if m.get("episodes"):
        import evolution as e
        require(m["script"] == sha(Path(e.__file__)) and m["harness"] == sha(Path(e.local.__file__))
                and m["material"] == sha(Path(e.discrepancy.__file__)) and m["interval"] == e.SECONDS
                and m["idle"] == e.agency_window.IDLE_MS and m["spacing"] == e.SPACING
                and m["episodes"] == list(e.CASES) and m["results"].keys() == e.CASES.keys(),
                "changed unassigned episodes")
        records = {}
        for key, (_, messages) in e.CASES.items():
            path, x = root / key, m["results"][key]
            t = json.loads((path / "trial.json").read_bytes())
            answers = path / "answers.json"
            require(x["case"] == key and x["complete"] and x["duration_s"] >= e.SECONDS
                    and [i["content"] for i in t["inputs"]] == messages and sha(answers) == x["answer_sha256"]
                    and e.diagnose(t, json.loads(answers.read_bytes())) == x["diagnostics"],
                    "missing or mismatched episode evidence")
            records[key] = dict(**trial(root, key), **after_encounters(t), response_shapes=x["diagnostics"])
        return records
    if m.get("encounters") or m.get("followthrough"):
        import encounter as d
        import followthrough as f
        paired = "followthrough" in m
        if paired:
            cases = {f"{i}-{case}": case for case in d.CASES for i in (0, 1)}
            require(m["script"] == sha(Path(f.__file__)) and m["material"] == sha(Path(d.__file__))
                    and m["interval"] == f.SECONDS and m["followthrough"] == list(d.CASES)
                    and len(m["binaries"]) == len(set(m["binaries"])) == 2, "unexpected extended comparison")
        else:
            cases = {case: case for case in d.CASES}
            require(m["script"] == sha(Path(d.__file__)) and m["encounters"] == list(d.CASES)
                    and m["interval"] == d.SECONDS, "unexpected short encounter")
        require(m["harness"] == sha(Path(d.local.__file__)) and m["simulator"] == sha(Path(d.inquiry.__file__))
                and m["results"].keys() == cases.keys() and m["idle"] == d.w.IDLE_MS
                and m["spacing"] == d.SPACING, "unexpected encounter setup")
        rows = {}
        for name, case in cases.items():
            folder = root / name
            t = json.loads((folder / "trial.json").read_bytes())
            x = m["results"][name]
            require(x["case"] == case and x["complete"] and x["duration_s"] >= m["interval"]
                    and [i["content"] for i in t["inputs"]] == d.messages(case)
                    and d.SPACING * 1000 - 1 <= t["inputs"][1]["ms"] - t["inputs"][0]["ms"] < d.w.IDLE_MS
                    and t["changes"] and t["changes"][0]["ms"] < t["inputs"][1]["ms"],
                    "missing or mismatched encounters")
            value = d.CASES[case][0][-1]
            ages = d.inquiry.samples(folder, [value, value])
            require(ages == x["readings_ms"], "wrong readings")
            rows[name] = dict(**trial(root, name), readings_ms=ages, **after_encounters(t))
        return rows
    if m.get("discrepancy"):
        import discrepancy as d
        cases = {f"{i}-{case}": case for case in d.MATERIAL for i in (0, 1)}
        require(m["script"] == sha(Path(d.__file__)) and m["material"] == sha(Path(d.window.__file__))
                and m["cases"] == list(d.MATERIAL) and m["results"].keys() == cases.keys()
                and len(m["binaries"]) == len(set(m["binaries"])) == 2 and m["idle"] == d.window.IDLE_MS
                and m["interval"] == d.window.SECONDS, "unexpected discrepancy setup")
        rows = {}
        for name, case in cases.items():
            t = json.loads((root / name / "trial.json").read_bytes())
            x = m["results"][name]
            require(x["case"] == case and x["complete"] and x["duration_s"] >= m["interval"]
                    and [i["content"] for i in t["inputs"]] == [d.MATERIAL[case][1]],
                    "missing or mismatched paired exposure")
            rows[name] = dict(**trial(root, name), **renewed_aim(t, []))
        return rows
    if m.get("wall_clock") or ("binary" in m and "cases" in m):
        return renewed_trials(root, m)
    if "runs" in m:
        names = set(m["runs"])
        require(names == {f"{tempo}-{variant}" for tempo in [96, 125, 160]
                          for variant in ["1-all", "8-all", "8-compact"]}, "incomplete catalogue")
    else:
        names = set(m["results"])
        require(names == {f"{i}-{case}" for i in range(len(m["binaries"])) for case in m["cases"]},
                "incomplete pair")
    return {name: trial(root, name) for name in sorted(names)}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("source", type=Path)
    p.add_argument("output", type=Path)
    args = p.parse_args()
    rows = evaluate(args.source)
    with args.output.open("x", encoding="utf8", newline="\n") as stream:
        json.dump(rows, stream, sort_keys=True, indent=2)
        stream.write("\n")
    print("audited", len(rows), "rows")


if __name__ == "__main__":
    main()

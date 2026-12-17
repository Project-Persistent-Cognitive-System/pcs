"""M0 attempt accounting. Never assign a request from timestamp proximity or role."""
from collections import Counter, defaultdict
from math import ceil


def model_class(call):
    if call["protocol"] == "mock":
        return "mock"
    if call["protocol"] == "typesafe_jev":
        return "jev"
    return {"chat": "llm", "judge": "jev", "embedding": "embedding"}.get(
        call.get("model_kind"), "unknown")


def summarize(calls):
    if any(type(c["ok"]) is not bool or not c["protocol"] or not c["role"] for c in calls):
        raise ValueError("incomplete attempt telemetry")
    tokens = [c["tokens"] for c in calls if c["tokens"] is not None]
    if any(type(n) is not int or n < 0 for n in tokens):
        raise ValueError("invalid token receipt")
    durations = sorted(c["latency_ms"] for c in calls if c.get("latency_ms") is not None)
    return {
        "attempts": len(calls), "failed": sum(not c["ok"] for c in calls),
        "reported": len(tokens), "missing_receipts": len(calls) - len(tokens),
        "reported_tokens": sum(tokens) if tokens else None,
        "total_tokens": sum(tokens) if calls and len(tokens) == len(calls) else None,
        "latency_samples": len(durations),
        "p95_latency_ms": durations[ceil(len(durations) * .95) - 1] if durations else None,
        "roles": dict(Counter(c["role"] for c in calls)),
        "protocols": dict(Counter(c["protocol"] for c in calls)),
    }


def account(trace, rows):
    """Join after collecting the whole trace. A reserved wave may never be broadcast."""
    calls = [e for e in trace["events"] if e["kind"] == "attempt"]
    if not trace.get("attempt_observer") and not calls:
        return None
    turns = {(r["event"]["arena"], r["event"]["seq"]): r for r in rows}
    waves = {w["wave"]: key for key, r in turns.items() for w in r["waves"]}
    tasks = {t["result"]["task"]: (key, t["wave"]) for key, r in turns.items() for t in r["tasks"]}
    classes, logical = defaultdict(list), defaultdict(list)
    links = Counter()
    for call in calls:
        classes[model_class(call)].append(call)
        if call.get("logical_id"):
            logical[call["logical_id"]].append(call)
        wave, task = call.get("wave"), call.get("task")
        arena, seq = call.get("arena"), call.get("seq")
        candidates = set()
        if arena is not None and seq is not None:
            candidates.add((arena, seq))
        if wave in waves:
            candidates.add(waves[wave])
        if task in tasks:
            key, task_wave = tasks[task]
            candidates.add(key)
            if wave is not None and wave != task_wave:
                raise ValueError("attempt wave differs from task")
        if len(candidates) > 1 or any(
            (arena is not None and a != arena) or (seq is not None and n != seq)
            for a, n in candidates
        ):
            raise ValueError("conflicting attempt origins")
        key = next(iter(candidates), None)
        if key not in turns or (task is not None and task not in tasks):
            links["unlinked"] += 1
            continue
        turns[key]["attempts"].append(call)
        links["trigger" if seq is not None and arena is not None else "task_or_wave"] += 1
    known = sum(map(len, logical.values()))
    for group in logical.values():
        if len({(c["role"], c.get("arena"), c.get("seq"), c.get("task")) for c in group}) > 1:
            raise ValueError("logical request spans conflicting origins")
    return {
        **summarize(calls), "segments": trace["physical_segments"],
        "by_kind": {k: summarize(v) for k, v in sorted(classes.items())},
        "links": dict(links), "unlinked": links["unlinked"],
        "attempts_without_logical_id": len(calls) - known,
        "observed_logical_ids": len(logical) if known or not calls else None,
        "additional_attempts_with_same_id": known - len(logical) if known or not calls else None,
        "nonfirst_candidates": sum(c["fallback_index"] > 0 for c in calls)
                               if all(c.get("fallback_index") is not None for c in calls) else None,
    }

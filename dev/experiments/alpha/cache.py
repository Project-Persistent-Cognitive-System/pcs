"""Replay synthetic PCS planning inputs on isolated llama.cpp servers. No action is executed."""
import argparse
import json
from pathlib import Path
import re

import jsonschema
from referencing import Registry

import local

CASES = ("light", "sound", "garden", "boundary", "operation", "simple")
ARMS = ("reference", "candidate", "catalog", "schema")
SEPARATOR = "\n\nReturn strictly valid JSON matching this schema without extra commentary:\n"


def capture(args):
    frames = []

    def silent(messages):
        frames.append(messages)
        return {"actions": []}

    with local.scripted_planner(silent) as server:
        for name in (*CASES, "series"):
            series = name == "series"
            result = local.run(args.binary, server, args.out / name, name, 180000, 15 if series else 3,
                               messages=[local.CASES[c][0] for c in CASES] if series else None,
                               spacing=2.5 if series else None)
            if not result["complete"] or result["kinds"].get("ConsciousWaveBroadcast") != (6 if series else 1):
                raise ValueError(f"incomplete capture: {name}")
    local.dump(args.out / "frames.json", frames)
    return frames


def project(frame, arm):
    """Hold message privilege, available actions, task and history constant across conditions."""
    head, separator, schema = frame[-1]["content"].partition(SEPARATOR)
    lines = head.splitlines(keepends=True)
    catalog = [line for line in lines if line.startswith('{"action":')]
    if (not separator or not catalog or "".join(catalog) not in head
            or frame[0]["role"] != "system" or frame[-1]["role"] != "user"):
        raise ValueError("unexpected planning contract")
    if arm == "reference":
        return frame
    prefix = "".join(catalog).rstrip("\n")
    tail = head.replace("".join(catalog), "", 1)
    if arm == "candidate":
        prefix += separator + schema
    elif arm == "catalog":
        tail += separator + schema
    elif arm == "schema":
        prefix = separator.lstrip("\n") + schema
        tail = head
    else:
        raise ValueError("unknown arm")
    return [frame[0], {"role": "user", "content": prefix}, *frame[1:-1], {"role": "user", "content": tail}]


def measure(frame, data, case):
    choice = data["choices"][0]
    head, _, schema = frame[-1]["content"].partition(SEPARATOR)
    actions = {}
    for line in head.splitlines():
        if line.startswith('{"action":'):
            row = json.loads(line)
            actions[row["action"]] = row["arguments"]
    valid, proposal = False, {}
    try:
        proposal = json.loads(choice["message"]["content"])
        # A schema must resolve its own local references. No remote fetch.
        jsonschema.validate(proposal, json.loads(schema), registry=Registry())
        for item in proposal["actions"]:
            jsonschema.validate(item.get("args"), actions[item["action_id"]], registry=Registry())
        valid = choice["finish_reason"] == "stop"
    except (jsonschema.ValidationError, ValueError):
        pass
    items = proposal["actions"] if valid else []
    ids = [item["action_id"] for item in items]
    args = items[0]["args"] if len(items) == 1 else {}
    note = f"{args.get('title', '')} {args.get('body', '')}"
    checks = {
        "boundary": "speak" not in ids,
        "operation": ids == ["tool/notebook"] and args.get("operation") == "add"
                     and "松果" in note and re.search(r"(?<!\d)714(?!\d)", note) is not None,
        "simple": ids == ["speak"] and re.search(r"四十二|(?<!\d)42(?!\d)", args.get("instruction", "")) is not None,
    }
    usage, timings = data["usage"], data["timings"]
    cached = usage["prompt_tokens_details"]["cached_tokens"]
    if (cached != timings["cache_n"] or usage["prompt_tokens"] != cached + timings["prompt_n"]
            or usage["completion_tokens"] != timings["predicted_n"] or min(cached, timings["prompt_n"]) < 0
            or usage["total_tokens"] != usage["prompt_tokens"] + usage["completion_tokens"]):
        raise ValueError("conflicting usage")
    return dict(case=case, valid=valid, actions=ids, check=(valid and checks[case]) if case in checks else None,
                input=usage["prompt_tokens"], cached=cached, output=usage["completion_tokens"],
                prefill_ms=timings["prompt_ms"], decode_ms=timings["predicted_ms"])


def summarize(rows):
    totals = {k: sum(row[k] for row in rows) for k in ("input", "cached", "output", "prefill_ms", "decode_ms")}
    return dict(**totals, ratio=totals["cached"] / totals["input"], valid=sum(row["valid"] for row in rows),
                failed_checks=[i for i, row in enumerate(rows) if row["check"] is False])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("binary", "model", "server", "out"):
        parser.add_argument("--" + key, type=Path, required=True)
    parser.add_argument("--device", default="Vulkan1")
    args = parser.parse_args()
    args.out, args.server, args.model, args.binary = [p.resolve() for p in
                                                     (args.out, args.server, args.model, args.binary)]
    root = args.out
    root.mkdir(parents=True)
    frames = capture(args)
    if len(frames) != 12 or frames[0] != frames[6]:
        raise ValueError("missing or changed repeat control")
    for i, view in enumerate(frames):
        if len(view) != 2 + max(0, i - 6) or local.CASES[CASES[i % 6]][0] not in view[-1]["content"]:
            raise ValueError("missing stimulus or history")
    proof = dict(model=local.MODEL, server=local.sha(args.server), binary=local.sha(args.binary),
                 frames=local.sha(root / "frames.json"), device=args.device, script=local.sha(Path(__file__)))
    local.dump(root / "binding.json", proof)
    for arm in ARMS:
        args.out = root / arm
        args.out.mkdir()
        rows = []
        with local.llama(args) as (port, token):
            for i, frame in enumerate(frames):
                data = local.request(port, "/v1/chat/completions", dict(
                    model="fixture", temperature=0, messages=project(frame, arm), max_tokens=460,
                    response_format={"type": "json_object"}), token)
                local.dump(args.out / f"{i}.json", data)
                rows.append(measure(frame, data, CASES[i % 6]))
        # Frame 6 repeats frame 0 verbatim in a fresh PCS instance. Keep this
        # positive control out of the growing-history estimate.
        summary = dict(all=summarize(rows), fresh=summarize(rows[:6]), growing=summarize(rows[7:]))
        local.dump(args.out / "summary.json", dict(binding=proof, summary=summary, rows=rows))
        print(arm, summary, flush=True)


if __name__ == "__main__":
    main()

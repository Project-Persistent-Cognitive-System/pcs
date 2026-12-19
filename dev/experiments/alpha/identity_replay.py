"""Audit paired origins and replay identity hypotheses through a restart.

Runs without credentials or paid requests. Unlike identity.py the first planning
answer here is a replay of one previously captured proposal, not a new decision.
"""
import argparse
import json
import os
from pathlib import Path
import secrets
import sys
import tempfile
from types import SimpleNamespace
from unittest.mock import patch

import identity
from identity_holdout import HOLDOUT
import local
from smoke import check, eventually

sys.path.insert(0, str(local.DEV / "experiments/plugin-v2"))
from identity_contract import anchor, arena


def elsewhere(messages):
    text = messages[-1]["content"]
    block = text.partition("<elsewhere>\n")[2].partition("</elsewhere>")[0]
    return [json.loads(x) for x in block.splitlines()]


def audit(before, after, index):
    old, new = elsewhere(before["frame"]), elsewhere(after["frame"])
    check(not before["saved"] and not before["offered"] and after["offered"], "wrong arms")
    check([v["said"] for v in old] == [v["said"] for v in new] and
          before["targets"] == after["targets"], "different conversations")
    check([v.get("ref") for v in new] == [1, 2, 3], "source references unavailable")
    order = ["east", "west"][::(-1 if index % 2 else 1)]
    order.insert(index % 3, order[0])
    origins = {}
    for j, (item, current) in enumerate(zip(old, new)):
        name = order[j]
        guest = "guest" + str(order[:j].count(name))
        scope = arena("trial-" + name, name, "trial", "direct", guest)
        check(current["where"] == "场域 " + scope and item["where"].endswith(scope)
              and item["speaker"] == anchor(scope, guest), "different source or leaked name")
        origins[j + 1] = scope
    prediction = json.loads(after["answer"]).get("identity") if after["valid"] else None
    if not prediction:
        check(not after["saved"], "unproposed attribution")
        return None
    check(len(after["saved"]) == 1, "missing or duplicate report")
    saved = after["saved"][0]
    check(prediction["same"] == saved["same"] and len({e["event"] for e in saved["pair"]}) == 2,
          "wrong judgment or repeated origin")
    check({w["arena"] for w in saved["pair"]} == {origins[prediction[k]] for k in ("left", "right")},
          "misattributed source")
    return "same" if saved["same"] else "different"


def restart(binary, root, row):
    """Reload the saved database, then capture two subsequent planning requests."""
    address, token = local.port(), secrets.token_hex(32)
    views = []
    with local.scripted_planner(lambda m: views.append(m) or {"actions": []}) as (port, key):
        config = root / "config"
        runtime = (local.DEV / "config/runtime.toml").read_text("utf-8")
        check(runtime.count("127.0.0.1:8787") == 1, "unexpected template")
        (config / "runtime.toml").write_text(
            runtime.replace("127.0.0.1:8787", f"127.0.0.1:{address}"), encoding="utf-8")
        (config / "models.toml").write_text(local.routes(port), encoding="utf-8")
        with local.child([binary, "--config", config, "--no-persist-control-token"], root, root / "restart.log",
                         PCS_CONTROL_TOKEN=token, PCS_FIXTURE_LOCAL=key, RUST_LOG="warn") as app:
            local.wait(app, lambda: local.request(address, "/api/v1/state", token=token))
            for scope, trigger in [("private", "天渐渐暗下来了。今晚有什么还值得留意的？"),
                                   ("public", "今天的活动结束了，大家还有什么建议？")]:
                local.request(address, "/api/v1/control/percept",
                              {"arena_key": scope, "content": trigger}, token)
                eventually("plan after restart", lambda: next(
                    (m for m in views if trigger in m[-1]["content"] and identity.MARK in m[-1]["content"]), None))
    check(len(views) == 2, "unexpected extra planning")
    previous, now = elsewhere(row["frame"]), elsewhere(views[0])
    check([(x["said"], x["ref"]) for x in previous] == [(x["said"], x["ref"]) for x in now],
          "missing evidence on restart")
    readings = [(x["ref"], x["prior"]["ref"], x["prior"]["impression"]) for x in now if "prior" in x]
    if row["saved"]:
        claim = json.loads(row["answer"])["identity"]
        check(len(readings) == 1 and set(readings[0][:2]) == {claim["left"], claim["right"]}
              and readings[0][2] == ("曾疑为同一人" if claim["same"] else "曾有不同人的线索"),
              "prior missing or wrong after restart")
    else:
        check(not readings, "invented prior")
    public = views[1][-1]["content"]
    history = json.dumps(views[1], ensure_ascii=False)
    check(not any(s in history for s in ["<elsewhere>", *[x["said"] for x in previous]]) and '"prior"' not in public
          and "identity" not in json.loads(public.rpartition(identity.MARK)[2])["properties"],
          "cross-scope disclosure")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--choice-c", type=Path, help="Replay the separately captured C proposals in a C host")
    parser.add_argument("--compare", type=Path, nargs=2, required=True, metavar=("BEFORE", "AFTER"))
    args = parser.parse_args()
    binary = args.binary.resolve(strict=True)
    before, after = args.compare
    os.environ["PCS_TEST_TEMPLATES"] = str(local.DEV / "config")
    manifest = json.loads((after / "manifest.json").read_bytes())
    check(manifest["backend"] == "deepseek-flash" and manifest["script"] == local.sha(Path(identity.__file__)),
          "wrong model or fixture")
    if args.choice_c is None:
        check(manifest["binary"] == local.sha(binary), "wrong host for observed replay")
    else:
        import identity_choice
    cases = identity.CASES if manifest["cases"] == {k: list(v) for k, v in identity.CASES.items()} else HOLDOUT
    check(manifest["cases"] == {k: list(v) for k, v in cases.items()}, "unrecognized case set")
    identity.CASES = cases
    probes = set()
    counts = {"same": 0, "different": 0, "abstained": 0, "wrong": 0}
    print("Replay host", local.sha(binary), flush=True)
    for i, case in enumerate(cases):
        a, b = [json.loads((root / f"{case}.json").read_bytes()) for root in (before, after)]
        expected = cases[case][0]
        observed = audit(a, b, i)
        if args.choice_c is None:
            if not b["valid"] or (observed or "unknown") != expected or expected in probes:
                continue
            source, frame = b, b["frame"]
        else:
            source = json.loads((args.choice_c / f"{case}.json").read_bytes())
            frame, _ = identity_choice.rewrite(b["frame"], "C")
            check(source.get("frame", frame) == frame, "wrong C input")
        with tempfile.TemporaryDirectory(prefix="pcs-identity-") as tmp:
            root = Path(tmp)
            fixture = {k: source[k] for k in ("answer", "model", "usage", "finish")}
            with patch.object(identity, "real_model", return_value=fixture) as replay:
                replayed = identity.exercise(SimpleNamespace(provider_config=object()), binary, root, case, i)
                replay.assert_called_once()
            check(replayed["valid"] and replayed["frame"] == frame, "changed replay frame or answer")
            result = audit(a, replayed, i)
            if args.choice_c is None:
                check(observed == result, "changed projection in observed replay")
                for old, new in zip(b["saved"], replayed["saved"], strict=True):
                    for x, y in zip(old["pair"], new["pair"], strict=True):
                        check(all(x[k] == y[k] for k in ("arena", "actor", "event")), "origins changed")
            claim = json.loads(source["answer"]).get("identity")
            correct_pair = not claim or sorted((claim["left"], claim["right"])) == b["targets"]
            if result and (not correct_pair or result != expected):
                counts["wrong"] += 1
            else:
                counts[result or "abstained"] += 1
            print("PASS replay", case, result, flush=True)
            if expected not in probes and correct_pair and (result or "unknown") == expected:
                restart(binary, root, replayed)
                probes.add(expected)
                print("PASS projection after restart and public exclusion", case, flush=True)
    print("PASS paired origins, event and attribution checks", len(cases), flush=True)
    print("Replayed controls only", counts)
    print("No eligible observed replay:", sorted({"same", "different", "unknown"} - probes))


if __name__ == "__main__":
    main()

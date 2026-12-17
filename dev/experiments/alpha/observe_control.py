"""Paired host check with identical scripted choices. No real model, no tool use."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from functools import partial
import json
from pathlib import Path

from audit import require, trial
import appraisal
import discrepancy
import evolution
import local
import observe


THOUGHTS = (("屋檐维护", "屋檐下有碎泥和羽毛，我在意屋檐是否要维护。"),
            ("燕子筑巢", "老师拍到了小燕子，我在意这窝燕子。"))
REASONS = ("这次先放一下，过往判断并不可靠。", "这回我决定暂不继续。")


def run(root, binary, arm):
    views = []

    def response(messages):
        text = messages[-1]["content"]
        fields = json.loads(text.rpartition(appraisal.MARK)[2])["required"]
        views.append(messages)
        i = len(views) - 1
        if i < 2 and fields == ["actions"]:
            topic, note = THOUGHTS[i]
            return dict(actions=[], thought=dict(topic=topic, note=note, need="certainty", lean="approach"))
        require(i in (2, 3) and fields == observe.REVIEW, "unexpected scripted request")
        return dict(adopt=False, reason=REASONS[i - 2])

    bio, articles = evolution.CASES["swifts-known"]
    with local.scripted_planner(response) as service:
        result = local.run(binary, service, root / arm, arm, appraisal.window.IDLE_MS, observe.SECONDS,
                           partial(discrepancy.prepare, identity=bio), articles, sample_agency=True,
                           spacing=evolution.SPACING)
    local.dump(root / arm / "views.json", views)
    report = trial(root, arm)
    t = json.loads((root / arm / "trial.json").read_bytes())
    require(result["complete"] and not result["goals"] and not report["starts"] and not report["failed"]
            and report["plans"] == report["linked_plans"] == report["llm"] == len(views) == 4
            and report["samples"] == report["reviewed"] == report["concerns"] == 2, "different trajectory")
    flow = [e["details"] for e in reversed(t["events"]) if e["kind"] == "AgencyDecision"]
    require([d["disposition"] for d in flow] == ["recorded", "recorded", "offered", "declined",
                                                 "offered", "declined"], "different decisions")
    keys = [d["concern_id"] for d in flow]
    require(keys[0] != keys[1] and keys[2] == keys[3] and keys[4] == keys[5]
            and set(keys[:2]) == set(keys[2:]), "unbound review")
    first = keys[:2].index(keys[2])
    original = THOUGHTS[first][1]
    require(original in views[2][-1]["content"], "first review missing its observation")
    later = views[3][-1]["content"]
    require(THOUGHTS[1 - first][1] in later, "second review missing its observation")
    return dict(binary=local.sha(binary), trial=report["sha256"], views=local.sha(root / arm / "views.json"),
                first_review=first, prior_in_second=original in later, reason_in_second=REASONS[0] in later,
                scripted=report["llm"], judge_mock=report["judge_mock"], vector_mock=report["vector_mock"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, nargs=2, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    root = args.out.resolve()
    root.mkdir(parents=True)
    paths = [p.resolve() for p in args.binary]
    require(local.sha(paths[0]) != local.sha(paths[1]), "expected different builds")
    with ThreadPoolExecutor(max_workers=2) as pool:
        before, after = pool.map(partial(run, root), paths, ("before", "after"))
    first, second = [json.loads((root / arm / "views.json").read_bytes()) for arm in ("before", "after")]
    note = THOUGHTS[before["first_review"]][1]
    text = first[3][-1]["content"]
    expected = dict(first[3][-1], content=text.replace(REASONS[0], note))
    matched = (text.count(REASONS[0]) == 1 and first[:3] == second[:3]
               and [*first[3][:-1], expected] == second[3])
    local.dump(root / "summary.json", dict(script=local.sha(Path(__file__)), before=before,
                                           after=after, only_prior_changed=matched))
    require(before["first_review"] == after["first_review"], "different review order")
    require(before["reason_in_second"] and not before["prior_in_second"]
            and after["prior_in_second"] and not after["reason_in_second"], "no separation")
    require(matched, "change outside the prior of the first reviewed concern")


if __name__ == "__main__":
    main()

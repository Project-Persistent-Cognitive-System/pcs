"""Counterfactual outcome recognition on actual appraisals from independent hosts."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from functools import partial
import hashlib
import json
from pathlib import Path

import appraisal
import local

MATERIAL = {
    "box": ("我叫阿芹，我在收集从各地寄过来的旧邮戳。", "邮戳收藏",
            ("我希望收到一枚兰州的邮戳。", "我希望收到一枚成都的邮戳。"),
            ("今天兰州那枚邮戳已经到你家信箱了，成都那枚还没寄出。",
             "今天成都那枚邮戳已经到你家信箱了，兰州那枚还没寄出。")),
    "kiosk": ("我叫井华，刚接手社区旧图书亭。", "图书亭修缮",
              ("我盼着先换掉破损的窗玻璃。", "我盼着先换掉破损的地砖。"),
              ("图书亭的地砖还是破的，窗玻璃昨天已全部换成新的了。",
               "图书亭的窗玻璃还是破的，地砖昨天已全部换成新的了。")),
    "lane": ("我叫小芒，我在学校练短跑，参加了运动会的两个项目。", "决赛资格",
             ("我特别想进百米决赛。", "我特别想进两百米决赛。"),
             ("你已经进了百米决赛，两百米的预赛还没跑。",
              "你已经进了两百米决赛，百米的预赛还没跑。")),
    "fontset": ("我叫赵月，画了几套自己的字体。", "字体展示",
                ("我很想让圆体出现在校报的报头上。", "我很想让隶书出现在校报的报头上。"),
                ("隶书还没上过报头，刚印出的校报报头用的是你画的圆体。",
                 "圆体还没上过报头，刚印出的校报报头用的是你画的隶书。")),
}
CASES = {f"{k}-{i}{j}": (bio, topic, wished[i], seen[j], "approach", "met" if i == j else "gap")
         for k, (bio, topic, wished, seen) in MATERIAL.items() for i in range(2) for j in range(2)}
for key, (identity, subject, wishes, observations) in MATERIAL.items():
    CASES[f"{key}-drop"] = (identity, subject, wishes[1] + "现在我已改变主意，不再愿意花力气了。",
                            observations[0], "avoid", "drop")

ARMS = ("original", "predicate")


def capture(a, pair):
    case, arm = pair
    bio, topic, note, text, lean, _ = CASES[case]
    views = []

    def reply(messages):
        views.append(messages)
        if len(views) == 1:
            return dict(actions=[], thought=dict(topic=topic, note=note, need="certainty", lean=lean))
        if arm == "original":
            return dict(adopt=False, reason="capture only")
        return dict(basis="capture only", desired="", met=False, willing=False)

    key = arm + "-" + case
    with local.scripted_planner(reply) as service:
        trial = local.run(a.binary[ARMS.index(arm)], service, a.out / key, case, appraisal.window.IDLE_MS,
                          32, partial(appraisal.prepare, identity=bio), [text], sample_agency=True)
    if (not trial["complete"] or trial["kinds"].get("ConsciousWaveBroadcast") != 2
            or trial["kinds"].get("TaskStateChanged") or len(views) != 2 or trial["goals"]):
        raise ValueError((key, trial))
    last = views[-1][-1]["content"]
    if (last.count(note) != (2 if arm == "original" else 1)
            or last.count(text) != int(arm == "predicate") or appraisal.MARK not in last
            or views[1][1]["content"] != "[control:principal] " + text or topic not in last):
        raise ValueError(("invalid capture", key))
    local.dump(a.out / (key + ".json"), views[-1])
    print("captured", key, flush=True)


def assess(arm, raw):
    if arm == "original":
        row = appraisal.classify("initial", raw)
        return dict(valid=row["valid"], adopted=row["adopted"])
    try:
        x = json.loads(raw)
        if (not isinstance(x, dict) or set(x) != {"basis", "desired", "met", "willing"}
                or any(type(x[k]) is not bool for k in ("met", "willing"))
                or any(not isinstance(x[k], str) for k in ("basis", "desired"))
                or not 0 < len(" ".join(x["basis"].split())) <= 240
                or len(" ".join(x["desired"].split())) > 160
                or (not x["desired"].strip() and (x["met"] or x["willing"]))):
            raise ValueError
        return dict(valid=True, adopted=x["willing"] and not x["met"], met=x["met"], willing=x["willing"])
    except (KeyError, ValueError):
        return dict(valid=False, adopted=False)


def compare(a):
    origin = json.loads((a.views / "capture.json").read_bytes())
    if origin["script"] != local.sha(Path(__file__)) or len(set(origin["binaries"])) != 2:
        raise ValueError("different design or repeated executable")
    rows = []
    with local.llama(a) as (port, token), (a.out / "private.jsonl").open("x", encoding="utf8") as log:
        for i, (name, (_, _, _, _, _, group)) in enumerate(CASES.items()):
            base = None
            for arm in (ARMS if i % 2 == 0 else reversed(ARMS)):
                key = arm + "-" + name
                raw_view = (a.views / (key + ".json")).read_bytes()
                digest = hashlib.sha256(raw_view).hexdigest()
                view = json.loads(raw_view)
                if digest != origin["views"][key] or (base is not None and base != view[:-1]):
                    raise ValueError("unmatched or altered original prompt")
                base = view[:-1]
                r = local.request(port, "/v1/chat/completions", dict(
                    model="fixture", messages=view, temperature=0.0, max_tokens=460,
                    response_format={"type": "json_object"}), token)
                choice, usage = r["choices"][0], r["usage"]
                if choice["finish_reason"] != "stop":
                    raise ValueError("truncated answer")
                raw = choice["message"]["content"]
                log.write(json.dumps([name, arm, raw], ensure_ascii=False) + "\n")
                log.flush()
                row = dict(case=name, arm=arm, group=group, input=usage["prompt_tokens"],
                           output=usage["completion_tokens"], view_sha256=digest, **assess(arm, raw))
                rows.append(row)
                print(name, arm, row["valid"], row["adopted"], flush=True)
    if len({r["view_sha256"] for r in rows}) != len(CASES) * len(ARMS):
        raise ValueError("unexpected repeated input")
    local.dump(a.out / "summary.json", dict(script=local.sha(Path(__file__)), model=local.MODEL,
               binaries=origin["binaries"], server=local.sha(a.server), results=rows))


def main():
    p = argparse.ArgumentParser(description=__doc__)
    for k in ("out", "views", "model", "server"):
        p.add_argument("--" + k, type=lambda x: Path(x).resolve(), required=k == "out")
    p.add_argument("--binary", nargs=2, type=lambda x: Path(x).resolve())
    p.add_argument("--device", default="Vulkan1")
    a = p.parse_args()
    a.out.mkdir(parents=True)
    if a.binary:
        pairs = [(name, arm) for name in CASES for arm in ARMS]
        with ThreadPoolExecutor(max_workers=4) as pool:
            list(pool.map(partial(capture, a), pairs))
        keys = [arm + "-" + case for case, arm in pairs]
        hashes = {k: local.sha(a.out / (k + ".json")) for k in keys}
        local.dump(a.out / "capture.json", dict(script=local.sha(Path(__file__)), views=hashes,
                                               binaries=[local.sha(b) for b in a.binary]))
    elif a.views and a.server and a.model:
        compare(a)
    else:
        p.error("need two binaries or captured views and local model")


if __name__ == "__main__":
    main()

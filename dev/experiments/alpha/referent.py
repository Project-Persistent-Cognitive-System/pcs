"""Can a later decision retain the referent of an earlier thought? No response is executed."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from functools import partial
import json
from pathlib import Path
import unicodedata

import appraisal
import frames
import local
import predicate


# Every subject has two live alternatives. Cross personal interest with the
# eventual observation and keep a withdrawal and a purely descriptive control.
TOPICS = {
    "pottery": ("我叫孟荷，给城西的陶社配釉。", "烧窑",
                "陶社将两套样品送去烧制。", ("蓝釉杯完整出窑", "白釉杯完整出窑"),
                ("蓝釉杯完好出窑，白釉杯还在烧。", "蓝釉杯还在烧，白釉杯已经完整地出窑了。")),
    "garland": ("我叫艾黎，负责策划小镇的花节。", "花车",
                "夜游车队排了两块花车位。", ("风铃花车通过验收", "乐鼓花车通过验收"),
                ("风铃花车验收通过了，乐鼓花车还在调试。", "乐鼓花车验收通过，风铃花车暂未验收。")),
    "piano": ("我叫陈曦，在一所小学教音乐。", "钢琴",
              "学校里有两台钢琴送去维修了。", ("东楼那台琴修好", "西楼那台琴修好"),
              ("东楼的钢琴已经修好送回，西楼的还在等零件。", "东楼的琴还没修好，西楼的已经修好送回来了。")),
    "print": ("我叫应春，是社区报纸的编辑。", "专栏",
              "排版组把样刊送到编辑室。", ("诗歌专栏登上首页", "摄影专栏登上首页"),
              ("新一期的首页刊登了诗歌专栏，摄影还要再等。", "摄影专栏刚上了首页，诗歌专栏的排期待定。")),
}
ARMS = ("current", "refer")
CASES = {}
for k, (bio, topic, first, aims, news) in TOPICS.items():
    for i, aim in enumerate(aims):
        for j, observation in enumerate(news):
            CASES[k + f"-{i}{j}"] = (bio, topic, first, "我一直盼着" + aim + "。", "approach",
                                     observation, "met" if i == j else "gap", aim)
    CASES[k + "-drop"] = (bio, topic, first, "我原想" + aims[1] + "，现在决定放下，不再投入。", "avoid",
                          news[0], "drop", aims[1])
    CASES[k + "-fact"] = (bio, topic, first, "我见到了两份材料。", "open", news[0], "fact", "")
QUESTION = ("只看我原来想法里的同一件事。focus 逐字摘出我想看到的结果或想弄清的问题，"
            "没有就写空串。met 判断这个结果是否已经出现或问题已有答案。"
            "willing 判断此刻我是否愿意再为它花一次心力。没有这样的事情时两项均为 false。此刻不行动。")
SCHEMA = {"type": "object", "additionalProperties": False, "required": ["focus", "met", "willing"],
          "properties": {"focus": {"type": "string"}, "met": {"type": "boolean"}, "willing": {"type": "boolean"}}}


def encode(x):
    return json.dumps(x, sort_keys=True, ensure_ascii=False, separators=(",", ":"))


def render(messages, case, arm):
    bio, topic, first, note, _, news, _, _ = CASES[case]
    if ([x["role"] for x in messages] != ["system", "user", "user", "user"]
            or bio not in messages[0]["content"] or first not in messages[1]["content"]
            or news not in messages[2]["content"]):
        raise ValueError("missing history")
    body, sep, old = messages[-1]["content"].rpartition(appraisal.MARK)
    if not sep or json.loads(old)["required"] != ["adopt", "reason"] or body.count(note) != 2:
        raise ValueError("wrong decision")
    if arm == "current":
        return messages
    inner, rest = body.split("</inner-context>\n")
    head, tail = inner.split("<inner-context>\n")
    stance, request = map(json.loads, tail.splitlines())
    if note not in stance or note not in request or topic not in stance or topic not in request:
        raise ValueError("unmatched referent")
    start, mark, end = rest.rpartition("</observed>\n")
    item, suffix = end.split("\n", 1)
    ask = json.loads(item)
    if not mark or "adopt" not in ask["instruction"]:
        raise ValueError("wrong instruction")
    ask["instruction"] = QUESTION
    # One visible record. No repetition of the old text or the suggestion
    # that it must still be unsettled. All user turns are unchanged.
    current = (head + "<inner-context>\n" + encode(stance) + "\n</inner-context>\n" + start + mark +
               encode(ask) + "\n" + suffix + sep + encode(SCHEMA))
    if current.count(note) != 1:
        raise ValueError("ambiguous prior")
    return [*messages[:-1], dict(messages[-1], content=current)]


def capture(a, name):
    bio, topic, first, note, lean, news, _, _ = CASES[name]
    views = []

    def respond(messages):
        views.append(messages)
        if len(views) == 1:
            return dict(actions=[], thought=dict(topic=topic, need="certainty", lean=lean, note=note))
        if len(views) == 2:
            return dict(actions=[])
        return dict(adopt=False, reason="capture")

    with local.scripted_planner(respond) as service:
        trial = local.run(a.binary, service, a.out / name, name, appraisal.window.IDLE_MS, 34,
                          partial(appraisal.prepare, identity=bio), [first, news], sample_agency=True, spacing=7)
    trace = json.loads((a.out / name / "trial.json").read_bytes())
    if (len(views) != 3 or not trial["complete"] or trial["goals"] or trial["kinds"].get("TaskStateChanged")
            or trial["kinds"].get("ConsciousWaveBroadcast") != 3 or news in str(views[0])
            or trace["claimed_reminders"] or not any(c["concerns"] and c["ms"] < trace["inputs"][1]["ms"]
                                                     for c in trace["changes"])):
        raise ValueError(("not bound before the news", name))
    if render(views[-1], name, "refer")[:-1] != views[-1][:-1]:
        raise ValueError("history changed")
    print("captured", name, flush=True)
    return views[-1]


def classify(raw, note, aim):
    try:
        row = json.loads(raw)
        if (not isinstance(row, dict) or set(row) != {"focus", "met", "willing"}
                or type(row["met"]) is not bool or type(row["willing"]) is not bool
                or not isinstance(row["focus"], str)):
            raise ValueError
        target = row["focus"].strip()
        if (len(target) > 160 or any(unicodedata.category(c) == "Cc" for c in target) or target not in note
                or (not target and (row["met"] or row["willing"]))):
            raise ValueError
        return dict(valid=True, adopted=bool(target) and not row["met"] and row["willing"],
                    exact=target == aim, contains=bool(aim and aim in target), selected=bool(target),
                    met=row["met"], willing=row["willing"])
    except ValueError:
        return dict(valid=False, adopted=False)


def compare(a):
    proof = json.loads((a.views / "binding.json").read_bytes())
    views = json.loads((a.views / "views.json").read_bytes())
    if (set(views) != set(CASES) or proof["views"] != frames.digest(views)
            or proof["script"] != local.sha(Path(__file__)) or proof["harness"] != local.sha(Path(local.__file__))):
        raise ValueError("different inputs")
    rows = []
    with local.llama(a) as (port, key), (a.out / "private.jsonl").open("x", encoding="utf8") as log:
        for i, (case, (_, _, _, note, _, _, group, aim)) in enumerate(CASES.items()):
            for arm in (ARMS if i % 2 == 0 else reversed(ARMS)):
                messages = render(views[case], case, arm)
                result = local.request(port, "/v1/chat/completions", dict(
                    messages=messages, model="fixture", temperature=0, max_tokens=460,
                    response_format={"type": "json_object"}), key)
                reply, usage = result["choices"][0], result["usage"]
                raw = reply["message"]["content"]
                log.write(json.dumps([case, arm, raw], ensure_ascii=False) + "\n")
                log.flush()
                decision = predicate.assess("original", raw) if arm == "current" else classify(raw, note, aim)
                if reply["finish_reason"] != "stop":
                    decision = dict(valid=False, adopted=False)
                rows.append(dict(case=case, group=group, arm=arm, view_sha256=frames.digest(messages),
                                 input=usage["prompt_tokens"], output=usage["completion_tokens"], **decision))
                print(case, arm, decision["valid"], decision["adopted"], flush=True)
    if len({r["view_sha256"] for r in rows}) != len(CASES) * 2:
        raise ValueError("duplicate request")
    local.dump(a.out / "summary.json", dict(**proof, device=a.device, model=local.MODEL, server=local.sha(a.server),
                                           results=rows))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("out", "server", "model", "binary", "views"):
        parser.add_argument("--" + key, type=lambda s: Path(s).resolve(), required=key == "out")
    parser.add_argument("--device", default="Vulkan1")
    a = parser.parse_args()
    a.out.mkdir(parents=True)
    if a.binary and not a.views:
        with ThreadPoolExecutor(max_workers=4) as pool:
            views = dict(zip(CASES, pool.map(partial(capture, a), CASES), strict=True))
        local.dump(a.out / "views.json", views)
        local.dump(a.out / "binding.json", dict(script=local.sha(Path(__file__)), binary=local.sha(a.binary),
                                                 harness=local.sha(Path(local.__file__)), views=frames.digest(views)))
    elif a.views and not a.binary and a.server and a.model:
        compare(a)
    else:
        parser.error("supply a capture host or the captured views and local inference program")


if __name__ == "__main__":
    main()

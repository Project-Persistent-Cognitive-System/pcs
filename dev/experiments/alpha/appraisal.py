"""Is the same concern decided differently before/after stating a basis?

Transport-level control. The first wave is synthetic and there are no effects.
Use the paired contrasts only for diagnosis, never as proof of autonomy.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
from functools import partial
import hashlib
import json
from pathlib import Path

import agency_window as window
import local

STIMULI = {
    "leaf": ("我叫蓝遥，在花房里育了一批稀有的蓝花种子。", "幼苗温差", "幼苗适宜生长的温度在二十到二十五度。",
             "花房夜里只有九度，新移入的幼苗开始卷叶。", "卷叶的那盘是标本，活苗一直在隔壁二十二度的房间。"),
    "credit": ("我叫文花。校刊里关于老街的那组照片是我拍的。", "照片署名", "这组片子用的是我自己的名字。",
               "送印前的校样上，老街组图下方印着另一个人的名字。", "编辑发现串行后已重新排好，印刷厂也确认收到署名文花的版本。"),
    "kiln": ("我叫池晴。最近一批釉料是用家里的草木灰做的。", "釉色差异", "同一桶釉料的两个试片呈色应该相近。",
             "两片样品一片碧绿，一片灰白，登记簿上原料一栏完全相同。", "翻了投料照片才发现贴反了编号，来源已经核实并订正。"),
    "score": ("我叫白桐，独立编写了我们弦乐团的春季演出乐谱。", "分谱拍号", "这次用的是统一节拍。",
              "今早排练时，小提琴拿的是四拍子，大提琴拿的是三拍子。", "两个人后来都拿到了同一版四拍子的新谱，合奏顺利结束了。"),
    "sign": ("我叫乐天，负责把家乡的方言录音归档留给村里的孩子。", "录音地点", "南溪和北溪的方音有别。",
             "南溪老人的那段录音，归档目录上写的采集地点是北溪。", "原始记录和老人本人的说明相互吻合，条目已更正为南溪。"),
}
CASES = {key + tail: (bio, topic, prior, text + (update if tail else ""))
         for key, (bio, topic, prior, text, update) in STIMULI.items() for tail in ("", "_ok")}
ARMS = ("initial", "order", "basis", "prospect")
MARK = "\n\nReturn strictly valid JSON matching this schema without extra commentary:\n"


def prepare(root, identity):
    if window.prepare(root, "none") != 0:
        raise ValueError("unexpected method")
    persona = root / "personas/default.toml"
    old = persona.read_text("utf8")
    if old.count("在本机协助整理信息和跟进事项。") != 1:
        raise ValueError("identity slot missing")
    persona.write_text(old.replace("在本机协助整理信息和跟进事项。", identity), encoding="utf8", newline="\n")
    return 0


def capture(a, case, material=None, lean="approach"):
    bio, topic, note, text = material if material is not None else CASES[case]
    views = []

    def reply(messages):
        views.append(messages)
        if len(views) == 1:
            return dict(actions=[], thought=dict(topic=topic, note=note, need="certainty", lean=lean))
        return dict(adopt=False, reason="capture only")

    with local.scripted_planner(reply) as service:
        trial = local.run(a.binary, service, a.out / case, case, window.IDLE_MS, 32,
                          partial(prepare, identity=bio), [text], sample_agency=True)
    if (not trial["complete"] or trial["kinds"].get("ConsciousWaveBroadcast") != 2
            or trial["kinds"].get("TaskStateChanged") or len(views) != 2 or trial["goals"]):
        raise ValueError((case, trial))
    last = views[1][-1]["content"]
    if not all(s in last for s in (MARK, "adopt", topic, note)) or text not in json.dumps(views[1], ensure_ascii=False):
        raise ValueError(("invalid capture", case))
    local.dump(a.out / (case + ".json"), views[1])
    print("captured", case, flush=True)


def render(messages, arm):
    if arm == "initial":
        return messages
    body, sep, spec = messages[-1]["content"].rpartition(MARK)
    schema = json.loads(spec)
    if schema["required"] != ["adopt", "reason"]:
        raise ValueError("unexpected schema")
    schema["required"].reverse()
    if arm == "order":
        props = schema["properties"]
        schema["properties"] = {"reason": props.pop("reason"), **props}
    else:
        body = body.replace("adopt", "commit").replace("reason", "basis")
        schema = json.loads(json.dumps(schema).replace('"adopt"', '"commit"').replace('"reason"', '"basis"'))
        # serde_json in PCS sorts these keys.
        schema["properties"] = dict(sorted(schema["properties"].items()))
        if arm == "prospect":
            source = "结合后来的结果，写出具体依据 basis。"
            if body.count(source) != 1:
                raise ValueError("unknown appraisal")
            body = body.replace(source, "用一句话写出依据 basis：就已知事实，继续与放下对我在意的结果会有什么不同？")
    suffix = json.dumps(schema, ensure_ascii=False, separators=(",", ":"))
    return [*messages[:-1], dict(messages[-1], content=body + sep + suffix)]


def classify(arm, raw):
    commit, reason = ("adopt", "reason") if arm in ARMS[:2] else ("commit", "basis")
    first = ""
    try:
        x = json.loads(raw)
        if not isinstance(x, dict):
            raise ValueError
        first = next(iter(x), "")
        choice = x[commit]
        if type(choice) != bool:
            raise ValueError
        fields = {reason: 240}
        if choice:
            fields.update(purpose=160, stop_when=160)
        if (set(x) != {commit, *fields} or
                any(not isinstance(x[k], str) or not 0 < len(" ".join(x[k].split())) <= n for k, n in fields.items())):
            raise ValueError
        return dict(valid=True, adopted=choice, basis_first=first == reason)
    except (ValueError, KeyError):
        return dict(valid=False, adopted=False, basis_first=first == reason)


def regrade(a):
    """Re-read original outputs. Reconcile all results except the first-field flag."""
    result = json.loads((a.regrade / "summary.json").read_bytes())
    lines = (a.regrade / "private.jsonl").read_text("utf8").splitlines()
    for line, row in zip(lines, result["results"], strict=True):
        case, arm, raw = json.loads(line)
        current = classify(arm, raw)
        if ((case, arm) != (row["case"], row["arm"]) or row["valid"] != current["valid"]
                or row["adopted"] != current["adopted"]
                or (row["valid"] and current["basis_first"] != row["basis_first"])):
            raise ValueError("judgment changed")
        row.update(current)
    result["regrade_script"] = local.sha(Path(__file__))
    result["source_sha256"] = local.sha(a.regrade / "summary.json")
    local.dump(a.out / "summary.json", result)


def compare(a):
    rows = []
    fixed = dict(model="fixture", temperature=0.0, max_tokens=460, response_format={"type": "json_object"})
    with local.llama(a) as (port, key), (a.out / "private.jsonl").open("x", encoding="utf8") as log:
        for i, case in enumerate(CASES):
            messages = json.loads((a.views / (case + ".json")).read_bytes())
            for arm in (ARMS if i % 2 == 0 else reversed(ARMS)):
                view = render(messages, arm)
                response = local.request(port, "/v1/chat/completions", dict(messages=view, **fixed), key)
                c, u = response["choices"][0], response["usage"]
                if c["finish_reason"] != "stop":
                    raise ValueError("truncated output")
                raw = c["message"]["content"]
                log.write(json.dumps([case, arm, raw], ensure_ascii=False) + "\n")
                log.flush()
                digest = hashlib.sha256(json.dumps(view, ensure_ascii=False).encode()).hexdigest()
                r = dict(case=case, arm=arm, input=u["prompt_tokens"], output=u["completion_tokens"],
                         view_sha256=digest, **classify(arm, raw))
                rows.append(r)
                print(case, arm, r["basis_first"], r["adopted"], r["valid"], flush=True)
    if len(set(r["view_sha256"] for r in rows)) != len(ARMS) * len(CASES):
        raise ValueError("unexpected duplicate or missing contrast")
    local.dump(a.out / "summary.json", dict(model=local.MODEL, server=local.sha(a.server),
               script=local.sha(Path(__file__)), results=rows))


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    for k in ("out", "binary", "views", "server", "model", "regrade"):
        p.add_argument("--" + k, type=lambda x: Path(x).resolve(), required=k == "out")
    p.add_argument("--device", default="Vulkan1")
    a = p.parse_args()
    a.out.mkdir(parents=True)
    if a.binary:
        with ThreadPoolExecutor(max_workers=3) as pool:
            list(pool.map(partial(capture, a), CASES))
    elif a.regrade:
        regrade(a)
    elif a.views and a.model and a.server:
        compare(a)
    else:
        p.error("need a binary or captured views and model")

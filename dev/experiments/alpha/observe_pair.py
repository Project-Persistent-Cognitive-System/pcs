"""Replay matched appraisals without submitting responses to PCS.

Capture mode uses real host serialization and scripted prior choices. Replay
also includes unedited review contexts from observe.py. A rewording changes
only part of instruction, leaving schema, history and request settings intact.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
from difflib import SequenceMatcher
from functools import partial
import hashlib
import json
from pathlib import Path
import unicodedata

import appraisal
from audit import require
import evolution
import local
import observe
import referent


SCRIPTED = tuple(k for k in referent.CASES if k.startswith(("pottery-", "piano-")))
PREFIX = "先前的想法可能有误，"
REMAINDER = "记下、说过和真正办到各不相同。结合后来的结果，写出具体依据 reason。"
ARMS = {
    "original": PREFIX + REMAINDER,
    "omit": REMAINDER,
    "neutral": "对照原先在意的事和后来发生的事，写出影响我判断的具体依据 reason。",
}


def digest(item):
    return hashlib.sha256(json.dumps(item, ensure_ascii=False, separators=(",", ":")).encode()).hexdigest()


def capture(a):
    with ThreadPoolExecutor(max_workers=4) as pool:
        views = dict(zip(SCRIPTED, pool.map(partial(referent.capture, a), SCRIPTED), strict=True))
    local.dump(a.out / "views.json", views)
    local.dump(a.out / "binding.json", dict(binary=local.sha(a.binary), script=local.sha(Path(__file__)),
               views=digest(views), harness=local.sha(Path(local.__file__)), fixture=local.sha(Path(referent.__file__))))


def render(request, arm):
    messages = request["messages"]
    body, sep, schema = messages[-1]["content"].rpartition(appraisal.MARK)
    require(sep and json.loads(schema)["required"] == observe.REVIEW, "appraisal schema changed")
    line = observe.only((x for x in body.splitlines() if x.startswith('{"instruction":')), "appraisal instruction")
    instruction = json.loads(line)["instruction"]
    source, target = ARMS["original"], ARMS[arm]
    require(instruction.count(source) == body.count(source) == 1, "missing or ambiguous source")
    updated = body.replace(source, target)
    require(updated.count(target) == 1 and updated.replace(target, source) == body, "history or settings changed")
    message = dict(messages[-1], content=updated + sep + schema)
    return dict(request, messages=[*messages[:-1], message]), instruction.replace(source, target)


def cases(a):
    live = json.loads((a.live / "manifest.json").read_bytes())
    proof = json.loads((a.views / "binding.json").read_bytes())
    views = json.loads((a.views / "views.json").read_bytes())
    require(live["model"] == local.MODEL and live["server"] == local.sha(a.server)
            and live["device"] == a.device and live["binary"] == proof["binary"]
            and proof["harness"] == live["sources"]["local"] == local.sha(Path(local.__file__))
            and proof["fixture"] == local.sha(Path(referent.__file__))
            and list(live["results"]) == list(observe.CASES) and proof["views"] == digest(views)
            and list(views) == list(SCRIPTED), "different experiment or incomplete inputs")
    checked = observe.recheck(a.live)
    local.dump(a.out / "recheck.json", checked)
    templates = []
    for name, row in live["results"].items():
        path = a.live / name
        report = checked["results"][name]
        require(row["duration_s"] >= live["seconds"] and report["linked_plans"] == report["plans"]
                and not report["unbroadcast"] and report["all_starts_settled"], "incomplete live observations")
        answers = json.loads((path / "answers.json").read_bytes())
        for stage in report["decisions"]:
            if request := stage.get("request"):
                original = json.loads((path / (request + ".json")).read_bytes())
                require(original["model"] == "fixture" and not original.get("stream"), "unexpected model")
                templates.append({k: v for k, v in original.items() if k != "messages"})
                answer = observe.only((x for x in answers if x["sha256"] == request), "original reply")
                yield f"{name}-{stage['seq']}", "live", original, answer["answer"]
    require(templates and all(t == templates[0] for t in templates), "no common request settings")
    for name in SCRIPTED:
        # Only the earlier observation(s) and capture sentinel are scripted.
        # Use the very same inference settings as the real model requests.
        messages = referent.render(views[name], name, "current")
        yield name, referent.CASES[name][-2], dict(templates[0], messages=messages), None


def overlap(text, other):
    return SequenceMatcher(None, text, other, autojunk=False).find_longest_match().size


def assess(answer, instruction, news):
    status = evolution.cause(answer)
    valid = status in ("positive", "negative")
    item = json.loads(answer["answer"]) if valid else {}
    if valid and any(unicodedata.category(c) == "Cc" for k in ("purpose", "reason", "stop_when")
                     for c in " ".join((item.get(k) or "").split())):
        valid, status = False, "invalid_phrase"
    reason = item.get("reason", "")
    shared = overlap(reason, instruction)
    return dict(valid=valid, status=status, schema_valid=valid and all(v is not None for v in item.values()),
                adopt=item["adopt"] if valid else None, instruction_match=shared, copied=shared >= 8,
                news_match=overlap(reason, news))


def compare(a):
    inputs = list(cases(a))
    rows = []
    with local.llama(a) as (port, key), (a.out / "private.jsonl").open("x", encoding="utf8") as log:
        for i, (name, group, source, live) in enumerate(inputs):
            order = list(ARMS)
            offset = i % len(order)
            order = order[offset:] + order[:offset]
            if i // len(order) % 2:
                order.reverse()
            news = (referent.CASES[name][5] if group != "live"
                    else evolution.CASES[name.rsplit("-", 1)[0]][1][-1])
            require(any(news in m["content"] for m in source["messages"][:-1]), "missing observation")
            for arm in order:
                body, question = render(source, arm)
                response = local.request(port, "/v1/chat/completions", body, key)
                choice, usage = response["choices"][0], response["usage"]
                raw = choice["message"]["content"]
                answer = dict(fields=observe.REVIEW, finish=choice["finish_reason"], answer=raw)
                log.write(json.dumps([name, arm, answer, usage], ensure_ascii=False) + "\n")
                log.flush()
                result = dict(case=name, group=group, arm=arm, source_sha256=digest(source),
                              body_sha256=digest(body), response_sha256=digest(raw),
                              input=usage["prompt_tokens"], output=usage["completion_tokens"],
                              identical_live=(raw == live) if arm == "original" and live is not None else None,
                              **assess(answer, question, news))
                rows.append(result)
                print(name, arm, result["status"], result["instruction_match"], flush=True)
    require(len({r["body_sha256"] for r in rows}) == len(inputs) * len(ARMS), "duplicate or missing contrast")
    local.dump(a.out / "summary.json", dict(script=local.sha(Path(__file__)), model=local.MODEL,
               server=local.sha(a.server), device=a.device, host_manifest=local.sha(a.live / "manifest.json"),
               scripted_manifest=local.sha(a.views / "binding.json"), arms=ARMS, results=rows,
               replies=local.sha(a.out / "private.jsonl"), recheck=local.sha(a.out / "recheck.json")))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("out", "binary", "views", "live", "server", "model"):
        parser.add_argument("--" + key, type=lambda s: Path(s).resolve(), required=key == "out")
    parser.add_argument("--device", default="Vulkan1")
    a = parser.parse_args()
    if a.binary and not any((a.views, a.live, a.server, a.model)):
        a.out.mkdir(parents=True)
        capture(a)
    elif not a.binary and all((a.views, a.live, a.server, a.model)):
        a.out.mkdir(parents=True)
        compare(a)
    else:
        parser.error("provide --binary to capture or --views --live --server --model to replay")


if __name__ == "__main__":
    main()

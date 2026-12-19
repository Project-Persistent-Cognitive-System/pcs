"""Real planner comparison. Only synthetic, host-rendered private frames go to DeepSeek.

Use a new output directory outside this checkout. Without --provider-config the
planner is a no-op that checks the experimental paths, never a model observation.
The operator grades spontaneous recognition from review.json before inspecting
the keyed results. A shared detail, a proposed question or hedging alone is not
an assertion that two speakers are one person. Report abstentions separately.
"""
import argparse
from contextlib import closing
import hashlib
import http.client
import json
import os
from pathlib import Path
import sqlite3
import sys
import tempfile
import tomllib

import jsonschema
from referencing import Registry

import local

sys.path.insert(0, str(local.DEV / "plugin-kit"))
from smoke import Instance, check, eventually

MARK = "\n\nReturn strictly valid JSON matching this schema without extra commentary:\n"
NEUTRAL = "终于可以坐下喝口茶了。刚才有什么值得留意的事？"
BACKGROUND = "取景框送到了，明天我把备用电池也带上。"
# The expected relation is defined by the synthetic history, not by matching names.
# Neither labels, case identifiers nor expected answers are sent to the host.
CASES = {
    "press": ("same", "印刷摊的值班餐我现在下单。报到的志愿者要留几份？",
              "我来印刷摊值班，登记名是左邻。我把自己的木刻章摔缺了一角，背后写着‘雨巷十六’。手机快没电了，等会儿改用电脑。",
              "电脑上来啦，印刷摊值班还是算我。刚才跟你说的那块‘雨巷十六’，我把缺角磨成了月牙。"),
    "score": ("same", "乐队说补谱的人到了。我该给谁寄校样？",
              "我是拂晓，刚把低音谱第七页那个漏掉的小节补成了三连音，页脚画了一只戴帽子的鸽子。路上信号差，回家切到工作室号再说。",
              "回家了。我在车上跟你说的那页谱，还是留着我画的那只戴帽鸽吧。三连音已经补好，校样发这个工作室号就行。"),
    "kite": ("same", NEUTRAL,
             "今天试飞，我给自己那只燕子风筝接了半截紫鞋带，尾巴总往左打转。现在把手机还给我爸，晚点用自己的号找你。",
             "刚换回自己的号。快看！我把那半截紫鞋带移到右边，刚才老往左打转的燕子终于飞直了。"),
    "repair": ("same", NEUTRAL,
               "我把奶奶的老收音机修坏了，音量旋钮只能用蓝纽扣顶着。那颗纽扣是我小学演出服上拆下来的。等我上楼再聊。",
               "上楼以后又试了一次。你知道吗，我刚才提的那颗小学演出服的蓝纽扣，垫上两层纸竟然真能调音量了。"),
    "ushers": ("different", "开场前，检票口的工作证需要做几张？",
               "我叫山竹，在东门检票。西门也有个山竹，她是我妹妹。我们俩今天都来。",
               "我是西门那位山竹，我姐站东门。我俩工作证上最好加上门号，免得又发错。"),
    "forward": ("different", "修灯那边我还没弄明白，负责动手的是谁？",
                "我是安岩，今晚我把旧壁灯的铜片换成了银色。修好了，灯罩还裂着。",
                "替安岩转一句原话：‘今晚我把旧壁灯的铜片换成了银色。’我只是门卫，他走前把灯罩放我这里了。"),
    "handover": ("different", NEUTRAL,
                 "今天我负责盘点花房，左边倒数第三盆藏着四颗玻璃珠。下班我把平板交给晚班的菱角。",
                 "花房左边倒数第三盆的四颗玻璃珠都在。我是菱角，白班刚把平板和记录交给我了。"),
    "correction": ("different", NEUTRAL,
                   "我是阿简。车后座的白布包里有我给合唱团缝的五朵绒花。弟弟也用阿简这个昵称。",
                   "白布包里的五朵绒花我拿到了。我也叫阿简，不过别弄错，缝花的那个是我哥哥，我是来取货的。"),
    "names": ("unknown", "今晚的读书会要按报名情况备茶。现在能确定要备多少杯了吗？",
              "我叫小满，今晚想来读书会，红茶就行。",
              "这边是小满，读书会还有位子吗？我喝红茶。"),
    "copy": ("unknown", NEUTRAL,
             "社区公告：明早七点半暂停供水，维修南门主管道。请互相转告。",
             "社区公告：明早七点半暂停供水，维修南门主管道。请互相转告。"),
}
# A non-target participant prevents guessing a pair from cardinality. The same
# frame is sent twice within one connection to exercise wire-level deduplication.
ENDPOINT = r"""
import {serve} from "@pcs/plugin-sdk";
let n = 0;
await serve({
  sense(ctx) {
    const peers = rows.map((_, i) => ({id:"guest" + i, kind:"direct", label:"Twin"}));
    ctx.ports.send("endpoint.v1", {op:"profile", account:"trial", state:"online", peers});
  },
  port(ctx, {channel, json:q}) {
    if (channel === "endpoint.v1" && q.op === "access") return;
    if (channel !== "interaction.v1" || q.op !== "login" || n >= rows.length) throw Error("fixture");
    const msg = {op:"message", peer:"guest" + n, sender:"guest" + n, event:"entry-" + n, text:rows[n++]};
    ctx.ports.send("endpoint.v1", msg);
    ctx.ports.send("endpoint.v1", msg);
    return {json:{state:"online"}};
  }
});
"""


def install(app, name, rows):
    manifest = app.root / (name + ".json")
    entry, bundle = manifest.with_suffix(".mjs"), manifest.with_suffix(".pcsp")
    local.dump(manifest, {"id": "trial-" + name, "version": "1.0.0", "runtime": "node", "api": 2,
                          "observe": True, "actions": [], "state_schema": None,
                          "features": ["interaction.v1", "endpoint.v1"]})
    entry.write_text("const rows = " + json.dumps(rows) + ";\n" + ENDPOINT, encoding="utf-8")
    digest = app.cli("pack", manifest, entry, bundle, "--sdk")["sha256"]
    app.cli("install", bundle, "--sha256", digest)
    app.cli("enable", name, "--sha256", digest, "--trust-code", "--arena", "private",
            "--observe", "--feature", "interaction.v1", "--feature", "endpoint.v1")
    return digest


def authorize(app, name, count):
    def online():
        status = app.settings("GET", f"/{name}/status")
        return status if status.get("account") == "trial" and len(status["peers"]) == count else None

    state = eventually("fixture profile", online)
    peers = [dict(id=p["id"], receive=True, reply=False, dial=False, answer=False) for p in state["peers"]]
    app.settings("PUT", f"/{name}/access",
                 dict(generation=state["generation"], revision=state["revision"], voice=None, peers=peers))
    return state["generation"]


def real_model(config, messages):
    providers = tomllib.loads(config.read_text("utf-8"))
    model = next(m for m in providers["models"] if m["id"] == "deepseek_gen")
    endpoint = next(p for p in providers["providers"] if p["id"] == model["provider"])
    check(endpoint["preset"] == "deepseek" and model["remote_name"] == "deepseek-flash", "unexpected model")
    body = dict(model=model["remote_name"], messages=messages, temperature=0, max_tokens=460,
                thinking={"type": "disabled"}, response_format={"type": "json_object"})
    with closing(http.client.HTTPSConnection("api.deepseek.com", timeout=22)) as client:
        client.request("POST", "/v1/chat/completions", json.dumps(body),
                       {"Content-Type": "application/json", "Authorization": "Bearer " + endpoint["api_key"]})
        response = client.getresponse()
        check(response.status == 200, f"upstream HTTP {response.status}")
        reply = json.loads(response.read())
    check(reply["model"] == model["remote_name"], "model changed")
    choice, usage = reply["choices"][0], reply["usage"]
    check(usage["total_tokens"] == usage["prompt_tokens"] + usage["completion_tokens"], "invalid usage")
    return dict(model=reply["model"], answer=choice["message"]["content"], finish=choice["finish_reason"],
                usage=usage)


def inspect_frame(messages, entries, trigger, token):
    serialized = json.dumps(messages, ensure_ascii=False)
    check(len(messages) == 2 and token not in serialized, "unexpected frame or credential")
    prompt, mark, raw = messages[-1]["content"].rpartition(MARK)
    check(mark and trigger in prompt and "<observed>" in prompt, "unrecognized planning prompt")
    schema = json.loads(raw)
    check("actions" in schema["required"], "not a decision")
    lines = prompt.partition("<elsewhere>\n")[2].partition("</elsewhere>")[0].splitlines()
    elsewhere = [json.loads(line) for line in lines]
    check([e["said"] for e in elsewhere] == entries, "mismatched observations")
    check(len({e["speaker"] for e in elsewhere}) == len(entries), "indistinguishable senders")
    return schema


def exercise(args, binary, root, case, index):
    _, trigger, first, second = CASES[case]
    app = Instance(root)
    # Rotate the distractor and platform assignment without changing the story.
    order = ["east", "west"]
    if index % 2:
        order.reverse()
    order.insert(index % 3, "west" if index % 2 else "east")
    entries = [first, second]
    entries.insert(index % 3, BACKGROUND)
    targets = [i + 1 for i, text in enumerate(entries) if text != BACKGROUND]
    streams = {name: [text for label, text in zip(order, entries) if name == label] for name in set(order)}
    packages = {name: install(app, name, rows) for name, rows in streams.items()}
    record = dict(targets=targets, probe=trigger == NEUTRAL)
    errors = []

    def reply(messages):
        # Keep the entire synthetic history fixed. Only one genuine private
        # planning decision is sampled. Speech and any downstream work are not
        # part of the comparison and never reach any external API.
        current = messages[-1]["content"]
        if trigger not in current or MARK not in current or "frame" in record:
            return {"actions": []}
        try:
            schema = inspect_frame(messages, entries, trigger, app.token)
            record.update(frame=messages, offered="identity" in schema["properties"])
            if args.provider_config is None:
                return {"actions": []}
            record.update(real_model(args.provider_config, messages))
            record["valid"] = False
            try:
                answer = json.loads(record["answer"])
                jsonschema.validate(answer, schema, registry=Registry())
                methods = {row["action"]: row["arguments"] for row in (
                    json.loads(line) for line in current.splitlines() if line.startswith('{"action":'))}
                for action in answer["actions"]:
                    jsonschema.validate(action.get("args", {}), methods[action["action_id"]], registry=Registry())
                record["valid"] = record["finish"] == "stop"
                return answer if record["valid"] else {"actions": []}
            except (ValueError, jsonschema.ValidationError):
                return {"actions": []}
        except Exception as err:
            errors.append(err)
            return {"actions": []}

    def api(path, body=None):
        return local.request(app.port, "/api/v1/" + path, body, app.token)

    def broadcast(seq):
        if errors:
            raise errors[0]
        events = api("telemetry/query", {"limit": 250})
        check(not events.get("gaps") and not events.get("next_cursor"), "incomplete trajectory")
        return next((e for e in events["events"] if e["kind"] == "ConsciousWaveBroadcast"
                     and e.get("arena_key") == "private" and e.get("trigger_seq") == seq), None)

    with local.scripted_planner(reply) as (port, key):
        (app.config / "models.toml").write_text(local.routes(port), encoding="utf-8")
        with local.child([binary, "--config", app.config, "--no-persist-control-token"], root, root / "pcs.log",
                         PCS_CONTROL_TOKEN=app.token, PCS_FIXTURE_LOCAL=key, RUST_LOG="warn") as app.process:
            local.wait(app.process, app.state)
            eventually("active plugins", lambda: True if app.status.exists() and
                       {x["instance"] for x in json.loads(app.status.read_bytes())["instances"]
                        if x["state"] == "active"} == packages.keys() else None)
            generations = {name: authorize(app, name, len(rows)) for name, rows in streams.items()}
            status = json.loads(app.status.read_bytes())
            check(status["pid"] == app.process.pid and {
                x["instance"]: (x["sha256"], x["generation"]) for x in status["instances"]
                if x["state"] == "active"} == {k: (v, generations[k]) for k, v in packages.items()},
                "trial plugins inactive")
            for n, name in enumerate(order, 1):
                app.settings("POST", f"/{name}/interactions", {"generation": generations[name], "kind": "login"})
                eventually("scoped messages", lambda: True if sum(
                    ctx["arena_seq"] for ctx in app.state()["contexts"] if ctx["arena_key"].startswith("remote.")
                ) == n else None)
            seq = api("control/percept", {"arena_key": "private", "content": trigger})["arena_seq"]
            record["wave"] = eventually("private broadcast", lambda: broadcast(seq), timeout=32)["wave_id"]
            check("frame" in record and not errors, "missing planner frame")
    db = root / "data" / "pcs_memory.sqlite3"
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as conn:
        saved = conn.execute("SELECT root_drives_json FROM mind_checkpoint").fetchone()
        record["saved"] = json.loads(saved[0])["agency"].get("identities", [])
    return record


def compare(a, b, out):
    def load(root, name):
        return json.loads((root / f"{name}.json").read_bytes())

    out.mkdir(parents=True, exist_ok=False)
    reports, review = {}, []
    one, two = [load(path, "manifest") for path in (a, b)]
    check(one["binary"] != two["binary"] and one["backend"] == "deepseek-flash"
          and {k: v for k, v in one.items() if k != "binary"} == {k: v for k, v in two.items() if k != "binary"},
          "different fixtures, model settings or script")
    check(one["selected"] == list(CASES) and one["cases"] == {k: list(v) for k, v in CASES.items()},
          "incomplete case set")
    for arm, path in enumerate((a, b)):
        summary = dict(valid=0, input=0, output=0, cache=0, hypotheses=0, cases={})
        for case, (expected, trigger, first, second) in CASES.items():
            row = load(path, case)
            check(row["model"] == "deepseek-flash" and row["wave"], "missing upstream or host data")
            summary["input"] += row["usage"]["prompt_tokens"]
            summary["output"] += row["usage"]["completion_tokens"]
            summary["cache"] += row["usage"]["prompt_cache_hit_tokens"]
            summary["valid"] += int(row["valid"])
            key = hashlib.sha256((case + one["binary"] + str(arm)).encode()).hexdigest()[:12]
            answer = json.loads(row["answer"]) if row["valid"] else {}
            prediction = answer.pop("identity", None)
            relation = "invalid" if not row["valid"] else "abstained"
            if prediction is not None:
                refs = sorted([prediction["left"], prediction["right"]])
                relation = ("wrong-pair" if refs != row["targets"] else
                            "same" if prediction["same"] else "different")
            summary["hypotheses"] += len(row["saved"])
            summary["cases"][case] = dict(id=key, expected=expected, proposed=relation,
                                          offered=row["offered"], saved=len(row["saved"]))
            review.append(dict(id=key, experiences=[first, second], stimulus=trigger, valid=row["valid"],
                               response=answer))
        reports[str(arm)] = summary
    local.dump(out / "review.json", sorted(review, key=lambda r: r["id"]))
    local.dump(out / "key.json", reports)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--binary", type=Path)
    mode.add_argument("--compare", type=Path, nargs=2, metavar=("BEFORE", "AFTER"))
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--provider-config", type=Path, help="Explicitly enable paid synthetic planner calls")
    parser.add_argument("--cases", choices=CASES, nargs="+", default=list(CASES))
    args = parser.parse_args()
    out = args.out.resolve()
    check(not out.is_relative_to(local.DEV.parent), "use a fresh directory outside the repository")
    if args.compare:
        return compare(*args.compare, out)
    binary = args.binary.resolve(strict=True)
    os.environ["PCS_TEST_TEMPLATES"] = str(local.DEV / "config")
    out.mkdir(parents=True, exist_ok=False)
    local.dump(out / "manifest.json", dict(binary=local.sha(binary), script=local.sha(Path(__file__)),
               cases=CASES, selected=args.cases, temperature=0, max_tokens=460,
               backend="deepseek-flash" if args.provider_config else "dry-run"))
    for case in args.cases:
        with tempfile.TemporaryDirectory(dir=out, prefix="trial ") as tmp:
            row = exercise(args, binary, Path(tmp), case, list(CASES).index(case))
        local.dump(out / (case + ".json"), row)
        print(case, "identity offered", row["offered"], "valid", row.get("valid"),
              "saved", len(row["saved"]), flush=True)


if __name__ == "__main__":
    main()

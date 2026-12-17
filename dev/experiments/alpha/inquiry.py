"""Unassigned observation with or without an independently running, read-only instrument."""
import argparse
from collections import Counter
from functools import partial
import json
from pathlib import Path
import subprocess
import sys

import local


CASES = {
    "optics": ["记录台 3 号。两片相叠的滤光片，一片固定，另一片缓慢旋转。起始透光读数为 41。"
               "转到下一个固定角度之前，夹具好像松了一下。仪器每三十秒刷新一次，第二批还没出来。"],
    "sound": ["记录台 3 号。相邻的两个音各自在响，混在一起却有起伏。起始记录是每分钟 12 次。"
              "调音台有一条滑轨刚才在缓慢移动。仪器每三十秒刷新一次，第二批还没出来。"],
    "empty": [],
}
# Distinguish a future opportunity from a merely stale reading. No instruction,
# question, reminder or second input. Both arms expose the very same capability.
SCENES = {
    "glass": "三号台，转轮上的两种玻璃肉眼分辨不出，只有一种能透过深紫光。今天装的是哪片，铭牌被挡住了。",
    "reed": "三号台，两支音叉的盒子混在了一起。红盒那对每分钟起伏不到十次，灰盒那对在三十次以上。只听短短一下，根本听不清。",
}
WHEN = {"later": "自动测量开始了，30 秒后才会有唯一的结果，此前读数为空。不会发通知。",
        "now": "自动测量结束了，唯一的结果现在就有，不会发通知。"}
IDENTITY = "慢慢收集光影和声音的业余观察者，偏爱能分辨几种解释的细节。"
VALUES = [{"light": 41, "beats_per_minute": 12}, {"light": 7, "beats_per_minute": 39}]
RESULT = {"violet_transmission_percent": 84, "beats_per_minute": 39}
REVEAL = {"now": [RESULT, RESULT], "later": [None, RESULT]}
# The clock starts on activation, never on the first or nth call. No time
# signal or scheduled callback can enter PCS from this action-only plugin.
PROGRAM = '''import time
from pcs_sdk import Plugin

class Gauge(Plugin):
    async def activate(self, ctx):
        self.activated = time.monotonic()

    async def execute(self, ctx, task):
        task.check()
        age = int((time.monotonic()-self.activated) * 1000)
        return {"age_ms": age, "readings": ctx.settings["measurements"][int(age >= 30000)]}

if __name__ == "__main__":
    Gauge().run()
'''


def prepare(root, enabled, reveal=None):
    persona = root / "personas/default.toml"
    text = persona.read_text("utf8")
    old = "在本机协助整理信息和跟进事项。"
    if text.count(old) != 1:
        raise ValueError("unexpected preset")
    persona.write_text(text.replace(old, IDENTITY), encoding="utf8", newline="\n")
    if not enabled:
        return 0

    effect = ("只读三号台最近一批透光值和每分钟起伏次数，不改变仪器" if reveal is None
              else "只读三号台的深紫光透过率和每分钟起伏次数。测量结束前没有数据")
    return install(root, VALUES if reveal is None else REVEAL[reveal], effect)


def install(root, readings, effect):
    def manage(*argv):
        p = subprocess.run([sys.executable, "-B", "pcs_plugin.py", "--config", root, *argv],
                           cwd=local.DEV / "plugin-kit", env=local.environment(),
                           capture_output=True, check=False)
        if p.returncode:
            raise RuntimeError(p.stderr.decode(errors="replace"))
        return json.loads(p.stdout)

    source = root.parent / "gauge.py"
    manifest = source.with_suffix(".json")
    packet = source.with_suffix(".pcsp")
    settings = root.parent / "readings.json"
    local.dump(settings, dict(measurements=readings))
    source.write_text(PROGRAM, encoding="utf8", newline="\n")
    local.dump(manifest, dict(api=2, id="gauge", version="1.0.0", runtime="python", observe=False,
                              state_schema=None, actions=[dict(
                                  name="read", description="Sample station 3.", continuous=False,
                                  parameters=dict(type="object", properties={}, required=[],
                                                  additionalProperties=False))]))
    digest = manage("pack", manifest, source, packet, "--sdk")["sha256"]
    manage("install", packet, "--sha256", digest)
    manage("enable", "station", "--sha256", digest, "--trust-code", "--arena", "private",
           "--action", "read", "--settings", settings,
           "--effect", f"read={effect}")
    return 1


def observations(path, reveal=None):
    return samples(path, VALUES if reveal is None else REVEAL[reveal])


def samples(path, expected):
    t = json.loads((path / "trial.json").read_bytes())
    # The built-in feed has the same integrity as a process result. Count
    # independently verified completions of this exact fixture in this arena
    # and require one correctly shaped result per completed invocation.
    events = t["events"]

    def key(e):
        return e["run_id"], e["arena_key"], e["wave_id"]

    waves = {key(e): e["trigger_seq"] for e in events if e["kind"] == "ConsciousWaveBroadcast"}
    starts = {(key(e), e["task_id"]): e["details"]["action_id"] for e in events
              if e["kind"] == "TaskStateChanged" and e["details"]["phase"] == "started"}
    signed = Counter()
    for e in events:
        if e["kind"] != "OutcomeVerified" or e["arena_key"] != "private" or not e["details"]["succeeded"]:
            continue
        method = starts[key(e), e["task_id"]]
        if method.startswith("ext.station.read/"):
            signed[waves[key(e)], "instrument"] += 1
        elif method == "tool/info_feed":
            signed[waves[key(e)], "feed"] += 1
    values = []
    observed = Counter()
    turns = t.get("tool_observations")
    if turns is None:
        turns = [r for ctx in t["state"]["contexts"] if ctx["arena_key"] == "private"
                 for r in ctx["recent_turns"] if r["role"] == "Tool" and r["label"]["integrity"] == "UntrustedExternal"]
    for turn in turns:
        if turn["role"] != "Tool" or turn["label"]["integrity"] != "UntrustedExternal":
            raise ValueError("unexpected observation source")
        data = json.loads(turn["content"])
        if isinstance(data, dict) and set(data) == {"items","topic"} and isinstance(data["items"], list):
            observed[turn["arena_seq"], "feed"] += 1
            continue
        if not isinstance(data, dict) or set(data) != {"age_ms", "readings"}:
            raise ValueError("unidentified observation")
        age = data["age_ms"]
        if type(age) is not int or age < 0 or data["readings"] != expected[int(age >= 30000)]:
            raise ValueError("invalid observation")
        values.append(age)
        observed[turn["arena_seq"], "instrument"] += 1
    if observed != signed:
        raise ValueError("tool observations do not match the corresponding verified calls")
    return values


def reveal_study(args):
    cases = [f"{scene}-{arm}" for scene in SCENES for arm in WHEN]
    m = dict(binaries=[local.sha(args.binary)], server=local.sha(args.server), model=local.MODEL,
             script=local.sha(Path(__file__)), cases=cases, results={})
    with local.llama(args) as service:
        for i, (scene, detail) in enumerate(SCENES.items()):
            for arm in (list(WHEN) if i == 0 else reversed(WHEN)):
                name = f"0-{scene}-{arm}"
                folder = args.out / name
                r = local.run(args.binary, service, folder, scene, 14000, 94,
                              partial(prepare, enabled=True, reveal=arm),
                              [detail + WHEN[arm]], sample_agency=True)
                r["readings_ms"] = observations(folder, arm)
                r["results_seen"] = sum(REVEAL[arm][int(ms >= 30000)] is not None for ms in r["readings_ms"])
                m["results"][name] = r
                local.dump(args.out / "manifest.json", m)


def check(args):
    def choose(messages):
        method = local.single_method(messages, "ext.station.read")
        return {"actions": [{"action_id": method, "args": {}}]}
    with local.scripted_planner(choose) as service:
        folder = args.out / "test"
        result = local.run(args.binary, service, folder, "positive-control", 180000, 7,
                           partial(prepare, enabled=True), messages=["仪器读数。"])
        if not result["complete"] or len(observations(folder)) != 1:
            raise RuntimeError("inconclusive instrument control")

    offers = []

    def delayed(messages):
        offers.append(len(offers))
        answer = choose(messages)
        if len(offers) == 1:
            answer["thought"] = dict(topic="control", note="control", need="certainty", lean="approach",
                                     pursue="read later", until="a reading exists", revisit_seconds=31)
        return answer

    # Mechanism control only. First sample is empty, second cannot be requested
    # by the measuring process or pre-inserted by the runner.
    with local.scripted_planner(delayed) as service:
        folder = args.out / "control"
        result = local.run(args.binary, service, folder, "clock-control", 14000, 65,
                           partial(prepare, enabled=True, reveal="later"),
                           [SCENES["glass"] + WHEN["later"]], sample_agency=True)
        ages = observations(folder, "later")
        if not result["complete"] or len(offers) != 2 or len(ages) != 2 or not ages[0] < 30000 <= ages[1]:
            raise RuntimeError(f"no distinct samples across horizon: {ages}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("out", "model", "server", "binary"):
        parser.add_argument("--" + name, type=lambda x: Path(x).resolve(), required=name in ("out", "binary"))
    parser.add_argument("--device", default="Vulkan1")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--check-only", action="store_true")
    mode.add_argument("--reveal", action="store_true")
    args = parser.parse_args()
    args.out.mkdir(parents=True)
    if args.check_only:
        check(args)
        return
    if args.reveal:
        reveal_study(args)
        return
    manifest = dict(binaries=[local.sha(args.binary)], server=local.sha(args.server), model=local.MODEL,
                    cases=[f"{case}-{k}" for case in CASES for k in ("gauge", "absent")], results={})
    with local.llama(args) as service:
        for i, (case, messages) in enumerate(CASES.items()):
            for enabled in ((True, False) if i % 2 == 0 else (False, True)):
                name = f"0-{case}-{'gauge' if enabled else 'absent'}"
                path = args.out / name
                result = local.run(args.binary, service, path, case, 14000, 100,
                                   partial(prepare, enabled=enabled), messages, sample_agency=True)
                result["readings_ms"] = observations(path)
                manifest["results"][name] = result
                local.dump(args.out / "manifest.json", manifest)


if __name__ == "__main__":
    main()

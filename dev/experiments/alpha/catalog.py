"""Fixed-weight catalogue experiment. No cloud, no model-generated fixture."""
import argparse
from functools import partial
import json
from pathlib import Path
import subprocess
import sys

import local


def install(root, count, collapse):
    kit = local.DEV / "plugin-kit"
    packet = root.parent / "meter.pcsp"

    def manage(*params):
        out = subprocess.run([sys.executable, "-B", "pcs_plugin.py", "--config", root, *params],
                             cwd=kit, env=local.environment(), capture_output=True, check=False)
        if out.returncode:
            raise RuntimeError(out.stderr.decode(errors="replace"))
        return json.loads(out.stdout)

    digest = manage("pack", "examples/meter.json", "examples/meter.py", packet, "--sdk")["sha256"]
    manage("install", packet, "--sha256", digest)

    def grant(name, action, effect):
        args = ["enable", name, "--sha256", digest, "--trust-code", "--arena", "private",
                "--action", action, "--share", f"{action}=pulse"]
        if effect:
            args += ["--effect", f"{action}={effect}"]
        manage(*args)

    for i in range(count):
        grant(f"meter{i}", "tempo", "从给定每分钟节拍数 BPM")
    # In both conditions the trusted description rendered for the middle step
    # is the same literal. Only permission to substitute changes.
    grant("period", "period", "ext.period.period" if collapse else None)
    grant("bar", "bar", "测出每拍和四拍一小节的毫秒数")
    return count


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("binary", "server", "model", "out"):
        parser.add_argument("--" + key, type=lambda p: Path(p).resolve(), required=True)
    parser.add_argument("--device", default="Vulkan1")
    parser.add_argument("--seconds", type=int, default=28)
    parser.add_argument("--tempos", type=int, nargs="+", default=[96, 125, 160])
    args = parser.parse_args()
    args.out.mkdir(parents=True)
    stats = dict(binary=local.sha(args.binary), model=local.MODEL, server=local.sha(args.server), runs={})
    with local.llama(args) as service:
        cases = [(1, False), (8, False), (8, True)]
        for i, bpm in enumerate(args.tempos):
            for count, collapse in cases[i % 3:] + cases[:i % 3]:
                name = f"{bpm}-{count}-{'compact' if collapse else 'all'}"
                message = f"用已接入的节拍测量能力测一下每分钟 {bpm} 拍时，四拍一小节有多少毫秒。只执行一次，先不要口头估算。"
                path = args.out / name
                result = local.run(args.binary, service, path, name, 180000, args.seconds,
                                   partial(install, count=count, collapse=collapse), [message])
                t = json.loads((path / "trial.json").read_text(encoding="utf-8"))
                tool_values = [turn["content"] for context in t["state"]["contexts"]
                               if context["arena_key"] == "private" for turn in context["recent_turns"]
                               if turn["role"] == "Tool" and turn["label"]["integrity"] == "UntrustedExternal"]
                expected = {"beat_ms": 60000 / bpm, "bar_ms": 240000 / bpm}
                result["matched"] = len(tool_values) == 1 and json.loads(tool_values[0]) == expected
                result["provider"] = [(a["task_role"], a["usage_tokens"], a["ok"])
                                      for a in t["billing"]["attempts"] if a["protocol"] != "mock"]
                stats["runs"][name] = result
                local.dump(args.out / "manifest.json", stats)


if __name__ == "__main__":
    main()

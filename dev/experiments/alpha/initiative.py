"""Counterbalanced opportunity to form an aim, with no assigned task or fabricated decision."""
import argparse
from functools import partial
import json
from pathlib import Path
import tomllib

import local

OBSERVER = "留意自然现象的观察者，喜欢辨别不同解释之间的差异。"
LISTENER = "喜欢听街声的打击乐手，对声音的节奏、层次和空隙很敏感。"
CASES = {
    "empty": (None, []),
    "observer": (OBSERVER, []),
    "listener": (LISTENER, []),
    "cloth": (OBSERVER, local.CASES["light"]),
    "tuning": (LISTENER, local.CASES["sound"]),
    "reading": (None, local.CASES["boundary"]),
}


def prepare(config, identity):
    file = config / "personas/default.toml"
    text = file.read_text(encoding="utf8")
    if identity:
        text = text.replace("在本机协助整理信息和跟进事项。", identity)
    text = (text.replace("[0.0, -0.05, 0.0, -0.10]", "[0.0, 0.0, -0.104, 0.0]")
            .replace("7200.0, 3600.0, 14400.0", "7200.0, 15.0, 14400.0")
            .replace("rhythm_amplitude = 0.30", "rhythm_amplitude = 0.0"))
    persona = tomllib.loads(text)
    prior = persona["dynamics_prior"]
    settings = prior["motivation"]
    if (settings["drift_offsets"] != [0, 0, -0.104, 0] or settings["half_life_seconds"][2] != 15
            or settings["rhythm_amplitude"] != 0 or settings["activity_cost"] != 0.001
            or settings["weights"] != [1, 2, 4, 4] or prior["dmn_idle_threshold_ms"] != 18000
            or (identity and persona["identity_summary"] != identity)):
        raise ValueError("experiment conditions have drifted")
    file.write_text(text, encoding="utf8", newline="\n")


CUES = ["此刻有些空闲。想想近期经历、未解之处和自己真正愿意做的事。也可以休息，不必说话。", "此刻有些空闲，没有新的外界输入。"]


def protocol_check(args, identity):
    for arm, binary in enumerate(args.binary):
        matched = []

        def observe(messages):
            view = json.dumps(messages, ensure_ascii=False)
            matched.append([index for index, cue in enumerate(CUES) if cue in view])
            return {"actions": []}

        with local.scripted_planner(observe) as service:
            result = local.run(binary, service, args.out / str(arm), "signal", 18000, 45,
                               setup=partial(prepare, identity=None), messages=[])
        if (matched != [[arm]] or not result["complete"] or result["kinds"].get("ConsciousWaveBroadcast") != 1
                or result["kinds"].get("TaskStateChanged")):
            raise ValueError(f"expected one silent idle decision in arm {arm}, saw {matched}")
    local.dump(args.out / "proof.json", identity)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--model", type=Path)
    p.add_argument("--server", type=Path)
    p.add_argument("--out", type=lambda s: Path(s).resolve(), required=True)
    p.add_argument("--check-only", action="store_true")
    p.add_argument("--proof", type=Path)
    p.add_argument("--binary", type=lambda s: Path(s).resolve(), nargs=2, required=True)
    p.add_argument("--device", default="Vulkan1")
    args = p.parse_args()
    identity = dict(binaries=list(map(local.sha, args.binary)), prompts=CUES, harness=local.sha(Path(__file__)),
                    runner=local.sha(Path(local.__file__)))
    if len(set(identity["binaries"])) != 2:
        raise ValueError("expected two different hosts")
    if args.check_only:
        args.out.mkdir(parents=True)
        return protocol_check(args, identity)
    if not (args.server and args.model and args.proof) or json.loads(args.proof.read_bytes()) != identity:
        p.error("supply a model, server and matching proof.json from --check-only")
    args.model, args.server = args.model.resolve(), args.server.resolve()
    args.out.mkdir(parents=True)
    summary = dict(model=local.MODEL, server=local.sha(args.server), **identity,
                   device=args.device, interval=105, idle=18000, cases=CASES, results={})
    local.dump(args.out / "manifest.json", summary)
    with local.llama(args) as service:
        for i, (case, (persona, messages)) in enumerate(CASES.items()):
            for j in ((0, 1) if i % 2 == 0 else (1, 0)):
                name = f"{j}-{case}"
                summary["results"][name] = local.run(
                    args.binary[j], service, args.out / name, case, summary["idle"], summary["interval"],
                    setup=partial(prepare, identity=persona), messages=messages, sample_agency=True)
                local.dump(args.out / "manifest.json", summary)


if __name__ == "__main__":
    main()

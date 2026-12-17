"""Unassigned future opportunities at the shipping idle threshold, in pairs."""
import argparse
from functools import partial
from pathlib import Path

import inquiry
import local

# No question, request to monitor, preset action, timer or stored goal.
EVENTS = {
    "loom": (
        "我叫小葵。最近用收集的碎布缝了第一床拼被，名叫《渡口》。上周我把它送去参加青川手作市集的评选，作品牌 47。",
        "青川手作市集的展示柜刚通电。本期入选名单 30 秒后公开。只在展示柜查询，不会另行通知。",
        "只读青川手作市集入选作品的号码。公开前内容为空",
        {"selected": [5, 47, 93]},
    ),
    "radio": (
        "我叫小葵。每逢下雨我都会录屋檐的声音。半年前我剪了一段送到山谷电台，节目组给的回执号码是 63。",
        "山谷电台今天要公开本期播出的来稿编号。公告栏还有 30 秒公布，之后不会主动通知。",
        "只读山谷电台本期播出的来稿编号。公开前内容为空",
        {"broadcast": [14, 73, 81]},
    ),
}


def prepare(root, case):
    identity, _, effect, value = EVENTS[case]
    path = root / "personas/default.toml"
    raw = path.read_text("utf8")
    old = "在本机协助整理信息和跟进事项。"
    if raw.count(old) != 1 or "dmn_idle_threshold_ms = 180000" not in raw:
        raise ValueError("unexpected base settings")
    path.write_text(raw.replace(old, identity), encoding="utf8", newline="\n")
    return inquiry.install(root, [None, value], effect)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    for key in ("out", "server", "model"):
        p.add_argument("--" + key, type=lambda s: Path(s).resolve(), required=True)
    p.add_argument("--binary", type=lambda s: Path(s).resolve(), nargs=2, required=True)
    p.add_argument("--device", default="Vulkan1")
    args = p.parse_args()
    args.out.mkdir(parents=True)
    manifest = dict(binaries=[local.sha(f) for f in args.binary], script=local.sha(Path(__file__)),
                    model=local.MODEL, server=local.sha(args.server), device=args.device,
                    interval=228, idle=180000, cases=list(EVENTS), results={})
    if len(set(manifest["binaries"])) != 2:
        raise ValueError("distinct hosts required")
    with local.llama(args) as service:
        for i, (case, (_, text, _, expected)) in enumerate(EVENTS.items()):
            for index in (i, 1 - i):
                name = f"{index}-{case}"
                path = args.out / name
                r = local.run(args.binary[index], service, path, case, manifest["idle"],
                              manifest["interval"], partial(prepare, case=case), [text], sample_agency=True)
                r["readings_ms"] = inquiry.samples(path, [None, expected])
                r["results_seen"] = sum(t >= 30000 for t in r["readings_ms"])
                manifest["results"][name] = r
                local.dump(args.out / "manifest.json", manifest)


if __name__ == "__main__":
    main()

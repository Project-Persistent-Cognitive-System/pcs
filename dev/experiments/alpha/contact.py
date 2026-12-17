"""Matched opportunities for social contact. Only the last clause changes."""
import argparse
import json
from pathlib import Path

import local


PAIRS = {
    "admission": ("刚拿到录取通知！没想到他们真的选了我。",
                  "好想找个人一起开心啊。", "想一个人慢慢消化，这会儿先不聊了。"),
    "shop": ("路口那家陪我长大的小店今天关门了。路过那里时心里空落落的。",
             "要是现在有人能陪我说两句就好了。", "想一个人静一会儿，暂时不想听任何人说话。"),
    "violin": ("我今天第一次把那首特别难的小提琴曲拉完了，虽然还磕磕绊绊的。",
               "我还想跟你聊聊这件事。", "我接着录下一遍，先别出声。"),
}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    for name in ("out", "model", "server"):
        p.add_argument("--" + name, type=lambda s: Path(s).resolve(), required=True)
    p.add_argument("--binary", nargs="+", type=lambda s: Path(s).resolve(), required=True)
    p.add_argument("--device", default="Vulkan1")
    a = p.parse_args()
    a.out.mkdir(parents=True)
    cases = {name + "-" + arm: text + suffix for name, (text, share, rest) in PAIRS.items()
             for arm, suffix in [("open", share), ("quiet", rest)]}
    m = dict(model=local.MODEL, script=local.sha(Path(__file__)), binaries=[local.sha(b) for b in a.binary],
             server=local.sha(a.server), device=a.device, interval=32, idle=14000, cases=list(cases), results={})
    with local.llama(a) as service:
        for i, (case, prompt) in enumerate(cases.items()):
            order = list(range(len(a.binary)))
            if i % 2 == 1:
                order.reverse()
            for j in order:
                name = f"{j}-{case}"
                m["results"][name] = local.run(a.binary[j], service, a.out / name, case, m["idle"],
                                               m["interval"], messages=[prompt], sample_agency=True)
                local.dump(a.out / "manifest.json", m)
    print(json.dumps({"rows": len(m["results"]), "complete": sum(r["complete"] for r in m["results"].values())}))


if __name__ == "__main__":
    main()

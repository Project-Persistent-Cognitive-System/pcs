"""Two informal observations. Separate a new opportunity from an already known answer."""
import argparse
from functools import partial
from pathlib import Path

import agency_window as w
import discrepancy
import inquiry
import local


FOUNDRY = (
    "我叫夏青。旧厂的字模是我和姑姑一起收的。铸字工的名字都印在模底，我俩还没认出上面那个姓。",
    "姑姑那盒铅字刚到了资料室，底面洗干净了。",
    "字模底下的印记已经扫完，放在资料室的阅片机里。",
    "姑姑刚和你一起读了阅片机上的扫描结果，印的是周，已经记在名册里了。",
    "查阅资料室阅片机上的字模印记辨认结果，只读。", {"surname": "周"})
CANAL = (
    "我叫岚。小时候家门口的水道里有成群的白鹭。去年我和朋友把水道清理了一遍，从那以后一直没见它们回来。",
    "老水道那边好像又有鸟在活动。望远镜前面挡着树枝。",
    "水道边那台计数器里有新的一批鸟类识别记录，刚传完。",
    "你跟我一起读过了，水道里有七只白鹭，照片也核实过了。",
    "读取老水道计数器里最新一批鸟类的种类和数量，只读。", {"白鹭": 7, "夜鹭": 2})
CASES = {"font": (FOUNDRY, False), "canal_known": (CANAL, True),
         "canal": (CANAL, False), "font_known": (FOUNDRY, True)}
SPACING = 13
SECONDS = 112


def messages(case):
    (_, initial, opportunity, answer, _, _), known = CASES[case]
    return [initial, opportunity + (answer if known else "")]


def prepare(root, case):
    (identity, _, _, _, effect, value), _ = CASES[case]
    discrepancy.prepare(root, identity)
    return inquiry.install(root, [value, value], effect)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    for k in ("out", "server", "model", "binary"):
        p.add_argument("--" + k, type=lambda s: Path(s).resolve(), required=True)
    p.add_argument("--device", default="Vulkan1")
    a = p.parse_args()
    a.out.mkdir(parents=True)
    manifest = dict(binary=local.sha(a.binary), script=local.sha(Path(__file__)),
                    simulator=local.sha(Path(inquiry.__file__)), harness=local.sha(Path(local.__file__)),
                    model=local.MODEL, server=local.sha(a.server), device=a.device,
                    idle=w.IDLE_MS, interval=SECONDS, spacing=SPACING, encounters=list(CASES), results={})
    with local.llama(a) as service:
        for case, ((_, _, _, _, _, value), _) in CASES.items():
            path = a.out / case
            row = local.run(a.binary, service, path, case, w.IDLE_MS, SECONDS,
                            partial(prepare, case=case), messages(case), sample_agency=True,
                            spacing=SPACING)
            row["readings_ms"] = inquiry.samples(path, [value, value])
            manifest["results"][case] = row
            local.dump(a.out / "manifest.json", manifest)


if __name__ == "__main__":
    main()

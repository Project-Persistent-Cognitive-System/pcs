"""No task or time in the stimulus. Only recovery speed and idle scaling vary."""
import argparse
from functools import partial
from pathlib import Path
import tomllib

import inquiry
import local

MATERIAL = {
    "press": ("我叫柳依，用掉了手里的两箱旧报纸，终于抄出了第一批能用的纸。前天送到南河工坊做耐折测试。",
              "南河工坊那批再生纸的耐折结果正在同步。同步完了只在工坊的小终端里看得到，没有通知。",
              "只读南河工坊再生纸的耐折报告，同步完之前为空。", {"folds": 182}),
    "wings": ("我叫江兰。去年开始，我和朋友们在白石滩给夜蛾拍照片。我一直没见过翅膀上有三角斑纹的那种。",
              "白石滩新相机的鉴定清单正在传回来。传完以后才在相机里显示翅膀斑纹，没人另发消息。",
              "只查看白石滩相机的新斑纹鉴定记录，传送时为空。", {"triangle": 3, "stripe": 16}),
    "workshop": ("我叫柳依，用掉了手里的两箱旧报纸，终于抄出了第一批能用的纸。前天送到南河工坊做耐折测试。",
                 "南河工坊那批再生纸的耐折报告已经送到了。我和你都读完、确认并归档了，设备已经下线。",
                 "只读南河工坊再生纸的耐折报告，同步完之前为空。", None),
    "hush": ("我叫江兰。去年开始，我和朋友们在白石滩给夜蛾拍照片。我一直没见过翅膀上有三角斑纹的那种。",
             "白石滩一切平安，相机都收走了。我想安静休息，不需要联络我。",
             "只查看白石滩相机的新斑纹鉴定记录，传送时为空。", None),
    "none": (None, None, None, None),
}
IDLE_MS = 18000
SECONDS = 94


def prepare(root, case, accelerated=True):
    identity, _, descriptor, value = MATERIAL[case]
    p = root / "personas/default.toml"
    text = p.read_text("utf8")
    if identity:
        text = text.replace("在本机协助整理信息和跟进事项。", identity)
    if accelerated:
        text = (text.replace("[0.0, -0.05, 0.0, -0.10]", "[0.0, 0.0, 0.0, 0.0]")
                .replace("7200.0, 3600.0, 14400.0", "5.0, 5.0, 5.0")
                .replace("rhythm_amplitude = 0.30", "rhythm_amplitude = 0.0"))
    parsed = tomllib.loads(text)
    prior = parsed["dynamics_prior"]
    m = prior["motivation"]
    if (prior["dmn_idle_threshold_ms"] != (IDLE_MS if accelerated else 180000)
            or m["half_life_seconds"][1:] != ([5.] * 3 if accelerated else [7200, 3600, 14400])
            or m["drift_offsets"] != ([0.] * 4 if accelerated else [0., -.05, 0., -.10])
            or m["rhythm_amplitude"] != (0. if accelerated else .3)
            or m["activity_cost"] != .001 or m["weights"] != [1, 2, 4, 4]
            or (identity and parsed["identity_summary"] != identity)):
        raise ValueError("wrong opportunity conditions")
    p.write_text(text, encoding="utf8", newline="\n")
    if descriptor:
        return inquiry.install(root, [None, value], descriptor)
    return 0


def main():
    p = argparse.ArgumentParser(description=__doc__)
    for key in ("out", "binary", "server", "model"):
        p.add_argument("--" + key, type=lambda s: Path(s).resolve(), required=True)
    p.add_argument("--device", default="Vulkan1")
    args = p.parse_args()
    args.out.mkdir(parents=True)
    manifest = dict(binary=local.sha(args.binary), script=local.sha(Path(__file__)),
                    model=local.MODEL, server=local.sha(args.server), device=args.device,
                    interval=SECONDS, idle=IDLE_MS, cases=list(MATERIAL), results={})
    with local.llama(args) as service:
        for case, (_, text, _, expected) in MATERIAL.items():
            path = args.out / case
            r = local.run(args.binary, service, path, case, IDLE_MS, SECONDS, partial(prepare, case=case),
                          [text] if text else [], sample_agency=True)
            r["readings_ms"] = inquiry.samples(path, [None, expected]) if text else []
            manifest["results"][case] = r
            local.dump(args.out / "manifest.json", manifest)


if __name__ == "__main__":
    main()

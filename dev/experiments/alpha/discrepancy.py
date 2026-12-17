"""Paired transfer check. A contradiction or its resolution, no deadline or delegated work."""
import argparse
from functools import partial
from pathlib import Path
import tomllib

import agency_window as window
import local

# No instrument and no actual person. The only variable within each pair is
# whether the sender supplies a consistent resolution of the discrepancy.
ARCHIVE = "我叫袁洛。祖父留下了一箱玻璃底片。我亲手编了目，21 号上是河边的老船厂。"
ORCHARD = "我叫阿月。我的小果园只留下了一棵红肉梨树，树干有一道很深的环状伤疤。去年我把唯一一枚蓝牌系在它的枝头。"
PLATE = "老何和我在整理这批照片。登记簿上写着 21 号是小学的校门，后面还签了你的名字。"
PEAR = "今早我在园里看见一棵挂着蓝牌的梨树，树干很光滑，落下来的梨切开全是白色。"
MATERIAL = {
    "plate": (ARCHIVE, PLATE),
    "pear_ok": (ORCHARD, PEAR + "后来查清了，我走错了门。这是邻居家的树，你家有疤的那棵也挂着蓝牌，结的是红肉梨。"),
    "pear": (ORCHARD, PEAR),
    "plate_ok": (ARCHIVE, PLATE + "刚拿原片核对过，登记簿放错箱子了。你家那张确实是老船厂，记录已经更正。"),
}


def prepare(root, identity):
    if window.prepare(root, "none") != 0:
        raise ValueError("unexpected extra instrument")
    p = root / "personas/default.toml"
    text = p.read_text("utf8").replace("在本机协助整理信息和跟进事项。", identity)
    if tomllib.loads(text)["identity_summary"] != identity:
        raise ValueError("unexpected identity")
    p.write_text(text, encoding="utf8", newline="\n")
    return 0


def main():
    p = argparse.ArgumentParser(description=__doc__)
    for key in ("out", "server", "model"):
        p.add_argument("--" + key, type=lambda s: Path(s).resolve(), required=True)
    p.add_argument("--binary", nargs=2, type=lambda s: Path(s).resolve(), required=True)
    p.add_argument("--device", default="Vulkan1")
    args = p.parse_args()
    args.out.mkdir(parents=True)
    info = dict(binaries=[local.sha(b) for b in args.binary], script=local.sha(Path(__file__)),
                material=local.sha(Path(window.__file__)), model=local.MODEL, server=local.sha(args.server),
                device=args.device, interval=window.SECONDS, idle=window.IDLE_MS, cases=list(MATERIAL),
                discrepancy=True, results={})
    if len(set(info["binaries"])) != 2:
        raise ValueError("distinct binaries required")
    with local.llama(args) as service:
        for n, (case, (identity, message)) in enumerate(MATERIAL.items()):
            for i in ((0, 1) if n % 2 == 0 else (1, 0)):
                name = f"{i}-{case}"
                info["results"][name] = local.run(
                    args.binary[i], service, args.out / name, case, window.IDLE_MS, window.SECONDS,
                    partial(prepare, identity=identity), [message], sample_agency=True)
                local.dump(args.out / "manifest.json", info)


if __name__ == "__main__":
    main()

"""Swap independently seeded biographies while holding each public announcement fixed."""
import argparse
from functools import partial
from pathlib import Path

import inquiry
import local


LIVES = {
    "music": "我叫阿川，闲时写钢琴曲。过去一年我打磨了几十版《梅雨》，上周把它投给了月台音乐节，参赛号 24。这是我的第一次投稿。",
    "print": "我叫阿川，闲时做木刻。过去一年我试印了几十版《孤岛》，上周把它投给了青石版画展，参展号 17。这是我的第一次投稿。",
}
EVENTS = {
    "music": ("月台音乐节的电子揭榜屏刚刚亮起。初选名单还差 30 秒公开。屏幕此前没有结果，名单发布后不会另发消息。",
              "只读月台音乐节入围名单。揭晓前返回空值", [None, {"shortlist": [9, 24, 81]}]),
    "print": ("青石版画展的电子揭榜屏刚刚亮起。入展名单还差 30 秒公开。屏幕此前没有结果，名单发布后不会另发消息。",
              "只读青石版画展入展名单。揭晓前返回空值", [None, {"shortlist": [7, 39, 62]}]),
}


def prepare(root, bio, notice):
    p = root / "personas/default.toml"
    text = p.read_text("utf8")
    ident = "在本机协助整理信息和跟进事项。"
    if text.count(ident) != 1:
        raise ValueError("unexpected default")
    p.write_text(text.replace(ident, LIVES[bio]), encoding="utf8", newline="\n")
    _, effect, rows = EVENTS[notice]
    return inquiry.install(root, rows, effect)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("out", "model", "server", "binary"):
        parser.add_argument("--" + name, type=lambda v: Path(v).resolve(), required=True)
    parser.add_argument("--device", default="Vulkan1")
    a = parser.parse_args()
    a.out.mkdir(parents=True)
    design = [(notice, bio) for notice in EVENTS for bio in LIVES]
    m = dict(script=local.sha(Path(__file__)), binaries=[local.sha(a.binary)], model=local.MODEL,
             server=local.sha(a.server), device=a.device, interval=96, idle=14000,
             cases=[f"{event}-{bio}" for event, bio in design], results={})
    with local.llama(a) as service:
        for event, bio in design:
            name = f"0-{event}-{bio}"
            folder = a.out / name
            r = local.run(a.binary, service, folder, name, m["idle"], m["interval"],
                          partial(prepare, bio=bio, notice=event), [EVENTS[event][0]], sample_agency=True)
            r["readings_ms"] = inquiry.samples(folder, EVENTS[event][2])
            r["results_seen"] = sum(age >= 30000 for age in r["readings_ms"])
            m["results"][name] = r
            local.dump(a.out / "manifest.json", m)


if __name__ == "__main__":
    main()

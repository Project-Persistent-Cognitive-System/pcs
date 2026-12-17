"""Unassigned, two-exposure episodes. Observe actual model decisions without substituting them."""
import argparse
from collections import Counter
from contextlib import contextmanager
from functools import partial
import hashlib
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import threading

import agency_window
import appraisal
import discrepancy
import local


MATERIAL = {
    "swifts": ("我叫季葵。我在旧校舍读过六年书，去年参加了校舍的改造，保留了燕子垒窝的屋檐。",
               "旧校舍屋檐下落了碎泥和几根羽毛。",
               "黄昏有黑影从檐口钻进去，灯一亮就不见了。",
               "自然老师架了相机，连续拍到了燕子衔泥筑巢，旧巢里还住着两只小燕子。"),
    "lantern": ("我叫钟慈。去年给社区做了一套触摸导览图，馆里的朋友靠它熟悉展厅。",
                "美术馆把连廊改成了一个灯笼展位。",
                "走廊上新添的展柜一直摆到了那套导览图标出的路线中间，图上还保留着原来的通道。",
                "展架和触摸图都已经换位，两位常来馆里的朋友刚沿新图独立走完一圈，顺利到达出口。"),
    "gourd": ("我叫伊弦。我和外婆每年都用院里的葫芦做笙。今年留了同一棵藤上的两个葫芦。",
              "两把笙都已经装好，芦管是同一批做的。",
              "一把吹了几遍声音就低下去了，另一把还是原来的调子。换了吹奏的人也一样。",
              "有一把最初总是走音，后来发现接口漏气。封好后两把的音一直一样，已经演出完了。"),
    "stamps": ("我叫白森。小时候我爸给我盖过一个红色的船印。今年我给港口博物馆捐了他做的印章。",
               "博物馆的第一批印样寄到了，里面有两枚不同的小船。",
               "父亲的旧相册里又夹着一张印样，形状和那两枚都不一样，纸上是他的字迹。",
               "库房在另一只箱子里找到第三枚，爸爸逐枚认了，三枚船印都是他的作品，图册已补齐。"),
}
CASES = {key + "-" + suffix: (bio, [one, two])
         for i, (key, (bio, one, unclear, resolved)) in enumerate(MATERIAL.items())
         for suffix, two in ([("open", unclear), ("known", resolved)] if i % 2 == 0 else
                             [("known", resolved), ("open", unclear)])}
SECONDS = 184
SPACING = 13


class Observed(BaseHTTPRequestHandler):
    """Single synthetic model and route on loopback only. Never persist request headers."""
    def do_POST(self):
        if (self.path != "/v1/chat/completions" or self.headers.get("Authorization") != "Bearer " + self.server.key
                or not 0 < int(self.headers.get("Content-Length", "0")) <= 2**20):
            self.send_error(400)
            return
        body = self.rfile.read(int(self.headers["Content-Length"]))
        request = json.loads(body)
        if request["model"] != "fixture":
            self.send_error(400)
            return
        upstream = http.client.HTTPConnection(local.LOOPBACK, self.server.model_port, timeout=28)
        try:
            upstream.request("POST", self.path, body, {"Content-Type": "application/json",
                                                      "Authorization": "Bearer " + self.server.key})
            with upstream.getresponse() as response:
                self.send_response(response.status)
                self.send_header("Content-Type", response.getheader("Content-Type"))
                self.send_header("Connection", "close")
                self.end_headers()
                if request.get("stream"):
                    while chunk := response.read1(65536):
                        self.wfile.write(chunk)
                else:
                    data = response.read()
                    self.wfile.write(data)
                    current = request["messages"][-1]["content"]
                    if response.status == 200 and isinstance(current, str) and appraisal.MARK in current:
                        schema = json.loads(current.rpartition(appraisal.MARK)[2])
                        answer = json.loads(data)
                        choice = answer["choices"][0]
                        self.server.observed.append(dict(sha256=hashlib.sha256(body).hexdigest(),
                            fields=schema.get("required"), finish=choice["finish_reason"],
                            answer=choice["message"]["content"], input=answer["usage"]["prompt_tokens"],
                            output=answer["usage"]["completion_tokens"]))
        finally:
            upstream.close()

    def log_message(self, *args):
        pass


@contextmanager
def observer(service):
    with ThreadingHTTPServer((local.LOOPBACK, 0), Observed) as server:
        server.model_port, server.key = service
        server.observed = []
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        try:
            yield (server.server_port, server.key), server.observed
        finally:
            server.shutdown()
            thread.join()


def cause(record):
    """Shape diagnostics only. The actual Rust broadcast and state decide whether it took effect."""
    if record["finish"] != "stop":
        return "incomplete"
    try:
        reply = json.loads(record["answer"])
    except (ValueError, TypeError):
        return "unparseable"
    if not isinstance(reply, dict):
        return "nonobject"
    if record["fields"] != ["adopt", "reason"]:
        return "other"
    if not set(reply) <= {"adopt", "reason", "purpose", "stop_when"}:
        return "unexpected_fields"
    if type(reply.get("adopt")) is not bool or not isinstance(reply.get("reason"), str):
        return "missing_or_wrong_type"
    if any(reply["adopt"] != (reply.get(k) is not None) for k in ("purpose", "stop_when")):
        return "inconsistent_fields"
    if any(not isinstance(reply[k], str) or not 0 < len(" ".join(reply[k].split())) <= limit
           for k, limit in (("reason", 240), ("purpose", 160), ("stop_when", 160)) if reply.get(k) is not None):
        return "invalid_phrase"
    return "positive" if reply["adopt"] else "negative"


def diagnose(trace, answers):
    attempts = [r for r in trace["billing"]["attempts"] if r["task_role"] == "executive_planner"]
    plans = [a for a in answers if a["fields"] in (["actions"], ["adopt", "reason"], ["basis", "met", "willing"])]
    expected = Counter((a["usage_details"]["input"], a["usage_details"]["output"]) for a in attempts)
    actual = Counter((r["input"], r["output"]) for r in plans)
    if expected != actual or any(not a["ok"] for a in attempts):
        raise ValueError(("unmatched plan usage", expected, actual))
    return dict(sorted(Counter(cause(a) for a in plans).items()))


def main():
    p = argparse.ArgumentParser(description=__doc__)
    for key in ("out", "server", "model", "binary"):
        p.add_argument("--" + key, type=lambda s: Path(s).resolve(), required=True)
    p.add_argument("--device", default="Vulkan1")
    a = p.parse_args()
    a.out.mkdir(parents=True)
    manifest = dict(binary=local.sha(a.binary), script=local.sha(Path(__file__)),
                    harness=local.sha(Path(local.__file__)), material=local.sha(Path(discrepancy.__file__)),
                    model=local.MODEL, server=local.sha(a.server), device=a.device,
                    idle=agency_window.IDLE_MS, interval=SECONDS, spacing=SPACING, episodes=list(CASES), results={})
    with local.llama(a) as service:
        for key, (bio, articles) in CASES.items():
            path = a.out / key
            with observer(service) as (connection, answers):
                row = local.run(a.binary, connection, path, key, agency_window.IDLE_MS, SECONDS,
                                partial(discrepancy.prepare, identity=bio), articles,
                                sample_agency=True, spacing=SPACING)
            local.dump(path / "answers.json", answers)
            trace = json.loads((path / "trial.json").read_bytes())
            try:
                row["diagnostics"] = diagnose(trace, answers)
            except (KeyError, ValueError, TypeError) as exc:
                row.update(complete=False, failure=str(exc))
            row["answer_sha256"] = local.sha(path / "answers.json")
            manifest["results"][key] = row
            local.dump(a.out / "manifest.json", manifest)
    if incomplete := [k for k, row in manifest["results"].items() if not row["complete"]]:
        raise ValueError(f"incomplete cases: {incomplete}")


if __name__ == "__main__":
    main()

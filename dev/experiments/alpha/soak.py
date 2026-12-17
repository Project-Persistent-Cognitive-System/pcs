"""Real elapsed time, one local model and isolated PCS processes. Requires psutil."""
import argparse
from collections import Counter
from contextlib import ExitStack
import json
from pathlib import Path
import secrets
import sqlite3
import tempfile
import time

import psutil

import local


class Subject:
    def __init__(self, name, message, args, service, temp):
        self.path = args.out / name
        self.path.mkdir()
        self.address = local.port()
        self.token = secrets.token_hex(32)
        self.root = Path(temp) / name
        self.config = local.configure(self.root, self.address, service[0], 180000)
        self.service = service
        self.binary = args.binary
        self.message = message
        self.seen = set()
        self.kinds = Counter()
        self.peak = 0
        self.notes = 0
        self.tools = Counter()
        self.started = None
        self.last = None
        self.bills = {}
        self.gaps = []
        persona = self.config / "personas" / "default.toml"
        if name == "observer":
            initial = persona.read_text(encoding="utf-8")
            custom = initial.replace("在本机协助整理信息和跟进事项。", "留意自然现象的观察者，喜欢辨别不同解释之间的差异。")
            assert custom != initial
            persona.write_text(custom, encoding="utf-8")
        self.persona = local.sha(persona)

    def api(self, route, body=None):
        return local.request(self.address, "/api/v1/" + route, body, self.token)

    def launch(self, stack, label):
        self.app = stack.enter_context(local.child(
            [self.binary, "--config", self.config, "--no-persist-control-token"],
            self.root, self.path / (label + ".log"),
            PCS_CONTROL_TOKEN=self.token, PCS_FIXTURE_LOCAL=self.service[1], RUST_LOG="warn"))
        self.process = psutil.Process(self.app.pid)
        return local.wait(self.app, lambda: self.api("state"))

    def start(self, stack):
        self.launch(stack, "pcs")
        self.started = time.monotonic()
        if self.message:
            self.api("control/percept", {"arena_key": "private", "content": self.message})

    def sample(self):
        if self.app.poll() is not None:
            raise RuntimeError(f"early exit {self.app.returncode}")
        elapsed = round(time.monotonic() - self.started, 3)
        state = self.api("state")
        local.remember_tools(self.tools, state)
        mind = state["mind"]
        trace = self.api("telemetry/query", {"limit": 250})
        bill = self.api("billing/query", {"limit": 200})
        for batch in (trace, bill):
            if batch.get("gaps") or batch.get("gap"):
                self.gaps.append([elapsed, batch.get("gaps", batch.get("gap"))])
        for attempt in bill["attempts"]:
            self.bills[attempt["attempt_id"]] = attempt
        with (self.path / "events.jsonl").open("a", encoding="utf-8") as stream:
            for item in reversed(trace["events"]):
                uid = item["event_id"]
                if uid not in self.seen:
                    self.seen.add(uid)
                    self.kinds[item["kind"]] += 1
                    stream.write(json.dumps(item, ensure_ascii=False) + "\n")
        rss = self.process.memory_info().rss
        cpu = self.process.cpu_times()
        self.peak = max(rss, self.peak)
        sample = dict(elapsed=elapsed, rss=rss, cpu=cpu.user + cpu.system, peak_rss=self.peak,
                      threads=self.process.num_threads(), attempts=len(self.bills), events=self.kinds,
                      concerns=len(mind["agency"]["concerns"]), goals=len(mind["temporal_goals"]))
        with (self.path / "samples.jsonl").open("a", encoding="utf-8") as stream:
            stream.write(json.dumps(sample) + "\n")
        if len(self.bills) != self.notes:
            local.dump(self.path / "attempts.json", list(self.bills.values()))
            self.notes = len(self.bills)
        local.dump(self.path / "mind.json", mind)
        self.last = mind
        return sample

    def recover(self):
        if self.app.returncode != 0:
            raise RuntimeError("unclean shutdown")
        with sqlite3.connect((self.root / "data" / "pcs_memory.sqlite3").as_uri() + "?mode=ro", uri=True) as db:
            entries = db.execute("SELECT title, body, due_unix_ms FROM notebook_entries ORDER BY rowid").fetchall()
            self.reminders = db.execute("SELECT count(*) FROM notebook_reminders").fetchone()[0]
            assert db.execute("PRAGMA integrity_check").fetchone() == ("ok",)
        db.close()
        local.dump(self.path / "notebook.json", entries)
        with ExitStack() as stack:
            restored = self.launch(stack, "restart")["mind"]
            local.dump(self.path / "restored.json", restored)
            def ids(m):
                return ([r["id"] for r in m["agency"]["concerns"]],
                        [g["progress"]["id"] for g in m["temporal_goals"]],
                        [t["task_id"] for t in m["agency"]["practice"]["recent"]])
            match = ids(self.last) == ids(restored)
        return dict(match=match, gaps=self.gaps, integrity="ok", notebook=len(entries), restart=self.app.returncode)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    for name in ("out", "binary", "model", "server"):
        p.add_argument("--" + name, required=True, type=lambda s: Path(s).resolve())
    p.add_argument("--device", default="Vulkan1")
    p.add_argument("--seconds", type=int, default=8400)
    args = p.parse_args()
    args.out.mkdir(parents=True)
    manifest = dict(binary=local.sha(args.binary), server=local.sha(args.server), model=local.MODEL,
                    seconds=args.seconds, subjects={})
    with local.llama(args) as service, tempfile.TemporaryDirectory(dir=args.out) as temp:
        all_hosts = []
        with ExitStack() as stack:
            for name, prompt in [("quiet", None), ("neutral", local.CASES["light"][0]),
                                 ("observer", local.CASES["light"][0]), ("sound", local.CASES["sound"][0])]:
                host = Subject(name, prompt, args, service, temp)
                host.start(stack)
                all_hosts.append(host)
                manifest["subjects"][name] = dict(input=prompt, persona=host.persona, initial=host.sample())
                local.dump(args.out / "status.json", manifest)
                if prompt and name != "sound":
                    time.sleep(16)
            end = time.monotonic() + args.seconds
            while True:
                for host in all_hosts:
                    manifest["subjects"][host.path.name]["last"] = host.sample()
                local.dump(args.out / "status.json", manifest)
                wait = end - time.monotonic()
                if wait <= 0:
                    break
                time.sleep(min(wait, 30))
        for host in all_hosts:
            manifest["subjects"][host.path.name]["recovery"] = host.recover()
            local.dump(args.out / "result.json", manifest)
    for name, s in manifest["subjects"].items():
        print(name, s["last"], s["recovery"])
        assert s["recovery"]["match"] and not s["recovery"]["restart"]


if __name__ == "__main__":
    main()

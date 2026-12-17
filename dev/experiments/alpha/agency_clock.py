"""Paired wall-time counterpart of agency_window. No time dilation or injected answers."""
import argparse
from contextlib import ExitStack
import json
from pathlib import Path
import tempfile
import time

import agency_window
import inquiry
import local
import soak

DURATION = 9000
CASES = tuple(k for k in agency_window.MATERIAL if k != "none")


def sample(host, record):
    point = host.sample()
    mind = host.last
    row = dict(ms=round(point["elapsed"] * 1000), goals=mind["temporal_goals"],
               concerns=mind["agency"]["concerns"])

    def signature(x):
        return ([g["progress"] for g in x["goals"]],
                [(c["id"], c["revision"], c["reviewed"], c["note"]) for c in x["concerns"]])

    if not host.changes or signature(host.changes[-1]) != signature(row):
        host.changes.append(row)
        local.dump(host.path / "changes.json", host.changes)
    record["last"] = point


def start(stack, args, service, temp, index, case):
    name = f"{index}-{case}"
    message = agency_window.MATERIAL[case][1]
    host = soak.Subject(name, message, args, service, temp)
    host.binary = args.binary[index]
    host.changes = []
    required = agency_window.prepare(host.config, case, accelerated=False)
    persona = local.sha(host.config / "personas/default.toml")
    host.launch(stack, "pcs")
    local.wait(host.app, lambda: sum(a["action_id"].startswith("ext.") for a in
                                   host.api("state")["action_space"].get("private", [])) == required)
    host.started = time.monotonic()
    seq = host.api("control/percept", {"arena_key": "private", "content": message})["arena_seq"]
    host.inputs = [dict(seq=seq, ms=round((time.monotonic()-host.started)*1000), content=message)]
    record = dict(persona=persona, case=case)
    sample(host, record)
    return host, record


def finish(host, record):
    sample(host, record)
    state = host.api("state")
    if state["running_tasks"]:
        raise RuntimeError("unfinished task at end of window")
    local.remember_tools(host.tools, state)
    trace = local.history_pages(host.api, "telemetry/query", "events", 250)
    if trace["gaps"]:
        raise RuntimeError("gap in final telemetry")
    events = trace["events"]
    ids = {e["event_id"] for e in events}
    if len(events) != len(ids) or not host.seen.issubset(ids):
        raise RuntimeError("sample does not reconcile to the stored history")
    host.history = events
    host.final_state = state
    host.final_bill = local.history_pages(host.api, "billing/query", "attempts", 200)


def archive(host, record):
    recovery = host.recover()
    if not recovery["match"] or recovery["restart"] or recovery["gaps"]:
        raise RuntimeError("incomplete fast restart or missing observations")
    record["recovery"] = recovery
    local.dump(host.path / "trial.json", dict(inputs=host.inputs, changes=host.changes, state=host.final_state,
               events=host.history, billing=host.final_bill, gaps=recovery["gaps"], cursor=None,
               tool_observations=[json.loads(x) for x in host.tools.elements()], claimed_reminders=host.reminders,
               notebook=json.loads((host.path / "notebook.json").read_bytes())))
    expected = agency_window.MATERIAL[record["case"]][3]
    record["readings_ms"] = inquiry.samples(host.path, [None, expected])


def main():
    p = argparse.ArgumentParser(description=__doc__)
    for key in ("out", "server", "model"):
        p.add_argument("--" + key, required=True, type=lambda s: Path(s).resolve())
    p.add_argument("--binary", required=True, nargs=2, type=lambda s: Path(s).resolve())
    p.add_argument("--device", default="Vulkan1")
    p.add_argument("--smoke", action="store_true", help="separate short integration check, ineligible for evidence")
    args = p.parse_args()
    args.out.mkdir(parents=True)
    cases, duration = (CASES[:1], 18) if args.smoke else (CASES, DURATION)
    info = dict(binaries=[local.sha(b) for b in args.binary], server=local.sha(args.server), model=local.MODEL,
                interval=duration, idle=180000, cases=list(cases), results={}, wall_clock=True,
                script=local.sha(Path(__file__)), material=local.sha(Path(agency_window.__file__)))
    if len(set(info["binaries"])) != 2:
        raise ValueError("distinct binaries required")
    hosts = {}
    with local.llama(args) as service, tempfile.TemporaryDirectory(dir=args.out) as temp:
        with ExitStack() as stack:
            for i, case in enumerate(cases):
                for index in ((0, 1) if i % 2 == 0 else (1, 0)):
                    if hosts:
                        time.sleep(19)
                        for name, host in hosts.items():
                            sample(host, info["results"][name])
                    h, record = start(stack, args, service, temp, index, case)
                    hosts[h.path.name] = h
                    info["results"][h.path.name] = record
                    local.dump(args.out / "status.json", info)
            end = time.monotonic() + duration
            while True:
                for name, host in hosts.items():
                    sample(host, info["results"][name])
                local.dump(args.out / "status.json", info)
                wait = end - time.monotonic()
                if wait <= 0:
                    break
                time.sleep(min(25, wait))
            for name, host in hosts.items():
                finish(host, info["results"][name])
        for name, host in hosts.items():
            archive(host, info["results"][name])
            local.dump(args.out / "status.json", info)
    local.dump(args.out / "manifest.json", info)


if __name__ == "__main__":
    main()

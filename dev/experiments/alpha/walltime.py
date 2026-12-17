"""Run real independent clocks against one single-slot, loopback inference service.

Only the model process lifetime is shared. The existing study entry points
still own their host processes, deadlines, model requests and output files.
"""
import argparse
from collections import Counter
from contextlib import contextmanager, redirect_stderr, redirect_stdout
import importlib
import json
import multiprocessing as mp
from pathlib import Path
import sys
import time

import local


def studies(args):
    n, b, t = args.control, args.baseline, args.binary
    if args.smoke:
        return [
            ("clock-check", "agency_clock", [n, t], ["--smoke"]),
            ("restart-check", "soak", [t], ["--seconds", "45"]),
            ("client-check", "local", [t], ["--cases", "simple", "--seconds", "20"]),
        ]
    jobs = [
        ("natural-final", "agency_clock", [n, t], []),
        ("long-final", "soak", [t], ["--seconds", "8400"]),
        ("conflict-final", "discrepancy", [n, t], []),
        ("encounter-final", "encounter", [t], []),
        ("window-final", "agency_window", [t], []),
        ("confirm-pair", "local", [b, t], []),
        ("catalog-confirm", "catalog", [t], ["--tempos", "96", "125", "160"]),
        ("confirm-inquiry", "inquiry", [t], []),
        ("confirm-reveal", "inquiry", [t], ["--reveal"]),
        ("confirm-stake", "stake", [t], []),
        ("confirm-contact", "contact", [b, t], []),
        ("field-real", "field", [n, t], []),
    ]
    confirmation = {"confirm-pair", "catalog-confirm"}
    if args.phase == "all":
        return jobs
    return [job for job in jobs if (job[0] in confirmation) == (args.phase == "confirmation")]


def entry(args, study, endpoint):
    """Isolated spawn. Only lend this process the real local.llama endpoint once."""
    name, module, binaries, extra = study
    target = args.out / name
    command = importlib.import_module(module)
    if Path(command.__file__).resolve() != Path(__file__).with_name(module + ".py").resolve():
        raise ValueError("wrong study")
    original = local.llama
    used = False

    @contextmanager
    def borrow(settings):
        nonlocal used
        if (used or (settings.model, settings.server, settings.device, settings.out) !=
                (args.model, args.server, args.device, target)):
            raise ValueError("mismatched service or output directory")
        used = True
        yield endpoint

    # The provider arguments are the same as for one standalone invocation.
    # No sampling options, clock, deadlines, request data or responses are intercepted.
    sys.argv = [command.__file__, "--server", str(args.server), "--model", str(args.model),
                "--device", args.device, "--out", str(target), "--binary", *map(str, binaries), *extra]
    with (args.out / (name + ".log")).open("x", encoding="utf8") as log, redirect_stdout(log), redirect_stderr(log):
        try:
            local.llama = borrow
            command.main()
        finally:
            local.llama = original
        if not used:
            raise RuntimeError("no inference process binding")
        if not args.smoke:
            import audit
            rows = audit.evaluate(target)
            with (args.out / (name + "-audit.json")).open("x", encoding="utf8", newline="\n") as out:
                json.dump(rows, out, sort_keys=True, indent=2)
                out.write("\n")
            print("audited", len(rows), "rows")


def periods(target, hosts):
    """Use host-recorded attempt intervals from the same computer. Do not infer from arrival order."""
    for name in hosts:
        f = target / name
        if (f / "trial.json").is_file():
            records = json.loads((f / "trial.json").read_bytes())["billing"]["attempts"]
        elif (f / "attempts.json").is_file():
            records = json.loads((f / "attempts.json").read_bytes())
        else:
            records = []
        for a in records:
            if a["model_kind"] == "chat":
                start, end = a["started_at_ms"], a["at_ms"]
                if start is None or end < start:
                    raise ValueError("clock reset")
                yield start, end, a["ok"]


def schedule_audit(args, jobs):
    spans = {}
    results = {}
    for name, module, binaries, _ in jobs:
        target = args.out / name
        manifest = target / ("result.json" if module == "soak" else "manifest.json")
        m = json.loads(manifest.read_bytes())
        if (m["model"] != local.MODEL or m["server"] != local.sha(args.server)
                or m.get("binaries", [m.get("binary")]) != [local.sha(b) for b in binaries]):
            raise ValueError("different binary, weights or engine")
        hosts = m[{"soak": "subjects", "catalog": "runs"}.get(module, "results")]
        batch = list(periods(target, hosts))
        if not args.smoke:
            rows = json.loads((args.out / (name+"-audit.json")).read_bytes())
            if set(rows) != set(hosts) or len(batch) != sum(r["llm"] for r in rows.values()):
                raise ValueError(("missing client or request", name))
        if not batch:
            raise ValueError(("no generation",name))
        spans[name] = batch
        results[name] = dict(hosts=len(hosts), calls=len(batch), failed=sum(not ok for _,_,ok in batch),
                             max_ms=max(b-a for a,b,_ in batch), manifest=local.sha(manifest))
    cross = Counter()
    for idx, (name, batch) in enumerate(spans.items()):
        for other in list(spans)[idx+1:]:
            collisions = sum(max(a,c)<min(b,d) for a,b,_ in batch for c,d,_ in spans[other])
            if collisions:
                cross[name+"/"+other] = collisions
    return dict(results=results, overlapping_pairs=dict(cross))


def execute(args):
    jobs = studies(args)
    session = args.out / "wall-session"
    for name, *_ in jobs:
        if any((args.out / (name + ext)).exists() for ext in ("", ".log", "-audit.json")):
            raise FileExistsError(name)
    session.mkdir(parents=True)
    info = dict(smoke=args.smoke, phase=args.phase, device=args.device, model=local.MODEL, server=local.sha(args.server),
                controller=local.sha(Path(__file__)), harness=local.sha(Path(local.__file__)),
                sources={module:local.sha(Path(__file__).with_name(module+".py")) for _,module,_,_ in jobs},
                launched={}, finished={})
    ctx = mp.get_context("spawn")
    # Use a private directory for the server log and transient bootstrap.
    host = argparse.Namespace(**vars(args))
    host.out = session
    with local.llama(host) as endpoint:
        running = {}
        zero = time.monotonic()

        def start(study):
            process = ctx.Process(target=entry, args=(args, study, endpoint))
            process.start()
            name = study[0]
            running[name] = process
            info["launched"][name] = round(time.monotonic()-zero, 3)
            local.dump(session / "status.json", info)
            print("start", name, info["launched"][name], flush=True)

        def collect(name):
            process = running.pop(name)
            process.join()
            info["finished"][name] = dict(elapsed=round(time.monotonic()-zero, 3), code=process.exitcode)
            print("end", name, process.exitcode, flush=True)
            local.dump(session / "status.json", info)
            process.close()

        # Stagger cold arrivals. Once steady, only one shorter cohort at a time.
        stagger = (0, 10, 26) if args.smoke else (0, 210, 290)
        if args.phase == "confirmation":
            stagger = ()
        for i, after in enumerate(stagger):
            time.sleep(max(0, zero + after - time.monotonic()))
            start(jobs[i])
        for i in range(max(0, len(stagger) - 1), len(jobs)):
            if i >= len(stagger):
                start(jobs[i])
            collect(jobs[i][0])
            for key in list(running):
                if not running[key].is_alive():
                    collect(key)
        for key in list(running):
            collect(key)
    if any(row["code"] != 0 for row in info["finished"].values()):
        raise RuntimeError("one or more cohorts failed; see their own logs and status.json")
    info.update(schedule_audit(args, jobs))
    if info["server"] != local.sha(args.server) or local.sha(args.model) != local.MODEL:
        raise RuntimeError("service changed during run")
    local.dump(session / "schedule.json", info)
    print("cross-cohort request pairs", info["overlapping_pairs"])


def main():
    p = argparse.ArgumentParser(description=__doc__)
    for key in ("out", "binary", "control", "baseline", "model", "server"):
        p.add_argument("--" + key, required=True, type=lambda s: Path(s).resolve())
    p.add_argument("--device", default="Vulkan1")
    mode = p.add_mutually_exclusive_group()
    mode.add_argument("--smoke", action="store_true", help="short service check, excluded from evidence")
    mode.add_argument("--phase", choices=("all", "confirmation", "deferred"), default="all",
                      help="keep the original cases and durations, optionally split the schedule into two runs")
    args = p.parse_args()
    if len({local.sha(b) for b in (args.binary,args.control,args.baseline)}) != 3:
        raise ValueError("three different builds are required")
    execute(args)


if __name__ == "__main__":
    main()

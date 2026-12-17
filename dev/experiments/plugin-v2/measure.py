"""Sample aggregate psutil process counters for the release roundtrip example."""
from pathlib import Path
import argparse
import json
import subprocess
import time

import psutil


def measure(binary, instances):
    started = time.monotonic()
    cpu = {}
    rss = threads = 0
    with subprocess.Popen([binary, str(instances)], stdout=subprocess.PIPE, text=True) as runner:
        host = psutil.Process(runner.pid)
        while runner.poll() is None:
            memory = tasks = 0
            try:
                processes = [host, *host.children()]
            except psutil.NoSuchProcess:
                break
            for process in processes:
                try:
                    with process.oneshot():
                        memory += process.memory_info().rss
                        tasks += process.num_threads()
                        values = process.cpu_times()
                        cpu[process.pid] = values.user + values.system
                except (psutil.NoSuchProcess, psutil.AccessDenied):
                    continue
            rss = max(rss, memory)
            threads = max(threads, tasks)
            time.sleep(.01)
        seconds = time.monotonic() - started
        result = runner.communicate(timeout=10)[0]
        if runner.returncode:
            raise RuntimeError(f"failed measurement for {instances} children")
    return dict(json.loads(result), peak_sampled_rss=rss, peak_sampled_threads=threads,
                sampled_cpu_seconds=sum(cpu.values()), elapsed_seconds=seconds)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--repeat", type=int, default=3)
    args = parser.parse_args()
    for count in (1, 8, 32):
        for _ in range(args.repeat):
            print(json.dumps(measure(args.binary.resolve(strict=True), count)), flush=True)

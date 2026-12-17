"""Counterbalance current-machine SDK probes at the same concurrency and payload."""
import argparse
from hashlib import sha256
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "plugin-v2"))
from measure import measure


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pair", nargs=2, required=True, type=lambda p: Path(p).resolve(strict=True))
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    hashes = [sha256(bin_path.read_bytes()).hexdigest() for bin_path in args.pair]
    with args.output.open("x", encoding="utf8", newline="\n") as f:
        for i, n in enumerate((1, 8, 32)):
            for repeat in range(3):
                for arm in ((0, 1) if (repeat + i) % 2 == 0 else (1, 0)):
                    row = measure(args.pair[arm], n)
                    if (row["instances"] != n or row["failed"] or row["rtt"]["samples"] != 2000 * n
                            or row["payload_bytes"] != 256 or row["pressure_hits"] != 100 * n):
                        raise ValueError(f"invalid {n}, arm {arm}, run {repeat}")
                    row.update(arm="AB"[arm], repeat=repeat + 1, binary=hashes[arm])
                    f.write(json.dumps(row, sort_keys=True) + "\n")
                    f.flush()


if __name__ == "__main__":
    main()

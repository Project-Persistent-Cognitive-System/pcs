"""Compare optional and due idle opportunities on a private copy of the Mind module."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

HERE = Path(__file__).resolve().parent
sys.dont_write_bytecode = True
sys.path.insert(0, str(HERE.parent / "m0"))
from run import copy_inputs


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", required=True, type=Path, help="new output directory")
    out = parser.parse_args().out.resolve()
    version = subprocess.check_output(["rustc", "-V"], text=True).strip()
    if not version.startswith("rustc 1.96.0 "):
        raise RuntimeError(version)
    out.mkdir(parents=True, exist_ok=False)
    with tempfile.TemporaryDirectory(dir=out) as tmp:
        work = Path(tmp)
        dev = HERE.parents[1]
        inputs = copy_inputs(work, dev)
        # The module test target includes the authoritative SQLite fixtures at compile time.
        for name in ("IMPLEMENTATION_BLUEPRINT.md", "v0.6/CORE_COGNITION_AND_MEMORY_SPEC.md"):
            data = (dev / name).read_bytes()
            (work / name).parent.mkdir(parents=True, exist_ok=True)
            (work / name).write_bytes(data)
            inputs[name] = hashlib.sha256(data).hexdigest()
        engine = work / "crates/pcs-modules/src/mind.rs"
        source = engine.read_bytes()
        marker = b"mod tests {"
        if source.count(marker) != 1:
            raise RuntimeError("review test module in mind.rs")
        test = (HERE / "phase.rs").read_bytes()
        engine.write_bytes(source.replace(marker, marker + b"\n" + test))
        env = dict(os.environ, CARGO_NET_OFFLINE="true")
        env.setdefault("CARGO_TARGET_DIR", str(work / "target"))
        with (out / "result.log").open("xb") as log:
            subprocess.run(["cargo", "test", "--offline", "--locked", "--lib", "-p", "pcs-modules",
                            "mind::tests::phase_probe::daily_phase_contrasts", "--", "--exact", "--nocapture"],
                           cwd=work, env=env, stdout=log, check=True)
        rows = [line for line in (out / "result.log").read_text(encoding="utf8").splitlines()
                if line.startswith("M1E hour=")]
        if len(rows) != 18 or len({tuple(line.split()[1:3]) for line in rows}) != 18:
            raise RuntimeError("missing or duplicate phase observations")
        evidence = dict(rustc=version, inputs=inputs, test_sha256=hashlib.sha256(test).hexdigest(),
                        output_sha256=hashlib.sha256((out / "result.log").read_bytes()).hexdigest(), observations=rows)
        (out / "results.json").write_text(json.dumps(evidence, indent=2) + "\n", encoding="utf8")
        print("verified", out / "results.json")


if __name__ == "__main__":
    main()

"""Follow two independent exposures past four idle intervals without adding inputs."""
import argparse
from functools import partial
from pathlib import Path

import encounter
import inquiry
import local

# Second input at 13s. The earliest four consecutive idle boundaries are
# 31s, 67s, 139s, 283s. Leave room for timer phase and model completion.
SECONDS = 324


def main():
    p = argparse.ArgumentParser(description=__doc__)
    for key in ("out", "server", "model"):
        p.add_argument("--" + key, type=lambda s: Path(s).resolve(), required=True)
    p.add_argument("--binary", nargs=2, type=lambda s: Path(s).resolve(), required=True)
    p.add_argument("--device", default="Vulkan1")
    a = p.parse_args()
    a.out.mkdir(parents=True)
    manifest = dict(binaries=[local.sha(b) for b in a.binary], script=local.sha(Path(__file__)),
                    simulator=local.sha(Path(inquiry.__file__)), harness=local.sha(Path(local.__file__)),
                    material=local.sha(Path(encounter.__file__)), model=local.MODEL, server=local.sha(a.server),
                    device=a.device, idle=encounter.w.IDLE_MS, interval=SECONDS, spacing=encounter.SPACING,
                    followthrough=list(encounter.CASES), results={})
    if len(set(manifest["binaries"])) != 2:
        raise ValueError("distinct binaries required")
    with local.llama(a) as service:
        for n, (case, ((_, _, _, _, _, value), _)) in enumerate(encounter.CASES.items()):
            for arm in ((0, 1) if n % 2 == 0 else (1, 0)):
                name = f"{arm}-{case}"
                path = a.out / name
                row = local.run(a.binary[arm], service, path, case, encounter.w.IDLE_MS, SECONDS,
                                partial(encounter.prepare, case=case), encounter.messages(case),
                                sample_agency=True, spacing=encounter.SPACING)
                try:
                    row["readings_ms"] = inquiry.samples(path, [value, value])
                except (KeyError, ValueError) as exc:
                    # Retain every arm. Missing data still rejects the cohort.
                    row["complete"] = False
                    row["rejected"] = str(exc)
                manifest["results"][name] = row
                local.dump(a.out / "manifest.json", manifest)
    if incomplete := [k for k, row in manifest["results"].items() if not row["complete"]]:
        raise ValueError(f"incomplete cases: {incomplete}")


if __name__ == "__main__":
    main()

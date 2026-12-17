"""Prove workspace membership, local dependency paths and pinned integration contracts."""
import argparse
import json
from pathlib import Path
import subprocess
import sys


sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "release"))
from contract import pin, versions


SDK = {
    "pcs-plugin-protocol": set(),
    "pcs-plugin-ipc": {"pcs-plugin-protocol"},
    "pcs-plugin-sdk": {"pcs-plugin-ipc", "pcs-plugin-protocol"},
}
HOST = {
    "pcs-app": {"pcs-core", "pcs-infra", "pcs-adapters", "pcs-modules", "pcs-plugin-ipc"},
    "pcs-core": set(),
    "pcs-infra": {"pcs-core"},
    "pcs-adapters": {"pcs-core"},
    "pcs-modules": {"pcs-core"},
    **SDK,
}


def require(condition, message):
    if not condition:
        raise SystemExit(message)


def verify(project, expected, paths, version, sdk_version):
    data = json.loads(subprocess.check_output([
        "cargo", "metadata", "--offline", "--locked", "--format-version", "1",
        "--no-deps", "--manifest-path", str(project / "Cargo.toml"),
    ], cwd=project))
    packages = data["packages"]
    require(Path(data["workspace_root"]).resolve() == project, f"wrong workspace root for {project}")
    require(len(packages) == len(expected) and {p["name"] for p in packages} == expected.keys(),
            f"unexpected members in {project}: {[p['name'] for p in packages]}")
    for package in packages:
        name = package["name"]
        expected_version = sdk_version if name in SDK else version
        require(package["version"] == expected_version, f"release version drift in {name}")
        require(Path(package["manifest_path"]).resolve() == paths[name] / "Cargo.toml",
                f"shadow workspace member {name}")
        deps = [d for d in package["dependencies"] if d.get("path") or d["name"].startswith("pcs-")]
        require({d["name"] for d in deps} == expected[name], f"unexpected dependencies of {name}")
        for dep in deps:
            require(dep.get("path") and Path(dep["path"]).resolve() == paths[dep["name"]],
                    f"wrong source: {name} -> {dep['name']}")
    print(project.name, len(packages), "members and local edges verified")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pins", action="store_true", help="check committed recursive submodule revisions")
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[3]
    dev, voice = root / "dev", root / "plugins/live-voice"
    kit = dev / "plugin-kit"
    release = versions(root)
    sdk = release["pcs-sdk"]
    host_paths = {name: (kit if name in SDK else dev) / "crates" / name for name in HOST}
    verify(dev, HOST, host_paths, release["pcs"], sdk)
    verify(kit, SDK, host_paths, sdk, sdk)
    verify(voice, {"live-voice": {"pcs-plugin-sdk"}},
           {"live-voice": voice, "pcs-plugin-sdk": voice / "sdk/crates/pcs-plugin-sdk"},
           release["pcs-plugin-live-voice"], sdk)
    if args.pins:
        kit_id = pin(root, "dev/plugin-kit")
        pin(root, "webui")
        pin(root, "plugins/live-voice")
        require(pin(voice, "sdk") == kit_id, "host and voice use different SDK commits")
        print("recursive gitlinks matched", kit_id)
    print("release contracts agree", release)


if __name__ == "__main__":
    main()

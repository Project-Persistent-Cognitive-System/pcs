"""Read the checked-out component contracts and bind a distribution to exact Git sources."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import tomllib


ROOT = Path(__file__).resolve().parents[2]
NUMBER = r"(?:0|[1-9][0-9]*)"
VERSION = rf"{NUMBER}\.{NUMBER}\.{NUMBER}(?:-(?:alpha|beta|rc)\.[1-9][0-9]*)?"
TOPIC = r"(?:feat|fix|refactor|perf|exp|docs|test|build|ci|chore)/[a-z0-9]+(?:-[a-z0-9]+)*"
BRANCH = rf"(?:main|release/{NUMBER}\.{NUMBER}|{TOPIC})"
COMPONENTS = {"pcs-sdk": "dev/plugin-kit", "pcs-webui": "webui",
              "pcs-plugin-live-voice": "plugins/live-voice"}
CONTRACTS = {"plugin_api": 2, "ipc": "pcs.plugin.v2", "control": "/api/v1"}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def git(repo, *args):
    return subprocess.check_output(["git", "-C", repo, *args], text=True).strip()


def read(path):
    return path.read_text(encoding="utf-8")


def product_version(root=ROOT):
    version = tomllib.loads(read(root / "dev/Cargo.toml"))["workspace"]["package"]["version"]
    require(re.fullmatch(VERSION, version), "expected X.Y.Z or X.Y.Z-{alpha,beta,rc}.N")
    return version


def check_versions(version, web, lock, sdk, voice, manifest, fixture):
    require(web["version"] == lock["version"] == lock["packages"][""]["version"] == version,
            "WebUI and product versions must match")
    require(len(set(sdk)) == 1 and len(sdk) == 3, "SDK crate version skew")
    for value in [sdk[0], voice]:
        require(value == "0.1.1-alpha" or re.fullmatch(VERSION, value), "invalid component version")
    require(voice == manifest["version"] and manifest["id"] == "live-voice", "voice manifest drift")
    require(manifest["api"] == CONTRACTS["plugin_api"], "unsupported voice manifest API")
    require(manifest == fixture, "WebUI voice fixture must match the plugin manifest")


def versions(root=ROOT):
    kit = root / COMPONENTS["pcs-sdk"]
    voice = root / COMPONENTS["pcs-plugin-live-voice"]
    web = root / COMPONENTS["pcs-webui"]
    version = product_version(root)
    expected = "cfc7749b96f63bd31c3c42b5c471bf756814053e847c10f3eb003417bc523d30"
    for component in (root, kit, voice, web):
        require(hashlib.sha256((component / "LICENSE").read_bytes()).hexdigest() == expected,
                f"expected unmodified Apache-2.0 license in {component.name}")
    require(tomllib.loads(read(root / "dev/Cargo.toml"))["workspace"]["package"]["license"] == "Apache-2.0",
            "unexpected workspace license")
    for manifest in (root / "dev/crates").glob("*/Cargo.toml"):
        require(tomllib.loads(read(manifest))["package"].get("license") == {"workspace": True},
                f"license must inherit the workspace declaration in {manifest.parent.name}")

    def crate(path):
        return tomllib.loads(read(path / "Cargo.toml"))["package"]["version"]

    sdk = [crate(kit / "crates" / ("pcs-plugin-" + name)) for name in ("sdk", "ipc", "protocol")]
    check_versions(version, json.loads(read(web / "package.json")), json.loads(read(web / "package-lock.json")),
                   sdk, crate(voice), json.loads(read(voice / "manifest.json")),
                   json.loads(read(web / "server/voice-manifest.json")))
    protocol = kit / "crates/pcs-plugin-protocol"
    api = CONTRACTS["plugin_api"]
    require(f"pub const API: u32 = {api};" in read(protocol / "src/lib.rs").splitlines(),
            "SDK API mismatch")
    require("package " + CONTRACTS["ipc"] + ";" in read(protocol / "pcs.proto").splitlines(),
            "IPC package mismatch")
    require(f'm.api == {api}' in read(root / "dev/crates/pcs-app/src/extensions/package.rs"),
            "review manifest acceptance in host")
    require(f'.route("{CONTRACTS["control"]}/state"' in read(root / "dev/crates/pcs-adapters/src/control_plane.rs"),
            "review control API in host")
    return {"pcs": version, "pcs-webui": version, "pcs-sdk": sdk[0], "pcs-plugin-live-voice": crate(voice)}


def pin(root, path):
    repo = root / path
    sha = git(repo, "rev-parse", "HEAD")
    require(git(root, "ls-tree", "HEAD", "--", path) == f"160000 commit {sha}\t{path}",
            f"uninitialized or unpinned component: {path}")
    require(not git(repo, "status", "--porcelain", "--untracked-files=normal"), f"dirty component: {path}")
    return sha


def inventory(root=ROOT):
    release = versions(root)
    commits = {name: pin(root, path) for name, path in COMPONENTS.items()}
    require(pin(root / COMPONENTS["pcs-plugin-live-voice"], "sdk") == commits["pcs-sdk"],
            "host and voice must use the same SDK commit")
    require(not git(root, "status", "--porcelain", "--untracked-files=normal"), "dirty integration checkout")
    commits["pcs"] = git(root, "rev-parse", "HEAD")
    locks = {"pcs": "dev/Cargo.lock", "pcs-sdk": "dev/plugin-kit/Cargo.lock",
             "pcs-webui": "webui/package-lock.json", "pcs-plugin-live-voice": "plugins/live-voice/Cargo.lock"}
    return {"schema": 1, "contracts": CONTRACTS,
            "components": {key: {"version": release[key], "commit": commits[key],
                                  "lock_sha256": hashlib.sha256((root / lock).read_bytes()).hexdigest()}
                           for key, lock in locks.items()}}


def check_ref(root, ref, version, head_branch=""):
    if head_branch:
        require(re.fullmatch(TOPIC, head_branch), "expected a short topic branch for PRs")
    elif ref.startswith("refs/tags/"):
        tag = ref.removeprefix("refs/tags/")
        require(tag == "v" + version, "tag does not match the checked-out product")
        require(git(root, "cat-file", "-t", ref) == "tag", "release tag must be annotated")
        require(git(root, "for-each-ref", "--format=%(tag) %(*objecttype)", ref) == f"{tag} commit",
                "tag must name itself and directly identify a commit")
        require(git(root, "rev-parse", ref + "^{commit}") == git(root, "rev-parse", "HEAD"),
                "tag does not target this checkout")
        series = ".".join(version.split(".")[:2])
        refs = git(root, "for-each-ref", "--contains=HEAD", "--format=%(refname)",
                   "refs/remotes/origin/main", f"refs/remotes/origin/release/{series}")
        require(any(x in refs.splitlines() for x in ("refs/remotes/origin/main",
                    f"refs/remotes/origin/release/{series}")), "tag outside supported history")
    else:
        require(ref.startswith("refs/heads/") and re.fullmatch(BRANCH, ref.removeprefix("refs/heads/")),
                "invalid integration branch")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--github", action="store_true", help="check ref and PR branch policy")
    parser.add_argument("--out", type=Path, help="new file outside the source tree")
    args = parser.parse_args()
    if args.github:
        check_ref(ROOT, os.environ["GITHUB_REF"], product_version(), os.environ.get("GITHUB_HEAD_REF", ""))
    payload = json.dumps(inventory(), indent=2, sort_keys=True) + "\n"
    if args.out:
        with args.out.open("x", encoding="utf-8", newline="\n") as out:
            out.write(payload)
    else:
        print(payload, end="")

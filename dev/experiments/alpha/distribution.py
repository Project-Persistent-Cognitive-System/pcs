"""Build and execute the Rust quickstart from a trusted application zip, offline."""

import argparse
from functools import partial
import json
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import tomllib

import local

sys.path.insert(0, str(local.DEV / "release"))
from smoke import check, unpack


def build(root):
    guide = (root / "plugin-kit/PLUGIN_API.md").read_text(encoding="utf-8")
    project = root / "my-plugin"
    (project / "src").mkdir(parents=True)
    for language, path in (("toml", "Cargo.toml"), ("rust", "src/main.rs"), ("json", "manifest.json")):
        block = re.search(r"^```" + language + r"\n(.+?)^```", guide, re.M | re.S)
        check(block, f"missing quickstart code block for {language}")
        (project / path).write_text(block.group(1), encoding="utf-8")
    rust = subprocess.check_output(["rustc", "-V"], cwd=project)
    check(rust.startswith(b"rustc 1.96.0 "), "requires Rust 1.96.0")

    def cargo(*args):
        return subprocess.check_output(["cargo", *args, "--offline"], cwd=project)

    cargo("generate-lockfile")
    # Check all path edges, even for inactive targets. Resolving metadata for
    # every platform would also fetch unrelated non-Windows registry archives.
    graph = tomllib.loads((project / "Cargo.lock").read_text(encoding="utf-8"))
    paths = {p["name"] for p in graph["package"] if "source" not in p}
    check(paths == {"local-read", "pcs-plugin-sdk", "pcs-plugin-ipc", "pcs-plugin-protocol"},
          f"unexpected plugin dependency boundary {paths}")
    cargo("build", "--locked", "--target-dir", project / "target")
    # Cargo commonly hard-links the executable to target/debug/deps. The
    # package manager accepts only regular files with a single link.
    entry = project / "local-read.exe"
    shutil.copyfile(project / "target/debug/local-read.exe", entry)
    return entry


def install(kit, exe, config):
    def manage(*params):
        out = subprocess.check_output([sys.executable, "-B", kit / "pcs_plugin.py", "--config", config, *params],
                                      cwd=kit, env=local.environment())
        return json.loads(out)

    spec, packet = exe.parent / "manifest.json", config.parent / "example.pcsp"
    digest = manage("pack", spec, exe, packet)["sha256"]
    check(digest == local.sha(packet), "unexpected package digest")
    manage("install", packet, "--sha256", digest)
    manage("enable", "example", "--sha256", digest, "--trust-code", "--arena", "private", "--action", "read")
    return 1


def exercise(root):
    exe = build(root)
    path = root / "quickstart-trial"
    prompts = []

    def choose(messages):
        method = local.single_method(messages, "ext.example.read")
        prompts.append(method)
        return {"actions": [{"action_id": method, "args": {}}]}

    with local.scripted_planner(choose) as service:
        result = local.run(root / "pcs-app.exe", service, path, "quickstart", 180000, 5,
                           partial(install, root / "plugin-kit", exe), ["读取一次本地插件是否就绪。"])
    check(prompts == ["@1"], "expected a single prompt containing the plugin")
    trial = json.loads((path / "trial.json").read_text(encoding="utf-8"))
    turns = [turn for context in trial["state"]["contexts"] if context["arena_key"] == "private"
             for turn in context["recent_turns"] if turn["role"] == "Tool"]
    check(result["complete"] and len(turns) == 1, "expected exactly one tool result and no incomplete work")
    completed = [event["details"]["succeeded"] for event in trial["events"] if event["kind"] == "OutcomeVerified"]
    check(completed == [True], "unexpected number of completions or unverified action")
    value = json.loads(turns[0]["content"])
    check(turns[0]["label"]["integrity"] == "UntrustedExternal" and isinstance(value, dict)
          and set(value) == {"ready"} and value["ready"] is True, "unexpected quickstart value or trust level")
    print("PASS independent SDK build, installation, native dispatch, untrusted ready result (scripted planner)")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path, help="Trusted Windows zip and adjacent checksum")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="PCS-套件-") as temp:
        exercise(unpack(args.archive.resolve(), temp))

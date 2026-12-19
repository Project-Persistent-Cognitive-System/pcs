"""Create a Windows x64 test distribution from a trusted release build."""

import argparse
from collections import defaultdict
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import shutil
import struct
import subprocess
import tempfile
import tomllib
import zipfile

from contract import inventory, product_version


HERE = Path(__file__).resolve().parent
DEV = HERE.parent
VERSION = product_version()
NAME = f"PCS-{VERSION}-windows-x64"
KIT = ("LICENSE", "THIRD_PARTY_NOTICES.md", "README.md", "PLUGIN_API.md", "examples/meter.json", "examples/meter.py", "pcs_plugin.py", "pcs_sdk.py", "examples/counter.py", "examples/counter.json",
       "package.json", "node/index.mjs", "node/index.d.mts", "examples/pulse.mjs", "examples/pulse.json", "pcs_wire.py", "examples/sensor.py", "examples/sensor.json")
VOICE = DEV.parent / "plugins/live-voice"
RUST = {
    "pcs-plugin-protocol": ("Cargo.toml", "pcs.proto", "src/lib.rs", "src/pcs.plugin.v2.rs"),
    "pcs-plugin-ipc": ("Cargo.toml", "src/lib.rs", "src/channel.rs", "src/platform.rs", "src/tests.rs"),
    "pcs-plugin-sdk": ("Cargo.toml", "README.md", "src/lib.rs", "src/runtime.rs", "src/services.rs",
                       "src/session.rs", "src/tests.rs", "examples/roundtrip.rs"),
}
GUIDES = ("PLUGIN_API.md", "CONTROL_API.md", "BILLING.md", "MEMORY_CONTINUITY_SPEC.md")
FILES = set(GUIDES) | {"interaction_cli.py"} | {"plugin-kit/" + file for file in KIT} | {"pcs-app.exe", "launch.mjs", "Start.cmd", "README.md", "THIRD-PARTY.txt", "dist/index.html"}
FILES.update(f"plugin-kit/rust/{crate}/{file}" for crate, files in RUST.items() for file in files)
FILES.update({"LICENSE", "COPYRIGHT-library.html", "plugin-kit/live-voice.pcsp", "plugin-kit/live-voice.md",
              "plugin-kit/live-voice.LICENSE.txt", "plugin-kit/live-voice.THIRD-PARTY.txt"})
ASSET = re.compile(r"dist/assets/[A-Za-z0-9_-]+-[A-Za-z0-9_-]{8}\.(?:css|js|svg|webp)")
TARGET = "x86_64-pc-windows-msvc"


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def validated(paths):
    names = list(paths)
    if len({name.casefold() for name in names}) != len(names):
        raise ValueError("Duplicate archive names")
    extra = set(names) - FILES
    if not FILES.issubset(names) or any(not ASSET.fullmatch(name) for name in extra):
        raise ValueError("Missing required file or unexpected release payload")
    if not all(any(name.endswith(ext) for name in names) for ext in (".js", ".css")):
        raise ValueError("Missing WebUI assets")
    return sorted(names)


def check_binary(binary):
    with binary.open("rb") as exe:
        if exe.read(2) != b"MZ":
            raise ValueError("Expected Windows PE file")
        exe.seek(60)
        exe.seek(struct.unpack("<I", exe.read(4))[0])
        if exe.read(6) != b"PE\0\0\x64\x86":
            raise ValueError("Expected x86-64 PE file")
    version = subprocess.check_output([binary, "--version"], timeout=10, text=True).strip()
    if version != f"pcs-app {VERSION}":
        raise ValueError(f"Expected pcs-app {VERSION}")
    return version


def rust_notices(stage):
    project, root = DEV, "pcs-app"
    env = dict(os.environ)
    if not subprocess.check_output(["rustc", "--version"], env=env).startswith(b"rustc 1.96.0 "):
        raise ValueError("Expected Rust stable 1.96.0")
    metadata = json.loads(subprocess.check_output([
        "cargo", "metadata", "--offline", "--locked", "--format-version", "1",
        "--filter-platform", TARGET, "--manifest-path", project / "Cargo.toml",
    ], env=env))
    sysroot = Path(subprocess.check_output(["rustc", "--print", "sysroot"], text=True).strip())
    shutil.copyfile(sysroot / "share/doc/rust/COPYRIGHT-library.html", stage / "COPYRIGHT-library.html")
    # Include lockfile-resolved transitive dependencies, excluding dev-only edges.
    packages = {pkg["id"]: pkg for pkg in metadata["packages"]}
    nodes = {node["id"]: node for node in metadata["resolve"]["nodes"]}
    pending = [pkg["id"] for pkg in packages.values() if pkg["name"] == root]
    seen = set()
    while pending:
        current = pending.pop()
        if current in seen:
            continue
        seen.add(current)
        for dep in nodes[current]["deps"]:
            if any(edge["kind"] != "dev" for edge in dep["dep_kinds"]):
                pending.append(dep["pkg"])
    texts = defaultdict(list)
    with (stage / "THIRD-PARTY.txt").open("a", encoding="utf-8", newline="\n") as out:
        print(f"\n{root} Rust dependencies (including build dependencies)\n", file=out)
        for pkg in sorted((packages[key] for key in seen if packages[key]["source"]),
                          key=lambda p: (p["name"], p["version"])):
            label = f'{pkg["name"]} {pkg["version"]}'
            print(label, pkg["license"] or "see package", file=out)
            folder = Path(pkg["manifest_path"]).parent
            if label == "eventsource-stream 0.2.3" and pkg["license"] == "MIT OR Apache-2.0":
                # Published crate omits license files. Elect Apache under its dual grant.
                print("  Apache-2.0 selected. Full terms in LICENSE at archive root.", file=out)
                continue
            found = False
            for path in sorted(folder.rglob("*")):
                rel = path.relative_to(folder).as_posix()
                if (pkg["name"], rel) in {("petgraph", "assets/LICENSE.md"),
                                          ("libsqlite3-sys", "sqlcipher/LICENSE")}:
                    continue  # Neither the mascot nor SQLCipher is distributed.
                if not re.fullmatch(r"(LICEN[CS]E|COPYING|NOTICE|COPYRIGHT)([-.][\w.-]+)?", path.name, re.I):
                    continue
                if not path.is_file() or not path.resolve().is_relative_to(folder.resolve()):
                    raise ValueError(f"Unexpected notice path for {label}")
                body = path.read_text(encoding="utf-8").strip()
                if not body:
                    raise ValueError(f"Empty notice for {label}")
                texts[body].append(f"{label} / {rel}")
                found = True
            if not found or not pkg["license"]:
                raise ValueError(f"Missing third-party notice for {label}")
            if pkg["name"] == "ring":
                # The corresponding pinned voice build carries the complete per-source ISC credits.
                notice = (stage / "plugin-kit/live-voice.THIRD-PARTY.txt").read_text("utf-8")
                if label + " / ISC source headers" not in notice:
                    raise ValueError(f"Review ISC credits for {label}")
                print("  Additional ISC credits in plugin-kit/live-voice.THIRD-PARTY.txt", file=out)
        for body, names in texts.items():
            print("\n" + ", ".join(names) + "\n\n" + body, file=out)


def pack(binary, out, voice_binary):
    sources = inventory()
    out.mkdir(exist_ok=True, parents=True)
    archive = out / (NAME + ".zip")
    checksum = out / (NAME + ".zip.sha256")
    if archive.exists() or checksum.exists():
        raise FileExistsError("Choose a fresh output directory")
    models = tomllib.loads((DEV / "config/models.toml").read_text(encoding="utf-8"))
    if any(p.get("api_key") or p.get("extra_headers") for p in models["providers"]):
        raise ValueError("Unexpected inline credentials or headers in bootstrap template")
    with tempfile.TemporaryDirectory(dir=out, prefix="pcs-build-") as temp:
        stage = Path(temp) / NAME
        stage.mkdir()
        shutil.copyfile(DEV.parent / "LICENSE", stage / "LICENSE")
        shutil.copyfile(binary, stage / "pcs-app.exe")
        version = check_binary(stage / "pcs-app.exe")
        # The launch guide moves one directory up, beside the other guides.
        guide = (HERE / "README.md").read_text(encoding="utf-8")
        (stage / "README.md").write_text(guide.replace("](../", "]("), encoding="utf-8", newline="\n")
        for guide in GUIDES:
            shutil.copyfile(DEV / guide, stage / guide)
        shutil.copyfile(DEV / "experiments/plugin-v2/interaction_cli.py", stage / "interaction_cli.py")
        (stage / "plugin-kit/examples").mkdir(parents=True)
        (stage / "plugin-kit/node").mkdir()
        for file in KIT:
            shutil.copyfile(DEV / "plugin-kit" / file, stage / "plugin-kit" / file)
        for crate, files in RUST.items():
            for file in files:
                dest = stage / "plugin-kit/rust" / crate / file
                dest.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(DEV / "plugin-kit/crates" / crate / file, dest)
        # Resolve repository-only links against the pinned source, not an arbitrary branch.
        sdk_sha = sources["components"]["pcs-sdk"]["commit"]
        sdk_url = f"https://github.com/Project-Persistent-Cognitive-System/pcs-sdk/blob/{sdk_sha}/"
        notice = stage / "plugin-kit/THIRD_PARTY_NOTICES.md"
        notice.write_text(re.sub(r"\]\((?!LICENSE\)|https?://)([^)]+)\)",
                                 lambda m: "](" + sdk_url + m[1] + ")", notice.read_text("utf-8")),
                          encoding="utf-8", newline="\n")

        revision = sources["components"]["pcs-plugin-live-voice"]["commit"]
        repo = f"https://github.com/Project-Persistent-Cognitive-System/pcs-plugin-live-voice/blob/{revision}"
        voice_guide = (VOICE / "README.md").read_text(encoding="utf-8")
        (stage / "plugin-kit/live-voice.md").write_text(
            voice_guide.replace("](.github/", f"]({repo}/.github/")
                       .replace("](manifest.json)", f"]({repo}/manifest.json)")
                       .replace("](LICENSE)", "](live-voice.LICENSE.txt)"),
            encoding="utf-8", newline="\n")
        # Copy to break the hard link Cargo creates for a release executable.
        payload = Path(temp) / "payload.exe"
        shutil.copyfile(voice_binary, payload)
        subprocess.run([os.sys.executable, "-B", stage / "plugin-kit/pcs_plugin.py", "pack",
                        VOICE / "manifest.json", payload, stage / "plugin-kit/live-voice.pcsp"], check=True)
        (stage / "Start.cmd").write_bytes(
            b'@echo off\r\nsetlocal\r\nnode "%~dp0launch.mjs"\r\n'
            b'if errorlevel 1 (\r\n  echo Check Node.js 26 and README.md.\r\n'
            b'  pause\r\n  exit /b 1\r\n)\r\n')
        subprocess.run(["node", HERE / "build-web.mjs", stage], check=True)
        notices = Path(temp) / "notices"
        subprocess.run([os.sys.executable, "-B", VOICE / "tools/release.py", "--notices-out", notices],
                       check=True)
        for suffix in ("LICENSE.txt", "THIRD-PARTY.txt"):
            file, = notices.glob(f"live-voice-*-{TARGET}.{suffix}")
            shutil.copyfile(file, stage / f"plugin-kit/live-voice.{suffix}")
        rust_notices(stage)
        files = validated(path.relative_to(stage).as_posix()
                          for path in stage.rglob("*") if path.is_file())
        manifest = {
            "sources": sources,
            "package": NAME, "binary": version, "node": "26.x", "target": TARGET,
            "files": {name: {"bytes": (stage / name).stat().st_size, "sha256": digest(stage / name)}
                      for name in files},
        }
        (stage / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n",
                                             encoding="utf-8", newline="\n")
        candidate = Path(temp) / archive.name
        with zipfile.ZipFile(candidate, "x", compression=zipfile.ZIP_DEFLATED) as z:
            for name in [*files, "manifest.json"]:
                z.write(stage / name, NAME + "/" + name)
        line = digest(candidate) + "  " + archive.name
        candidate.rename(archive)
        with checksum.open("x", encoding="ascii", newline="\n") as out_hash:
            print(line, file=out_hash)
        print(f"{len(files)} payload files + manifest, {archive.stat().st_size} bytes")
        print(line)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True, help="Trusted release pcs-app.exe")
    parser.add_argument("--out", type=Path, required=True, help="Output directory (no overwrites)")
    parser.add_argument("--voice-binary", type=Path, default=VOICE / "target/release/live-voice.exe",
                        help="Trusted local release build of the voice plugin")
    options = parser.parse_args()
    pack(options.binary.resolve(strict=True), options.out.resolve(), options.voice_binary.resolve(strict=True))

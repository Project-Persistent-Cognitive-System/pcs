"""Unpack and exercise a trusted Windows test package without using an existing instance."""

import argparse
from contextlib import closing, contextmanager
from http.client import HTTPConnection
import json
import os
import posixpath
from pathlib import Path
from queue import Queue
import re
import runpy
import socket
import sqlite3
import subprocess
import tempfile
from threading import Event, Thread
import time
import tomllib
from urllib.parse import unquote, urlsplit
import zipfile

from contract import inventory
from package import NAME, VERSION, digest, validated


suite = runpy.run_path(str(Path(__file__).resolve().parents[2] / "test_config/control-auth-offline.py"))
check, exchange, status = suite["check"], suite["exchange"], suite["status"]
AUTH, BUNDLE = suite["AUTH"], suite["BUNDLE"]
HOST = "127.0.0.1"
ENV = {key: val for key, val in os.environ.items() if key.upper() not in
       {"NODE_OPTIONS", "NODE_PATH", "PCS_CONTROL_TOKEN", "NODE_USE_ENV_PROXY"}}
ENV["RUST_LOG"] = "off"


def verify_guide_links(root, files):
    # Compare against the exact packaged names, even on case-insensitive hosts.
    available = set(files)
    for name in sorted(available):
        if not name.endswith(".md"):
            continue
        text = (root / name).read_text(encoding="utf-8")
        for url in re.findall(r"\]\(([^)\n ]+)\)", text):
            link = urlsplit(url)
            if link.scheme in ("https", "http") or url.startswith("#"):
                continue
            target = posixpath.normpath(posixpath.join(posixpath.dirname(name), unquote(link.path)))
            check(not link.scheme and not link.netloc and target in available, f"missing guide link {name} -> {url}")


def unpack(archive, tmp):
    checksum = archive.with_suffix(".zip.sha256").read_text(encoding="ascii").strip()
    check(checksum == digest(archive) + "  " + archive.name, "SHA256 mismatch")
    with zipfile.ZipFile(archive) as z:
        names = z.namelist()
        check(names.count(NAME + "/manifest.json") == 1, "manifest missing or duplicated")
        manifest = json.loads(z.read(NAME + "/manifest.json"))
        check(manifest["package"] == NAME, "wrong package name")
        files = validated(manifest["files"])
        check(manifest["binary"] == f"pcs-app {VERSION}", "wrong binary version")
        check(manifest["sources"] == inventory(), "different component, revision, lock or contract")
        check(sorted(names) == sorted(NAME + "/" + n for n in [*files, "manifest.json"]),
              "unexpected archive entry")
        z.extractall(tmp)
    root = Path(tmp) / NAME
    for name in files:
        path = root / name
        check(manifest["files"][name] == {"bytes": path.stat().st_size, "sha256": digest(path)},
              f"manifest mismatch in {name}")
    license_text = (Path(__file__).resolve().parents[2] / "LICENSE").read_bytes()
    for name in ("LICENSE", "plugin-kit/LICENSE", "plugin-kit/live-voice.LICENSE.txt"):
        check((root / name).read_bytes() == license_text, f"license mismatch in {name}")
    third_party = (root / "THIRD-PARTY.txt").read_text("utf-8")
    for marker in ("@lobehub/icons-static-svg ", "lucide-react ", "third_party/fiat/LICENSE",
                   "src/unicode_tables/LICENSE-UNICODE", "src/spin/LICENSE", "Apache-2.0 selected"):
        check(marker in third_party, f"missing attribution: {marker}")
    voice = (root / "plugin-kit/live-voice.THIRD-PARTY.txt").read_text("utf-8")
    check("ISC source headers" in voice and "CDLA-Permissive-2.0" in voice, "missing voice attribution")
    check((root / "COPYRIGHT-library.html").stat().st_size > 0, "empty standard library notices")
    verify_guide_links(root, files)
    check(not (root / "instance").exists(), "packaged instance data")
    print("PASS SHA256, allowlist, manifest,", len(files), "payload files,", manifest["binary"])
    return root


def reject_collision(root):
    # A listening service occupying the configured API port must receive no request.
    with socket.socket() as occupied:
        occupied.bind((HOST, 8787))
        occupied.listen()
        result = subprocess.run(["node", "launch.mjs"], cwd=root, env=ENV,
                                capture_output=True, timeout=10)
        check(result.returncode != 0 and b"8787" in result.stderr, "did not refuse occupied API port")
        occupied.settimeout(0.1)
        try:
            conn, _ = occupied.accept()
        except TimeoutError:
            pass
        else:
            conn.close()
            raise AssertionError("launcher connected to an unrelated service")
        check(not (root / "instance").exists(), "port preflight changed instance data")


def verify_static(root, port):
    for path in (root / "dist").rglob("*"):
        if not path.is_file():
            continue
        url = "/" if path.name == "index.html" else "/" + path.relative_to(root / "dist").as_posix()
        conn = HTTPConnection(HOST, port, timeout=3)
        try:
            conn.request("GET", url)
            response = conn.getresponse()
            check(response.status == 200 and response.read() == path.read_bytes(), f"bad asset: {url}")
        finally:
            conn.close()


@contextmanager
def launch(root, web, api, first):
    command = ["cmd.exe", "/d", "/c", "Start.cmd"] if first else ["node", "launch.mjs", "--port", str(web)]
    process = subprocess.Popen(command, cwd=root, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                               stderr=subprocess.STDOUT, env=ENV, creationflags=subprocess.CREATE_NO_WINDOW)
    pairs = Queue()
    ready = Event()

    def read_output():
        for line in process.stdout:
            if line.startswith(f"PCS WebUI http://{HOST}:{web} ".encode("ascii")):
                ready.set()
            if re.fullmatch(rb"[\w-]{43}", line.strip()):
                pairs.put(line.strip().decode("ascii"))

    reader = Thread(target=read_output, daemon=True)
    reader.start()
    try:
        deadline = time.monotonic() + 35
        while not ready.wait(0.1):
            check(process.poll() is None and time.monotonic() < deadline, "launcher did not become ready")
        check(pairs.empty(), "redirected launcher exposed a pairing code without a local request")
        suite["wait_listener"](web, process)
        check(exchange(web, "/_webui/runtime") == {"mode": "live", "upstream": f"http://{HOST}:{api}"},
              "wrong WebUI mode or target")
        status(web, "totp", not first)
        exchange(web, BUNDLE, expected=401)
        exchange(web, BUNDLE, expected=403, origin="http://example.invalid")
        suite["expect_public_state"](web)
        yield process, pairs
    finally:
        if process.poll() is None:
            try:
                if first:
                    process.stdin.write(b":quit\n")
                process.stdin.close()
            except BrokenPipeError:
                pass
        try:
            process.wait(timeout=38)
        except subprocess.TimeoutExpired:
            subprocess.run(["taskkill.exe", "/F", "/T", "/PID", str(process.pid)], check=False)
            process.wait(timeout=10)
            raise
        reader.join(timeout=3)
        process.stdout.close()
        check(process.returncode == 0 and not reader.is_alive(), "launcher or child did not exit cleanly")
        for port in (api, web):
            with socket.socket() as sock:
                sock.settimeout(0.3)
                check(sock.connect_ex((HOST, port)) != 0, f"listener remained on {port}")


def voice_install(root, config):
    """Exercise the packaged native artifact without credentials, network or audio hardware."""
    kit = root / "plugin-kit"
    cmd = [os.sys.executable, "-B", kit / "pcs_plugin.py", "--config", config]
    voice = kit / "live-voice.pcsp"
    sha = digest(voice)

    def manage(*args):
        subprocess.run([*cmd, *args], env=ENV, cwd=root, stdout=subprocess.DEVNULL, check=True, timeout=15)

    manage("install", voice, "--sha256", sha)
    manage("enable", "demo", "--trust-code", "--sha256", sha, "--arena", "public",
           "--observe", "--action", "converse", "--resource", "converse=speech", "--project", "style")
    deadline = time.monotonic() + 12
    while time.monotonic() < deadline:
        status_file = config / "extensions.status.json"
        if status_file.exists():
            state = json.loads(status_file.read_text(encoding="utf-8"))
            if state["version"] == 2 and any(i["instance"] == "demo" and i["state"] == "active"
                    and i["sha256"] == sha and i["generation"] for i in state["instances"]):
                manage("disable", "demo")
                print("PASS isolated native v2 install, digest, dual-channel handshake, catalog")
                return
        time.sleep(.1)
    raise TimeoutError("native v2 plugin did not activate")


def exercise(root):
    with socket.socket() as probe:
        probe.bind((HOST, 8788))
    reject_collision(root)
    with launch(root, 8788, 8787, True) as (process, pairs):
        verify_static(root, 8788)
        process.stdin.write(b":pair\n")
        process.stdin.flush()
        enrollment = exchange(8788, AUTH + "/pair/begin", {"pairing_code": pairs.get(timeout=12)})
        otp = suite["otp_factory"](enrollment["otpauth_uri"])
        while time.time() % 30 > 25:
            time.sleep(0.2)
        session = exchange(8788, AUTH + "/pair/confirm", {
            "enrollment_id": enrollment["enrollment_id"], "code": otp(int(time.time() // 30) - 1),
        })["token"]
        status(8788, "totp", True, True, session)
        exchange(8788, BUNDLE, bearer=session)
        exchange(8788, AUTH + "/logout", {}, session, 204)
        exchange(8788, BUNDLE, bearer=session, expected=401)
    print("PASS occupied port, Start.cmd, all WebUI assets, proxy, anonymous access, TOTP, logout, :quit")
    instance = root / "instance"
    check(any((instance / "data").glob("*.sqlite3*")), "database missing")
    check(not list(instance.rglob("control_token")), "unexpected legacy token")
    config = instance / "config"
    check(not list(instance.rglob("*.plugins.sqlite3")), "disabled plugin allocated storage")
    settings = config / "plugins.json"
    binary = root / "pcs-app.exe"
    cmd = [binary, "--offline", "--config", config]
    listing = subprocess.check_output([binary, "plugins"], cwd=root, env=ENV, timeout=10)
    check(f"clock {VERSION} api=1".encode() in listing, "clock unavailable")
    settings.write_text('{"version":1,"enabled":[{"id":"clock"}]}', encoding="utf-8")
    subprocess.run([*cmd, "--check-only"], cwd=root, env=ENV, timeout=10, check=True)
    check(not list(instance.rglob("*.plugins.sqlite3")), "preflight started a plugin")
    models = tomllib.loads((config / "models.toml").read_text(encoding="utf-8"))
    check(not any(p.get("api_key") or p.get("extra_headers") for p in models["providers"]),
          "unexpected inline credentials in generated templates")
    seeds = tomllib.loads((config / "personas/default_seeds.toml").read_text(encoding="utf-8"))
    check(seeds["seed_episodes"] == [], "expected clean bootstrap profile")
    api, web = suite["ports"](2)
    suite["set_port"](config, api)
    with launch(root, web, api, False):
        renewed = exchange(web, AUTH + "/login", {"code": otp(int(time.time() // 30))})["token"]
        status(web, "totp", True, True, renewed)
        voice_install(root, config)
        exchange(web, BUNDLE, bearer=renewed)
    print("PASS persisted binding, changed ports, re-login, stdin EOF, listener shutdown")
    (sidecar,) = instance.rglob("*.plugins.sqlite3")

    def clock_state():
        with closing(sqlite3.connect(sidecar.as_uri() + "?mode=ro", uri=True)) as db:
            return db.execute("SELECT plugin_id, schema_version, revision, payload FROM snapshots").fetchall()

    check(clock_state() == [("clock", 1, 1, b"1")], "unexpected first clock checkpoint")
    for enabled, expected in [([], 1), ([{"id": "clock"}], 2)]:
        settings.write_text(json.dumps({"version": 1, "enabled": enabled}), encoding="utf-8")
        subprocess.run(cmd, input=b":quit\n", cwd=root, env=ENV, timeout=20, check=True)
        check(clock_state() == [("clock", 1, expected, str(expected).encode())],
              "disabled state changed or restart lost plugin data")
    print("PASS plugin discovery, read-only validation, activation, disable and reactivation")
    runtime = config / "runtime.toml"
    source = runtime.read_text(encoding="utf-8")
    disabled = source.replace("allow_unauthenticated_local_control = false",
                              "allow_unauthenticated_local_control = true")
    check(source != disabled, "unexpected bootstrap control mode")
    runtime.write_text(disabled, encoding="utf-8")
    result = subprocess.run(["node", "launch.mjs"], cwd=root, env=ENV, capture_output=True, timeout=10)
    check(result.returncode != 0 and "禁止免鉴权".encode() in result.stderr, "unsafe configuration accepted")
    print("PASS unauthenticated configuration rejected")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, required=True)
    archive = parser.parse_args().archive.resolve(strict=True)
    with tempfile.TemporaryDirectory(prefix="PCS 解包 验证 ", dir=archive.parent) as tmp:
        exercise(unpack(archive, tmp))

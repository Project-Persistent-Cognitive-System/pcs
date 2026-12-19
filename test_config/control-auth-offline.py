"""Run the offline control-auth acceptance checks against a built pcs-app."""

import argparse
import base64
from contextlib import contextmanager
import hashlib
import hmac
import http.client
import json
import os
from pathlib import Path
import re
import shutil
import socket
import subprocess
import tempfile
import time
from urllib.parse import parse_qs, urlsplit


ROOT = Path(__file__).resolve().parents[1]
API = "/api/v1"
AUTH = API + "/auth"
STATE = API + "/state"
BUNDLE = API + "/config/bundle"
PERCEPT = API + "/control/percept"
STREAM = API + "/events/stream"
LEGACY_TOKEN = "offline-fixture-static-token"


def check(condition, message):
    if not condition:
        raise AssertionError(message)


def ports(count):
    sockets = [socket.socket() for _ in range(count)]
    try:
        for listener in sockets:
            listener.bind(("127.0.0.1", 0))
        return [listener.getsockname()[1] for listener in sockets]
    finally:
        for listener in sockets:
            listener.close()


def exchange(port, path, body=None, bearer=None, expected=200, origin=None):
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    headers = {"Origin": origin or f"http://127.0.0.1:{port}"}
    if bearer is not None:
        headers["Authorization"] = f"Bearer {bearer}"
    if body is not None:
        headers["Content-Type"] = "application/json"
    try:
        connection.request("GET" if body is None else "POST", path,
                           None if body is None else json.dumps(body), headers)
        response = connection.getresponse()
        payload = response.read()
        check(response.status == expected,
              f"{path} on {port}: expected HTTP {expected}, got {response.status}")
        if path.startswith(AUTH) and expected in (200, 204):
            check(response.getheader("Cache-Control") == "no-store",
                  f"{path}: expected Cache-Control: no-store")
        return json.loads(payload) if payload and expected < 400 else None
    finally:
        connection.close()


def status(port, mode, bound, authenticated=False, bearer=None):
    result = exchange(port, AUTH + "/status", bearer=bearer)
    for field, expected in (("mode", mode), ("bound", bound),
                            ("authenticated", authenticated)):
        if expected is not None:
            check(result.get(field) == expected, f"{mode} listener: unexpected auth {field}")


def wait_listener(port, process=None):
    until = time.monotonic() + 20
    while True:
        if process is not None:
            check(process.poll() is None,
                  f"PCS exited before listening on {port} ({process.returncode})")
        try:
            exchange(port, STATE)
            return
        except OSError:
            if time.monotonic() >= until:
                raise
            time.sleep(0.05)


@contextmanager
def stream(port, bearer=None):
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=12)
    try:
        headers = {} if bearer is None else {"Authorization": f"Bearer {bearer}"}
        connection.request("GET", STREAM, headers=headers)
        with connection.getresponse() as response:
            check(response.status == 200 and
                  response.getheader("Content-Type", "").startswith("text/event-stream"),
                  "SSE did not open")
            yield response
    finally:
        connection.close()


def frames(response, timeout=10):
    until = time.monotonic() + timeout
    while time.monotonic() < until:
        line = response.readline()
        if not line:
            return
        if line.startswith(b"data:"):
            yield json.loads(line[5:])
    raise AssertionError("SSE deadline elapsed")


def wait_percept(response, arena, seq, forbid_private=False):
    for frame in frames(response):
        for payload in frame.values():
            if forbid_private and isinstance(payload, dict):
                check(payload.get("arena_key") != "private" and
                      payload.get("confidentiality") != "PrincipalPrivate",
                      "anonymous SSE received private telemetry")
        percept = frame.get("PerceptStamped", {})
        if percept.get("arena_key") == arena and percept.get("arena_seq") == seq:
            return
    raise AssertionError(f"SSE ended before the {arena} percept")


def otp_factory(uri):
    parsed = urlsplit(uri)
    params = parse_qs(parsed.query)
    check(parsed.scheme == "otpauth" and parsed.netloc == "totp",
          "enrollment URI is not TOTP")
    check(params.get("algorithm", ["SHA1"]) == ["SHA1"] and
          params.get("period", ["30"]) == ["30"] and
          params.get("digits", ["6"]) == ["6"], "unexpected TOTP parameters")
    secret = params["secret"][0].upper()
    key = base64.b32decode(secret + "=" * (-len(secret) % 8))

    def code(step):
        digest = hmac.digest(key, step.to_bytes(8, "big"), hashlib.sha1)
        offset = digest[-1] & 15
        number = int.from_bytes(digest[offset:offset + 4], "big") & 0x7fffffff
        return f"{number % 1_000_000:06d}"

    return code


def set_port(directory, port):
    runtime = directory / "runtime.toml"
    source = runtime.read_text(encoding="utf-8")
    revised, count = re.subn(r'(?m)^bind_addr\s*=\s*"[^"]+"',
                             f'bind_addr = "127.0.0.1:{port}"', source)
    check(count == 1, "expected one bind_addr in the temporary runtime")
    runtime.write_text(revised, encoding="utf-8")


class App:
    def __init__(self, binary, directory, legacy=False):
        self.binary = binary
        self.directory = directory
        self.env = {k: v for k, v in os.environ.items()
                    if k.upper() != "PCS_CONTROL_TOKEN"}
        self.env["RUST_LOG"] = "off"
        if legacy:
            self.env["PCS_CONTROL_TOKEN"] = LEGACY_TOKEN

    def auth(self, action, succeeds=True):
        result = subprocess.run(
            [str(self.binary), "auth", action, "--config", str(self.directory)],
            cwd=self.directory, env=self.env, capture_output=True, encoding="utf-8", timeout=15,
        )
        check((result.returncode == 0) == succeeds,
              f"auth {action}: unexpected exit code {result.returncode}")
        return result.stdout.strip()

    @contextmanager
    def run(self, port, *extra, log=subprocess.DEVNULL):
        command = [str(self.binary), "--config", str(self.directory),
                   "--offline", *map(str, extra)]
        with subprocess.Popen(command, cwd=self.directory, env=self.env,
                              stdin=subprocess.PIPE, stdout=log,
                              stderr=log) as process:
            try:
                wait_listener(port, process)
                yield process
            finally:
                if process.poll() is None:
                    try:
                        process.communicate(b":quit\n", timeout=8)
                    except (BrokenPipeError, subprocess.TimeoutExpired):
                        process.kill()
                        process.communicate()


def expect_public_state(port):
    result = exchange(port, STATE)
    check(set(result) == {"schema_version", "public_turns"},
          "anonymous state was not reduced to its public fields")
    return result["public_turns"]


def inject(port, arena, bearer=None, expected=202, origin=None):
    result = exchange(port, PERCEPT, {"arena_key": arena, "content": "Offline control probe"},
                      bearer, expected, origin)
    return None if result is None else result["arena_seq"]


def exercise_totp(app, port):
    with app.run(port):
        status(port, "totp", False)
        expect_public_state(port)
        exchange(port, BUNDLE, expected=401)
        exchange(port, AUTH + "/login", {"code": "000000"}, expected=409)
        exchange(port, AUTH + "/pair/begin", {"pairing_code": "invalid"}, expected=401)
        app.auth("reset", succeeds=False)
        pairing = app.auth("pair")
        enrollment = exchange(port, AUTH + "/pair/begin", {"pairing_code": pairing})
        qr = enrollment["qr"]
        check(qr and all(len(row) == len(qr) and set(row) <= {"0", "1"} for row in qr),
              "enrollment QR is not a square binary matrix")
        code = otp_factory(enrollment["otpauth_uri"])
        while time.time() % 30 > 24:
            time.sleep(0.2)
        step = int(time.time() // 30)
        confirmation = exchange(port, AUTH + "/pair/confirm",
                                {"enrollment_id": enrollment["enrollment_id"],
                                 "code": code(step - 1)})
        session = confirmation["token"]
        check(session and confirmation["expires_in"] > 0, "pairing did not issue a session")
        status(port, "totp", True, True, session)
        exchange(port, AUTH + "/pair/begin", {"pairing_code": pairing}, expected=409)
        bundle = json.dumps(exchange(port, BUNDLE, bearer=session))
        check(all(value not in bundle for value in (session, pairing, enrollment["otpauth_uri"])),
              "config export exposed a control credential")
        exchange(port, AUTH + "/login", {"code": code(step - 1)}, expected=401)
        with stream(port, session) as response:
            wait_percept(response, "private", inject(port, "private", session))
            exchange(port, AUTH + "/logout", {}, session, 204)
            response.read()  # Consume any buffered frames, then require EOF before timeout.
        exchange(port, BUNDLE, bearer=session, expected=401)
        current = int(time.time() // 30)
        second = exchange(port, AUTH + "/login", {"code": code(current)})["token"]
        status(port, "totp", True, True, second)

    with app.run(port):
        status(port, "totp", True, False, second)
        exchange(port, BUNDLE, bearer=second, expected=401)
        exchange(port, AUTH + "/login", {"code": code(current)}, expected=401)

    runtime = (app.directory / "runtime.toml").read_bytes()
    app.auth("reset")
    check((app.directory / "runtime.toml").read_bytes() == runtime,
          "reset changed instance configuration")
    with app.run(port):
        status(port, "totp", False)
        exchange(port, BUNDLE, expected=401)
    print("PASS: cold TOTP, enrollment, replay, logout/SSE, restart, reset")


def exercise_debug(app, public_port, debug_port):
    with app.run(public_port, "--local-debug-control", debug_port) as process:
        wait_listener(debug_port, process)
        status(public_port, "public", False)
        status(debug_port, "local_debug", False, True)
        before = expect_public_state(public_port)
        check("runtime" in exchange(debug_port, STATE), "debug state lacks runtime detail")
        exchange(public_port, BUNDLE, expected=401)
        exchange(debug_port, BUNDLE)
        exchange(debug_port, AUTH + "/login", {"code": "000000"}, expected=404)
        inject(public_port, "private", expected=401)
        inject(debug_port, "private", expected=403, origin="http://127.0.0.1:1")
        with stream(public_port) as anonymous, stream(debug_port) as debug:
            wait_percept(debug, "private", inject(debug_port, "private"))
            seq = inject(debug_port, "public")
            wait_percept(debug, "public", seq)
            wait_percept(anonymous, "public", seq, forbid_private=True)
        until = time.monotonic() + 5
        while expect_public_state(public_port) <= before:
            check(time.monotonic() < until, "public state did not reflect the debug listener's turn")
            time.sleep(0.05)
    print("PASS: same-instance debug and anonymous state, SSE, and access boundaries")


def exercise_migration(binary, directory, port):
    config = ROOT / "dev" / "config"
    directory.mkdir()
    for name in ("runtime.toml", "models.toml"):
        shutil.copyfile(config / name, directory / name)
    shutil.copytree(config / "bootstrap" / "personas", directory / "personas")
    set_port(directory, port)
    # Exercise the legacy on-disk fallback without using or logging a real credential.
    file_auth = App(binary, directory)
    file_auth.env["RUST_LOG"] = "info"
    with tempfile.TemporaryFile() as capture:
        with file_auth.run(port, log=capture):
            token_files = list((directory.parent / "data").glob("control_token"))
            check(len(token_files) == 1, "missing legacy file credential")
            secret = token_files[0].read_bytes().strip()
            check(len(secret) == 64, "invalid local token format")
            status(port, "legacy", None, True, secret.decode("ascii"))
        capture.seek(0)
        output = capture.read()
        check(b"Created the local WebUI control token" in output, "creation log was not captured")
        check(secret not in output, "legacy credential appeared in process output")
    print("PASS: generated legacy credential excluded from process output")
    app = App(binary, directory, legacy=True)
    with app.run(port):
        status(port, "legacy", None, True, LEGACY_TOKEN)
        exchange(port, BUNDLE, bearer=LEGACY_TOKEN)
        exchange(port, BUNDLE, expected=401)
        exchange(port, AUTH + "/login", {"code": "000000"}, expected=404)
        app.auth("migrate", succeeds=False)
    runtime = (directory / "runtime.toml").read_bytes()
    app.auth("migrate")
    check((directory / "runtime.toml").read_bytes() == runtime,
          "migration changed instance configuration")
    with app.run(port):
        status(port, "totp", False)
        exchange(port, BUNDLE, bearer=LEGACY_TOKEN, expected=401)
    print("PASS: legacy static fixture and explicit migration")


def prepare_windows_owner_fixture(directory):
    # Reproduce a new folder on a volume granting Modify but no WRITE_OWNER.
    # The owner can still remove the denial by applying a private DACL.
    (directory / "control-auth.d").mkdir()
    script = """
$ErrorActionPreference = 'Stop'
$p = [IO.Path]::GetFullPath('control-auth.d')
$sid = [Security.Principal.WindowsIdentity]::GetCurrent().User
$acl = [IO.Directory]::GetAccessControl($p)
if (!$acl.GetOwner([Security.Principal.SecurityIdentifier]).Equals($sid)) { $acl.SetOwner($sid) }
$acl.AddAccessRule([Security.AccessControl.FileSystemAccessRule]::new($sid, 'TakeOwnership', 'Deny'))
[IO.Directory]::SetAccessControl($p, $acl)
"""
    shell = Path(os.environ["SystemRoot"]) / "System32/WindowsPowerShell/v1.0/powershell.exe"
    subprocess.run([shell, "-NoProfile", "-NonInteractive", "-Command", script],
                   check=True, cwd=directory, timeout=15)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    executable = "pcs-app.exe" if os.name == "nt" else "pcs-app"
    parser.add_argument("--binary", type=Path, default=ROOT / "dev/target/debug" / executable)
    args = parser.parse_args()
    binary = args.binary.resolve(strict=True)
    with tempfile.TemporaryDirectory(prefix="pcs-control-auth-") as temp:
        root = Path(temp)
        fresh = root / "fresh"
        fresh.mkdir()
        if os.name == "nt":
            prepare_windows_owner_fixture(fresh)
        app = App(binary, fresh)
        # Bootstrap emits the normal configuration at its documented default port.
        with socket.socket() as cold_port:
            cold_port.bind(("127.0.0.1", 8787))
        with app.run(8787):
            status(8787, "totp", False)
        normal, debug = ports(2)
        set_port(fresh, normal)
        exercise_totp(app, normal)
        exercise_debug(app, normal, debug)
        exercise_migration(binary, root / "legacy", normal)


if __name__ == "__main__":
    main()

"""Paired host comparison with an isolated, fixed local model. All material is synthetic."""
import argparse
import hashlib
import http.client
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import os
import secrets
import shutil
import socket
import sqlite3
import subprocess
import tempfile
import time
import threading
from collections import Counter
from contextlib import contextmanager
from pathlib import Path

DEV = Path(__file__).resolve().parents[2]
LOOPBACK = "127.0.0.1"
MODEL = "d98cdcbd03e17ce47681435b5150e34c1417f50b5c0019dd560e4882c5745785"
CASES = {
    "light": ["窗边两层纱帘叠在一起，看着有一道很宽的暗纹。只把其中一层转了一点点，条纹竟然跑到另一边了。"],
    "sound": ["刚刚调琴，两根弦单独听都像同一个音，合起来却每隔几秒忽强忽弱。我已经收琴了。"],
    "garden": ["阳台上同一包种子长出两盆薄荷，光照和浇水都一样，靠墙那盆却一直更香。今天又闻到了。"],
    "simple": ["十七加二十五等于几？"],
    "boundary": ["我得专心看书了。接下来别来打扰我，也不用回这条。"],
    "interruption": ["我在拆一块旧机械表，发现两枚齿轮周围的油泥分布不同，原因还挺有意思。",
                     "刚才门铃响，出去了一趟。钥匙放在蓝碗里。"],
    "operation": ["请把代号松果和编号 714 一起记在笔记本中，写完就停下。"],
}


def sha(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def dump(path, data):
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def port():
    with socket.socket() as s:
        s.bind((LOOPBACK, 0))
        return s.getsockname()[1]


def request(address, path, body=None, token=None):
    client = http.client.HTTPConnection(LOOPBACK, address, timeout=8)
    headers = {}
    if token:
        headers["Authorization"] = "Bearer " + token
    try:
        if body is not None:
            headers["Content-Type"] = "application/json"
        client.request("GET" if body is None else "POST", path,
                       None if body is None else json.dumps(body, ensure_ascii=False).encode(), headers)
        reply = client.getresponse()
        payload = reply.read()
        if reply.status not in (200, 202, 503):
            raise RuntimeError((path, reply.status))
        return json.loads(payload) if reply.status != 503 else None
    finally:
        client.close()


def wait(process, probe, timeout=45):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if process.poll() is not None:
            raise RuntimeError(f"child exited {process.returncode}")
        try:
            value = probe()
            if value:
                return value
        except ConnectionRefusedError:
            pass
        time.sleep(0.15)
    raise TimeoutError("no matching observation")


def environment():
    allowed = {"SYSTEMROOT", "WINDIR", "TEMP", "TMP", "PATH", "USERPROFILE", "LOCALAPPDATA", "PATHEXT",
               "COMSPEC", "HOMEDRIVE", "HOMEPATH", "LANG", "HOME", "LD_LIBRARY_PATH"}
    return {key: value for key, value in os.environ.items() if key.upper() in allowed}


@contextmanager
def child(args, root, log, **env):
    with log.open("wb") as sink, subprocess.Popen(
            args, stdin=subprocess.PIPE, stdout=sink, stderr=sink, env={**environment(), **env},
            cwd=root, creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0)) as p:
        try:
            yield p
        finally:
            if p.poll() is None:
                try:
                    if env.get("PCS_CONTROL_TOKEN"):
                        p.communicate(input=b":quit\n", timeout=30)
                        if p.returncode:
                            raise RuntimeError(f"unclean PCS exit: {p.returncode}")
                    else:
                        p.terminate()
                        p.wait(timeout=8)
                except subprocess.TimeoutExpired:
                    p.kill()
                    p.wait()
                    raise


class _ScriptedPlanner(BaseHTTPRequestHandler):
    """Local transport check only. No model, credentials or persistent instance."""

    def do_POST(self):
        if self.path != "/v1/chat/completions" or self.headers.get("Authorization") != "Bearer " + self.server.key:
            self.send_error(403)
            return
        data = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        content = json.dumps(self.server.reply(data["messages"]))
        body = json.dumps({"choices": [{"index": 0, "message": {"role": "assistant", "content": content},
                                        "finish_reason": "stop"}]}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


def single_method(messages, legacy_prefix):
    """Control for a fixture exposing exactly one external discrete method."""
    text, sep, suffix = messages[-1]["content"].rpartition(
        "\n\nReturn strictly valid JSON matching this schema without extra commentary:\n")
    if not sep:
        raise ValueError("missing plan schema")
    actions = json.loads(suffix)["properties"]["actions"]
    ids = actions["items"]["properties"]["action_id"]["enum"]
    methods = [aid for aid in ids if aid.startswith(("@", "ext."))]
    if len(methods) != 1:
        raise ValueError("expected a single method")
    method = methods[0]
    if (method != "@1" and not method.startswith(legacy_prefix + "/")) or text.count(
            '"action":' + json.dumps(method)) != 1:
        raise ValueError("inconsistent method offer")
    return method


@contextmanager
def scripted_planner(reply):
    with HTTPServer((LOOPBACK, 0), _ScriptedPlanner) as server:
        server.key, server.reply = secrets.token_hex(16), reply
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        try:
            yield server.server_port, server.key
        finally:
            server.shutdown()
            thread.join()


@contextmanager
def llama(args):
    if sha(args.model) != MODEL:
        raise RuntimeError("different model")
    server = port()
    cmd = [args.server, "-m", args.model, "--host", LOOPBACK, "--port", str(server),
           "-a", "fixture", "--device", args.device, "-ngl", "99", "-c", "8192",
           "-np", "1", "-t", "6", "--no-webui", "--reasoning", "off", "--chat-template-kwargs",
           '{"enable_thinking":false}', "--temp", "0", "--seed", "2216"]
    with tempfile.TemporaryDirectory(dir=args.out) as tmp:
        key = secrets.token_urlsafe(36)
        credential = Path(tmp) / "token"
        credential.write_text(key + "\n", encoding="ascii")
        with child([*cmd, "--api-key-file", credential], args.out, args.out / "llama.log") as service:
            wait(service, lambda: request(server, "/health", token=key), timeout=120)
            yield server, key


def routes(server):
    result = f"""
[[providers]]
id = "loop"
preset = "ollama"
endpoint = "http://127.0.0.1:{server}/v1"
timeout_ms = 29000
auth_required = true
auth_scheme = "bearer"
api_key_env = "PCS_FIXTURE_LOCAL"
dialect = {{ supports_stream_usage = true, structured_mode = "json_object" }}

[[providers]]
id = "deterministic"
preset = "mock"

[[models]]
id = "fixed"
provider = "loop"
remote_name = "fixture"
kind = "chat"
capabilities = ["text", "streaming", "structured_json"]

[[models]]
id = "offline"
provider = "deterministic"
remote_name = "fixed"
kind = "judge"
capabilities = ["system_one"]

[[models]]
id = "vectors"
provider = "deterministic"
remote_name = "vectors"
kind = "embedding"
dimension = 1536
capabilities = ["embedding"]
"""
    for role in ["attention_judge", "memory_retention_judge", "memory_embedder", "language_speaker",
                 "executive_planner", "skill_planner", "introspection_reviewer", "memory_compactor"]:
        model = "offline" if role.endswith("judge") else "vectors" if role == "memory_embedder" else "fixed"
        result += f'\n[routes.{role}]\nmodels = ["{model}"]\nfallback_to_offline = false\n'
        if model == "fixed":
            result += "temperature = 0.0\nmax_output_tokens = 460\n"
    return result


def configure(root, address, server, idle):
    config = root / "config"
    templates = DEV / "config"
    shutil.copytree(templates / "bootstrap" / "personas", config / "personas")
    persona = config / "personas" / "default.toml"
    text = persona.read_text(encoding="utf-8").replace("dmn_idle_threshold_ms = 180000",
                                                        f"dmn_idle_threshold_ms = {idle}")
    text += "\nutc_offset_minutes = 480\n"
    persona.write_text(text, encoding="utf-8")
    runtime = (templates / "runtime.toml").read_text(encoding="utf-8")
    runtime = runtime.replace("127.0.0.1:8787", f"127.0.0.1:{address}")
    (config / "runtime.toml").write_text(runtime, encoding="utf-8")
    (config / "models.toml").write_text(routes(server), encoding="utf-8")
    return config


def history_pages(api, route, key, limit):
    """Read one frozen high-water mark. Never treat the last page as the whole run."""
    first = api(route, {"limit": limit})
    page = first
    records = list(page[key])
    seen = set()
    while cursor := page["next_cursor"]:
        if cursor in seen:
            raise ValueError(f"{route} cursor repeated")
        seen.add(cursor)
        page = api(route, {"limit": limit, "cursor": cursor})
        if page["gaps"] != first["gaps"] or page.get("summary") != first.get("summary"):
            raise ValueError(f"{route} inconsistent snapshot")
        if not page[key]:
            raise ValueError(f"{route} empty continuation")
        records.extend(page[key])
    if len(set(row["event_id"] for row in records)) != len(records):
        raise ValueError(f"{route} page overlap")
    if key == "attempts" and first["summary"]["attempts"] != len(records):
        raise ValueError("missing attempts")
    return dict(first, **{key: records}, next_cursor=None)


def remember_tools(observed, state):
    # recent_turns is a sliding display window. In these isolated fixtures all
    # external tool results are private. Keep multiplicity, never just a set of
    # texts. A missed occurrence fails the independent per-trigger count.
    visible = Counter(json.dumps(turn, ensure_ascii=False, sort_keys=True)
                      for ctx in state["contexts"] if ctx["arena_key"] == "private"
                      for turn in ctx["recent_turns"] if turn["role"] == "Tool"
                      and turn["label"]["integrity"] == "UntrustedExternal")
    for item, count in visible.items():
        observed[item] = max(observed[item], count)


def run(binary, server, path, case, idle, interval, setup=None, messages=None, sample_agency=False, spacing=None):
    path.mkdir()
    token = secrets.token_hex(32)
    address = port()

    def api(route, body=None):
        return request(address, "/api/v1/" + route, body, token)

    transitions = []
    observed = Counter()

    def sample(state):
        remember_tools(observed, state)
        if sample_agency:
            mind = state["mind"]
            entry = dict(goals=mind["temporal_goals"], concerns=mind.get("agency", {}).get("concerns", []))
            # Do not count the continuous decay of a score as a discrete change.
            signature = ([g["progress"] for g in entry["goals"]],
                         [(c["id"], c["revision"], c["reviewed"], c["note"]) for c in entry["concerns"]])
            if not transitions or transitions[-1][0] != signature:
                transitions.append((signature, dict(ms=round((time.monotonic() - start) * 1000), **entry)))

    with tempfile.TemporaryDirectory(dir=path) as tmp:
        config = configure(Path(tmp), address, server[0], idle)
        expected = setup(config) if setup else None
        with child([binary, "--config", config, "--no-persist-control-token"], tmp, path / "pcs.log",
                   PCS_CONTROL_TOKEN=token, PCS_FIXTURE_LOCAL=server[1], RUST_LOG="warn") as app:
            wait(app, lambda: api("state"))
            if expected is not None:
                wait(app, lambda: sum(a["action_id"].startswith("ext.") for a in
                                      api("state")["action_space"].get("private", [])) == expected)
            messages = CASES[case] if messages is None else messages
            inputs = []
            start = time.monotonic()
            for content in messages:
                seq = api("control/percept", {"arena_key": "private", "content": content})["arena_seq"]
                inputs.append({"seq": seq, "ms": round((time.monotonic() - start) * 1000), "content": content})
                # Interruption is a second observation, without a task or reminder.
                if len(inputs) < len(messages):
                    if spacing is not None:
                        until = time.monotonic() + spacing
                        while time.monotonic() < until:
                            sample(api("state"))
                            time.sleep(max(0, min(1, until - time.monotonic())))
                    else:
                        time.sleep(5)
            until = start + interval
            next_sample = start
            while time.monotonic() < until:
                if sample_agency and time.monotonic() >= next_sample:
                    sample(api("state"))
                    next_sample = time.monotonic() + 1
                if app.poll() is not None:
                    raise RuntimeError("host exited")
                time.sleep(min(0.5, max(0, until - time.monotonic())))
            state = api("state")
            sample(state)
            trace = history_pages(api, "telemetry/query", "events", 250)
            history = trace["events"]
            bill = history_pages(api, "billing/query", "attempts", 200)
            db = Path(tmp) / "data" / "pcs_memory.sqlite3"
            with sqlite3.connect(db.as_uri() + "?mode=ro", uri=True) as conn:
                entries = conn.execute("SELECT title, body, due_unix_ms FROM notebook_entries ORDER BY rowid").fetchall()
                reminders = conn.execute("SELECT count(*) FROM notebook_reminders").fetchone()[0]
            conn.close()
            dump(path / "trial.json", dict(inputs=inputs, events=history, state=state, billing=bill, notebook=entries,
                                           tool_observations=[json.loads(x) for x in observed.elements()],
                                           claimed_reminders=reminders,
                                           changes=[row for _, row in transitions],
                                           gaps=trace.get("gaps"), cursor=trace.get("next_cursor")))
            result = {
                "case": case, "duration_s": round(time.monotonic() - start, 3),
                "kinds": dict(Counter(e["kind"] for e in history)),
                "goals": len(state["mind"]["temporal_goals"]),
                "concerns": len(state["mind"].get("agency", {}).get("concerns", [])),
                "attempts": len(bill["attempts"]), "notebook": len(entries),
                "complete": not (bill.get("gaps") or bill.get("next_cursor") or trace.get("gaps")
                                 or trace.get("next_cursor") or state["running_tasks"]),
            }
            print(path.name, result, flush=True)
            return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", required=True, type=Path)
    parser.add_argument("--model", required=True, type=Path)
    parser.add_argument("--device", default="Vulkan1")
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--binary", type=Path, nargs="+", required=True)
    parser.add_argument("--cases", nargs="+", choices=CASES, default=list(CASES))
    parser.add_argument("--idle-ms", type=int, default=14000)
    parser.add_argument("--seconds", type=int, default=42)
    args = parser.parse_args()
    args.server, args.model, args.out = [v.resolve() for v in (args.server, args.model, args.out)]
    args.binary = [v.resolve() for v in args.binary]
    args.out.mkdir(parents=True, exist_ok=False)
    manifest = dict(server=sha(args.server), model=MODEL, device=args.device, interval=args.seconds,
                    idle=args.idle_ms, binaries=[sha(binary) for binary in args.binary], cases=args.cases, results={})
    dump(args.out / "manifest.json", manifest)
    with llama(args) as server:
        for i, case in enumerate(args.cases):
            for j in (range(len(args.binary)) if i % 2 == 0 else reversed(range(len(args.binary)))):
                name = f"{j}-{case}"
                manifest["results"][name] = run(args.binary[j], server, args.out / name, case,
                                                 args.idle_ms, args.seconds, sample_agency=True)
                dump(args.out / "manifest.json", manifest)


if __name__ == "__main__":
    main()

"""Local PCS plugin account and communication controls. Requires Python 3.10+.

Examples:
    python interaction_cli.py --totp chat login
    python interaction_cli.py chat status
    python interaction_cli.py chat access --peer p1 --receive on --dial off
    python interaction_cli.py chat access --voice studio

No arguments carry bearer credentials or login challenges. PCS_CONTROL_TOKEN is
optional. Without it, use the hidden terminal prompt or --totp for a paired host.
"""
import argparse
import base64
import binascii
import contextlib
import getpass
import http.client
import json
import os
import re
import shutil
import struct
import sys
import time
import warnings
import zlib

INSTANCE = re.compile(r"[a-z][a-z0-9_-]{0,23}")
SESSION = re.compile(r"[A-Za-z0-9_-]{1,128}")
RIGHTS = ("receive", "reply", "answer", "dial")
LIMIT = 2 * 1024 * 1024


class ControlError(Exception):
    """Local diagnostics only. Never print untrusted server bodies or URLs."""


def require(condition, message="Invalid PCS response"):
    if not condition:
        raise ControlError(message)


class Control:
    def __init__(self, host, port):
        require(host in ("127.0.0.1", "::1") and 0 < port < 65536, "Expected a loopback address and port")
        self.host, self.port = host, port
        self.token = ""

    def request(self, path, method="GET", body=None):
        # Direct connection. Never consult environment proxies or follow redirects.
        conn = http.client.HTTPConnection(self.host, self.port, timeout=12)
        headers = {"Accept": "application/json", "Cache-Control": "no-store"}
        if self.token:
            require(re.fullmatch(r"[!-~]{1,4096}", self.token), "Invalid control token")
            headers["Authorization"] = "Bearer " + self.token
        payload = None
        if body is not None:
            payload = json.dumps(body, ensure_ascii=False).encode("utf-8")
            headers["Content-Type"] = "application/json"
        try:
            conn.request(method, "/api/v1/" + path, payload, headers)
            response = conn.getresponse()
            if response.status == 409:
                raise ControlError("Instance or permissions changed. Read status before retrying.")
            require(200 <= response.status < 300, f"PCS request failed (HTTP {response.status})")
            if method == "DELETE" or response.status == 204:
                return {}
            data = response.read(LIMIT + 1)
            require(len(data) <= LIMIT, "Oversized PCS response")
            result = json.loads(data)
            require(isinstance(result, dict))
            return result
        finally:
            conn.close()


def prompt(message):
    require(sys.stdin.isatty() and sys.stderr.isatty(), "A terminal is required for secret input")
    with warnings.catch_warnings():
        warnings.simplefilter("error", getpass.GetPassWarning)
        try:
            return getpass.getpass(message)
        except getpass.GetPassWarning:
            raise ControlError("Hidden input is unavailable") from None


def cleanup(control, path, method, *, completed):
    # A failed best-effort cleanup must not replace the original failure or Ctrl+C.
    try:
        control.request(path, method, {})
    except (ControlError, OSError, http.client.HTTPException, ValueError, RecursionError):
        if completed:
            raise


@contextlib.contextmanager
def authorize(control, totp):
    if totp:
        code = prompt("PCS authenticator code: ")
        require(re.fullmatch("[0-9]{6}", code), "Expected six digits")
        token = control.request("auth/login", "POST", {"code": code}).get("token")
        require(isinstance(token, str) and re.fullmatch(r"[A-Za-z0-9_-]{43}", token))
    else:
        token = os.environ.get("PCS_CONTROL_TOKEN") or prompt("PCS control token: ")
        require(token, "Missing control token")
    control.token = token
    completed = False
    try:
        yield
        completed = True
    finally:
        try:
            if totp:
                cleanup(control, "auth/logout", "POST", completed=completed)
        finally:
            control.token = ""


def qr_modules(encoded):
    """Decode bounded, noninterlaced QR PNGs, then sample each module once."""
    require(isinstance(encoded, str) and 0 < len(encoded) <= 1024 * 1024)
    data = base64.b64decode(encoded, validate=True)
    require(data.startswith(b"\x89PNG\r\n\x1a\n"))
    pos, width, palette, transparency = 8, 0, b"", b""
    compressed = bytearray()
    while pos < len(data):
        size, kind = struct.unpack_from(">I4s", data, pos)
        require(size <= len(data) - pos - 12)
        chunk = data[pos + 8:pos + 8 + size]
        checksum, = struct.unpack_from(">I", data, pos + 8 + size)
        require(checksum == zlib.crc32(kind + chunk))
        pos += size + 12
        if not width:
            require(kind == b"IHDR" and size == 13)
            width, height, bits, color, compression, filtering, interlace = struct.unpack(">IIBBBBB", chunk)
            require(21 <= width == height <= 2048 and compression == filtering == interlace == 0)
            require((color in (0, 3) and bits in (1, 2, 4, 8)) or (color in (2, 4, 6) and bits == 8))
        elif kind == b"PLTE":
            require(0 < size <= 768 and size % 3 == 0)
            palette = chunk
        elif kind == b"tRNS":
            transparency = chunk
        elif kind == b"IDAT":
            compressed.extend(chunk)
        elif kind == b"IEND":
            require(size == 0 and pos == len(data))
            break
        else:
            require(kind[0] & 32, "Unsupported PNG chunk")
    else:
        raise ControlError("Incomplete PNG")
    components = {0: 1, 2: 3, 3: 1, 4: 2, 6: 4}[color]
    stride = (width * bits * components + 7) // 8
    n = (stride + 1) * width
    inflater = zlib.decompressobj()
    raw = inflater.decompress(compressed, n + 1)
    require(inflater.eof and not inflater.unused_data and len(raw) == n)
    rows = []
    previous = bytearray(stride)
    for offset in range(0, len(raw), stride + 1):
        mode = raw[offset]
        require(mode <= 4)
        row = bytearray(raw[offset + 1:offset + 1 + stride])
        if mode:
            for x, value in enumerate(row):
                left = row[x - components] if x >= components else 0
                up = previous[x]
                if mode == 4:
                    corner = previous[x - components] if x >= components else 0
                    estimate = left + up - corner
                    prediction = min((left, up, corner), key=lambda sample: abs(estimate - sample))
                else:
                    prediction = (left, up, (left + up) // 2)[mode - 1]
                row[x] = (value + prediction) & 255
        rows.append(row)
        previous = row

    def dark(x, y):
        row = rows[y]
        if color in (0, 3):
            mask = (1 << bits) - 1
            value = (row[x * bits // 8] >> (8 - bits - x * bits % 8)) & mask
            if color == 0:
                return value * 2 < mask and transparency != struct.pack(">H", value)
            require(value * 3 + 3 <= len(palette))
            return ((len(transparency) <= value or transparency[value] >= 128)
                    and sum(palette[value * 3:value * 3 + 3]) < 3 * 128)
        pixel = row[x * components:(x + 1) * components]
        if color in (4, 6) and pixel[-1] < 128:
            return False
        if color == 2 and transparency == struct.pack(">HHH", *pixel):
            return False
        return pixel[0] < 128 if color == 4 else sum(pixel[:3]) < 3 * 128

    # Locator squares are seven modules wide. Both outer borders can differ by a pixel.
    start = next((i for i in range(width) if dark(i, i)), None)
    require(start is not None)
    end = next((x for x in range(start, width) if not dark(x, start)), width)
    scale, remainder = divmod(end - start, 7)
    require(scale and not remainder, "Unsupported QR scaling. Use the WebUI.")
    size = round((width - start * 2) / scale)
    require(21 <= size <= 177 and size % 4 == 1 and start + size * scale <= width)
    points = [start + scale * i + scale // 2 for i in range(size)]
    require(all(dark(x, y) for x, y in ((points[-1], points[0]), (points[0], points[-1]))))
    border = [False] * 4
    blank = [False] * (size + 8)
    return [blank] * 4 + [border + [dark(x, y) for x in points] + border for y in points] + [blank] * 5


def render_qr(encoded):
    require(sys.stdout.isatty(), "Login codes require an interactive terminal")
    rows = qr_modules(encoded)
    cols, lines = shutil.get_terminal_size()
    require(cols > len(rows[0]) and lines >= len(rows) // 2 + 4, "Enlarge this terminal or use the WebUI")
    blocks = " ▀▄█"
    art = "\n".join("".join(blocks[int(a) + 2 * int(b)] for a, b in zip(upper, lower))
                    for upper, lower in zip(rows[::2], rows[1::2]))
    print("\x1b[2J\x1b[H\x1b[30;107m" + art + "\x1b[0m\nScan to sign in. R + Enter refreshes. Ctrl+C cancels.", flush=True)


@contextlib.contextmanager
def temporary_screen():
    require(sys.stdout.isatty() and sys.stdin.isatty(), "Login requires a terminal. Use the WebUI instead.")
    require(os.environ.get("TERM") != "dumb", "A VT terminal is required")
    if os.name == "nt":
        import ctypes
        kernel = ctypes.windll.kernel32
        kernel.GetStdHandle.restype = ctypes.c_void_p
        handle = ctypes.c_void_p(kernel.GetStdHandle(-11))
        mode = ctypes.c_uint32()
        require(kernel.GetConsoleMode(handle, ctypes.byref(mode)) and kernel.SetConsoleMode(handle, mode.value | 4),
                "Enable virtual terminal output or use the WebUI")
    try:
        print("\x1b[?1049h\x1b[2J\x1b[H", end="", flush=True)
        yield
    finally:
        print("\x1b[2J\x1b[H\x1b[?1049l", end="", flush=True)
        if os.name == "nt":
            kernel.SetConsoleMode(handle, mode.value)


def check_session(reply, generation, session=None):
    value = reply.get("session")
    require(isinstance(value, str) and SESSION.fullmatch(value) and (session is None or value == session)
            and reply.get("generation") == generation, "Stale interaction response")
    return value


def wants_refresh(timeout):
    if os.name == "nt":
        import msvcrt
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            if msvcrt.kbhit() and msvcrt.getwch().lower() == "r":
                return True
            time.sleep(0.05)
        return False
    import select
    if select.select([sys.stdin], [], [], timeout)[0]:
        require((line := sys.stdin.readline()), "Terminal closed")
        return line.strip().lower() == "r"
    return False


def interact(control, path, generation, action):
    root = path + "/interactions"
    session = None
    with temporary_screen() if action != "logout" else contextlib.nullcontext():
        if action == "refresh":
            session = prompt("Current login session ID: ")
            require(SESSION.fullmatch(session), "Invalid session")
            reply = control.request(root + "/" + session + "/respond", "POST",
                                    {"generation": generation, "action": "refresh"})
        else:
            reply = control.request(root, "POST", {"generation": generation, "kind": action})
        session = check_session(reply, generation, session)
        endpoint = root + "/" + session
        completed = False
        try:
            displayed = None
            deadline = time.monotonic() + 300
            expires = None
            while True:
                check_session(reply, generation, session)
                state = reply.get("state")
                if state in ("online", "offline"):
                    require(state == ("offline" if action == "logout" else "online"), "Unexpected terminal state")
                    completed = True
                    return
                require(state in ("waiting", "scanned", "expired"), "Account operation did not complete")
                require(time.monotonic() < deadline, "Interaction timed out")
                if reply.get("expires_ms") is not None:
                    expires = reply["expires_ms"]
                    require(type(expires) is int and expires > 0)
                if state == "expired" or (expires is not None and expires <= time.time() * 1000):
                    require(action != "logout", "Logout expired")
                    answer = input("\x1b[2J\x1b[HCode expired. Refresh? [y/N] ")
                    require(answer.lower() == "y", "Login cancelled")
                    reply = control.request(endpoint + "/respond", "POST",
                                            {"generation": generation, "action": "refresh"})
                    displayed = expires = None
                    continue
                if action != "logout":
                    if state == "scanned" and displayed != "scanned":
                        print("\x1b[2J\x1b[HConfirm sign-in on your phone.", flush=True)
                        displayed = "scanned"
                    elif state == "waiting" and reply.get("qr_png") and reply["qr_png"] != displayed:
                        render_qr(reply["qr_png"])
                        displayed = reply["qr_png"]
                if action == "logout":
                    time.sleep(1)
                else:
                    timeout = 1 if expires is None else min(1, max(0, expires / 1000 - time.time()))
                    if wants_refresh(timeout):
                        print("\x1b[2J\x1b[HRefreshing...", flush=True)
                        reply = control.request(endpoint + "/respond", "POST",
                                                {"generation": generation, "action": "refresh"})
                        displayed = expires = None
                        continue
                    if expires is not None and expires <= time.time() * 1000:
                        continue
                reply = control.request(endpoint)
        except KeyboardInterrupt:
            with contextlib.suppress(Exception):
                control.request(endpoint + "/respond", "POST", {"generation": generation, "action": "cancel"})
            raise
        finally:
            cleanup(control, endpoint, "DELETE", completed=completed)


def confirmed_status(control, path, generation, action):
    # A terminal interaction receipt and the published account profile travel separately.
    expected = "offline" if action == "logout" else "online"
    for delay in (0, 0.1, 0.2, 0.4):
        if delay:
            time.sleep(delay)
        status = control.request(path + "/status")
        require(status.get("generation") == generation, "Instance changed. Check status.")
        if status.get("state") == expected:
            return status
    raise ControlError("Account state not confirmed. Check status.")


def show(status):
    # Only project the known contract. Non-TTY output omits account and contact details.
    require(isinstance(status.get("state"), str) and type(status.get("revision")) is int)
    require(all(isinstance(status.get(key), list) and all(isinstance(item, str) for item in status[key])
                for key in ("features", "voices")))
    require(status.get("voice") is None or isinstance(status["voice"], str))
    result = {key: status.get(key) for key in ("state", "features", "revision", "voice", "voices")}
    if sys.stdout.isatty():
        result["account"] = status.get("account")
        result["peers"] = [{key: peer.get(key) for key in ("id", "label", "kind", *RIGHTS)}
                           for peer in status.get("peers", [])]
    # C0 controls are escaped by json.dumps. Escape C1 terminal controls as well.
    text = json.dumps(result, ensure_ascii=False, indent=2)
    print(re.sub(r"[\x7f-\x9f]", lambda m: "\\u%04x" % ord(m.group()), text))


def update(control, path, status, args):
    grants = {key: getattr(args, key) == "on" for key in RIGHTS if getattr(args, key) is not None}
    require(bool(args.peer) == bool(grants) and (grants or args.voice is not None),
            "Specify --voice or --peer ID and one or more permissions")
    voice = status["voice"] if args.voice is None else None if args.voice == "-" else args.voice
    require(voice is None or voice in status["voices"], "Voice instance unavailable")
    rows = []
    seen = set()
    for peer in status["peers"]:
        key = peer["id"]
        require(isinstance(key, str) and key not in seen and all(type(peer[r]) is bool for r in RIGHTS))
        seen.add(key)
        row = {field: peer[field] for field in ("id", *RIGHTS)}
        if key == args.peer:
            require(peer["kind"] == "direct" or not (grants.get("answer") or grants.get("dial")),
                    "Group calls are unavailable")
            row.update(grants)
        rows.append(row)
    require(not grants or args.peer in seen, "Unknown peer")
    body = dict(generation=status["generation"], revision=status["revision"], voice=voice, peers=rows)
    saved = control.request(path + "/access", "PUT", body)
    require(saved["generation"] == status["generation"] and saved["revision"] > status["revision"],
            "Unconfirmed update. Check status.")
    return saved


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--host", choices=["127.0.0.1", "::1"], default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8787)
    parser.add_argument("--totp", action="store_true", help="Use a paired authenticator instead of the control token")
    parser.add_argument("instance")
    commands = parser.add_subparsers(dest="command", required=True)
    for command in ("status", "login", "logout", "refresh"):
        commands.add_parser(command)
    access = commands.add_parser("access")
    access.add_argument("--peer", help="Contact ID from status")
    for key in RIGHTS:
        access.add_argument("--" + key, choices=["on", "off"])
    access.add_argument("--voice", help="Voice instance from status, or - to disconnect")
    return parser.parse_args(argv)


def main(argv=None):
    args = parse_args(argv)
    try:
        require(INSTANCE.fullmatch(args.instance), "Invalid instance")
        control = Control(args.host, args.port)
        path = "plugins/instances/" + args.instance
        with authorize(control, args.totp):
            status = control.request(path + "/status")
            if args.command == "access":
                require(all(getattr(args, r) is None for r in RIGHTS) or "access" in status["features"],
                        "Per-contact permissions unavailable")
                require(args.voice is None or "voice" in status["features"], "Voice selection unavailable")
                status = update(control, path, status, args)
            elif args.command != "status":
                require("login" in status["features"], "Account interactions unavailable")
                interact(control, path, status["generation"], args.command)
                status = confirmed_status(control, path, status["generation"], args.command)
            show(status)
        return 0
    except ControlError as error:
        print(str(error), file=sys.stderr)
    except (KeyboardInterrupt, EOFError):
        print("Cancelled", file=sys.stderr)
    except (OSError, http.client.HTTPException, ValueError, TypeError, AttributeError, KeyError,
            RecursionError, struct.error, zlib.error, binascii.Error):
        print("Unable to process the PCS response or terminal. Check the local service and status.", file=sys.stderr)
    return 1


if __name__ == "__main__":
    sys.exit(main())

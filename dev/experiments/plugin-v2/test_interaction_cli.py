"""Offline control-plane and terminal boundary checks. No real user sessions."""
import base64
import contextlib
import http.server
import io
import json
import os
import struct
import threading
import unittest
import zlib
from unittest.mock import Mock, patch

import interaction_cli as cli


def status():
    return dict(generation="v1", revision=7, state="online", account="example",
                features=["login", "access", "voice"], voice=None, voices=["studio"],
                peers=[dict(id=key, label=key, kind=kind, receive=True, reply=False, answer=False, dial=False)
                       for key, kind in (("one", "direct"), ("two", "group"))])


def png(width=21, mode=0, bit_depth=8, excess=b""):
    def chunk(kind, raw):
        return struct.pack(">I", len(raw)) + kind + raw + struct.pack(">I", zlib.crc32(kind + raw))
    image = b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", struct.pack(">IIBBBBB", width, width, bit_depth, mode, 0, 0, 0))
    if mode == 3:
        image += chunk(b"PLTE", b"\0\0\0\xff\xff\xff")
    raw = bytearray()
    for y in range(21):
        raw.append(0)
        values = [0 if y == 0 and (x < 7 or x >= 14) or y == 20 and x < 7 else 255 for x in range(21)]
        if bit_depth == 1:
            raw.extend(int("".join(str(int(bool(value))) for value in values) + "000", 2).to_bytes(3, "big"))
        else:
            for value in values:
                raw.extend([value] * (3 if mode in (2, 6) else 1))
                if mode in (4, 6):
                    raw.append(255)
    image += chunk(b"IDAT", zlib.compress(bytes(raw) + excess)) + chunk(b"IEND", b"")
    return base64.b64encode(image).decode("ascii")


class CliTests(unittest.TestCase):
    def test_qr_modes_quiet_zone_and_bounded_inflation(self):
        for mode, bits in ((0, 1), (0, 8), (2, 8), (3, 1), (4, 8), (6, 8)):
            rows = cli.qr_modules(png(mode=mode, bit_depth=bits))
            self.assertEqual([False] * 4 + [True] * 7 + [False], rows[4][:12])
            self.assertEqual((30, 29), (len(rows), len(rows[0])))
        for image in (png(3000), png(excess=b"\0" * 100000), png() + "junk"):
            with self.assertRaises((cli.ControlError, ValueError)):
                cli.qr_modules(image)

    def test_invalid_hosts_and_redirects_cannot_move_tokens(self):
        for host in ("localhost", "127.0.0.1@other", "0.0.0.0", "169.254.169.254", "127.0.0.1/"):
            with self.assertRaises(cli.ControlError):
                cli.Control(host, 8787)
        seen = []

        class Handler(http.server.BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_GET(self):
                seen.append(self.path)
                self.send_response(302)
                self.send_header("Location", "/untrusted")
                self.end_headers()
                self.wfile.write(b"private-response")

        with http.server.HTTPServer(("127.0.0.1", 0), Handler) as server:
            worker = threading.Thread(target=server.serve_forever, daemon=True)
            worker.start()
            try:
                with patch.dict(os.environ, PCS_CONTROL_TOKEN="temporary-only"), \
                     contextlib.redirect_stderr(io.StringIO()) as errors:
                    self.assertEqual(1, cli.main(["--port", str(server.server_port), "chat", "status"]))
                self.assertEqual(seen, ["/api/v1/plugins/instances/chat/status"])
                self.assertIn("302", errors.getvalue())
                self.assertNotIn("temporary-only", errors.getvalue())
                self.assertNotIn("private-response", errors.getvalue())
            finally:
                server.shutdown()
                worker.join()

    def test_non_tty_and_status_do_not_leak_challenges_or_contacts(self):
        fake = Mock()
        with contextlib.redirect_stdout(io.StringIO()) as output:
            with self.assertRaises(cli.ControlError):
                cli.interact(fake, "plugins/instances/chat", "v1", "login")
            with self.assertRaises(cli.ControlError):
                cli.render_qr(png())
            cli.show(dict(status(), qr_png="hidden", token="hidden"))
        fake.request.assert_not_called()
        result = json.loads(output.getvalue())
        self.assertFalse({"account", "peers", "token", "qr_png"} & result.keys())

    def test_totp_is_revoked_on_exception(self):
        actual = cli.Control("127.0.0.1", 8787)
        actual.request = Mock(side_effect=[{"token": "t" * 43}, {}])
        with patch.object(cli, "prompt", return_value="123456"), self.assertRaises(cli.ControlError):
            with cli.authorize(actual, True):
                self.assertEqual("t" * 43, actual.token)
                raise cli.ControlError("offline")
        self.assertEqual("", actual.token)
        actual.request.assert_called_with("auth/logout", "POST", {})

    def test_cleanup_preserves_cancellation_and_reports_failure_after_success(self):
        control = Mock()
        session = dict(session="s1", generation="v1", state="waiting")
        control.request.side_effect = [{"token": "t" * 43}, session, {},
                                       cli.ControlError("already closed"), OSError("unavailable")]
        with patch.object(cli, "temporary_screen", contextlib.nullcontext), \
             patch.object(cli, "prompt", return_value="123456"), \
             patch.object(cli, "wants_refresh", side_effect=KeyboardInterrupt), self.assertRaises(KeyboardInterrupt):
            with cli.authorize(control, True):
                cli.interact(control, "p", "v1", "login")
        self.assertEqual(control.request.call_args_list[-2].args, ("p/interactions/s1", "DELETE", {}))
        control.request.assert_called_with("auth/logout", "POST", {})
        self.assertEqual(control.token, "")
        control.request.side_effect = [dict(session, state="offline"), cli.ControlError("failed cleanup")]
        with self.assertRaisesRegex(cli.ControlError, "failed cleanup"):
            cli.interact(control, "p", "v1", "logout")

    def test_terminal_receipt_requires_matching_published_account_state(self):
        online = status()
        offline = dict(online, state="offline", account=None, peers=[])
        for command, before, after, expected in (
            ("login", offline, [dict(online, generation="v2")], 1),
            ("login", offline, [offline] * 4, 1),
            ("login", offline, [offline, online], 0),
            ("logout", online, [online] * 4, 1),
            ("logout", online, [offline], 0),
        ):
            terminal = "offline" if command == "logout" else "online"
            control = Mock()
            control.request.side_effect = [before, dict(session="s1", generation="v1", state=terminal), {}, *after]
            with self.subTest(command=command, expected=expected, profile=after[-1]["state"]), \
                 patch.object(cli, "Control", return_value=control), patch.object(cli.time, "sleep"), \
                 patch.dict(os.environ, PCS_CONTROL_TOKEN="temporary-only"), \
                 patch.object(cli, "temporary_screen", contextlib.nullcontext), \
                 contextlib.redirect_stdout(io.StringIO()) as output, contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(cli.main(["chat", command]), expected)
                self.assertEqual(control.request.call_count, 3 + len(after))
                self.assertEqual(bool(output.getvalue()), expected == 0)
                self.assertEqual(control.request.call_args_list[2].args,
                                 ("plugins/instances/chat/interactions/s1", "DELETE", {}))

    def test_login_expiry_refresh_and_session_reclamation(self):
        control = Mock()
        root = "plugins/instances/chat"
        session = dict(session="s1", generation="v1")
        control.request.side_effect = [dict(session, state="expired"), dict(session, state="waiting", qr_png=png()),
                                       dict(session, state="online"), {}]
        with patch.object(cli, "temporary_screen", contextlib.nullcontext), patch("builtins.input", return_value="y"), \
             patch.object(cli, "wants_refresh", return_value=False), patch.object(cli, "render_qr") as draw:
            cli.interact(control, root, "v1", "login")
        draw.assert_called_once()
        self.assertEqual(control.request.call_args_list[1].args,
                         (root + "/interactions/s1/respond", "POST", {"generation": "v1", "action": "refresh"}))
        control.request.assert_called_with(root + "/interactions/s1", "DELETE", {})

    def test_cancel_reclaims_only_owned_session_and_rejects_path_injection(self):
        control = Mock()
        control.request.side_effect = [dict(session="s1", generation="v1", state="waiting"), {}, {}]
        with patch.object(cli, "temporary_screen", contextlib.nullcontext), \
             patch.object(cli, "wants_refresh", side_effect=KeyboardInterrupt), self.assertRaises(KeyboardInterrupt):
            cli.interact(control, "p", "v1", "login")
        self.assertEqual(control.request.call_args_list[1].args[2]["action"], "cancel")
        control.request.assert_called_with("p/interactions/s1", "DELETE", {})
        for invalid in ("../../secrets", "test?leak", "folder/session", "a\ninjected"):
            with self.assertRaises(cli.ControlError):
                cli.check_session({"generation": "v1", "session": invalid}, "v1")
        with self.assertRaises(cli.ControlError):
            cli.check_session({"generation": "v2", "session": "s1"}, "v1")

    def test_access_is_full_versioned_and_does_not_retry_conflicts(self):
        control = Mock()
        control.request.side_effect = cli.ControlError("conflict")
        opts = cli.parse_args(["chat", "access", "--peer", "one", "--dial", "on", "--voice", "studio"])
        with self.assertRaisesRegex(cli.ControlError, "conflict"):
            cli.update(control, "p", status(), opts)
        control.request.assert_called_once()
        path, method, body = control.request.call_args.args
        self.assertEqual((path, method, body["voice"], body["revision"]), ("p/access", "PUT", "studio", 7))
        self.assertEqual([row["dial"] for row in body["peers"]], [True, False])
        self.assertTrue(all(set(row) == {"id", *cli.RIGHTS} and row["receive"] for row in body["peers"]))
        for extra in (["--peer", "two", "--dial", "on"], ["--peer", "absent", "--receive", "on"],
                      ["--voice", "unavailable"], ["--answer", "off"]):
            with self.assertRaises(cli.ControlError):
                cli.update(control, "p", status(), cli.parse_args(["chat", "access", *extra]))
        control.request.assert_called_once()


if __name__ == "__main__":
    unittest.main()

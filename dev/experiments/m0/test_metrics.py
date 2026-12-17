"""Offline regression cases for evidence, coverage and M0 reference integrity."""
from copy import deepcopy
import gzip
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import run
from measure import analyze


def attempt(**fields):
    return {"kind": "attempt", "role": "executive_planner", "protocol": "mock",
            "arena": "group", "seq": 1, "wave": "reserved", "ok": True, "tokens": None, **fields}


class Metrics(unittest.TestCase):
    def setUp(self):
        self.scene = {"inputs": [{"type": "message", "arena": "group", "at_s": 1,
                                  "integrity": "TrustedPeer", "text": "消息"}], "duration_s": 5}
        self.events = [
            {"kind": "stimulus", "arena": "group", "seq": 1, "origin": "External", "content": "消息",
             "stimulus_ms": 1000, "integrity": "TrustedPeer", "scope": {"ArenaScoped": "group"}},
            {"kind": "attention", "arena": "group", "seq": 1, "gear": "Gear2", "passed": True},
        ]
        self.trace = {"events": self.events, "physical_segments": 0, "stalled_observer_lagged": False}

    def response(self):
        return analyze(self.scene, self.trace)["responses"]["external/1000/group"]

    def test_no_response_is_not_a_single_state(self):
        self.assertEqual(self.response()["state"], "passed_without_observed_plan_or_start")
        self.assertIsNone(analyze(self.scene, self.trace)["requests"])
        self.events.append(attempt())
        self.assertEqual(self.response()["state"], "planned_without_start")
        self.events[-1]["ok"] = False
        self.assertEqual(self.response()["state"], "planner_failed")
        self.events.pop()
        self.events[-1]["passed"] = False
        self.assertEqual(self.response()["state"], "gate_silent")
        self.events.pop()
        self.assertEqual(self.response()["state"], "assessment_missing")
        self.events.append(attempt(role="attention_judge", ok=False))
        self.assertEqual(self.response()["state"], "attention_failed")

    def test_technical_delivery_survives_interruption(self):
        self.events.extend([
            {"kind": "wave", "wave": "w", "arena": "group", "seq": 1, "actions": ["speak"]},
            {"kind": "task", "task": "t", "arena": "group", "wave": "w", "phase": "started", "action": "speak"},
            {"kind": "delivery", "task": "t", "arena": "group", "segment": 0, "text": "好"},
            {"kind": "outcome", "task": "t", "arena": "group", "wave": "w", "interrupted": True,
             "succeeded": False, "chars": 1},
        ])
        self.trace["physical_segments"] = 1
        self.assertEqual(self.response()["interrupted"], 1)
        self.assertEqual(self.response()["delivered_chars"], 1)
        self.events.append(attempt(wave="w", seq=1, arena="private"))
        with self.assertRaisesRegex(ValueError, "conflicting"):
            self.response()
        self.events.pop()
        self.events[-1]["chars"] = 2
        with self.assertRaisesRegex(ValueError, "length"):
            self.response()
        self.events.pop()
        with self.assertRaisesRegex(ValueError, "outcome"):
            self.response()

    def test_model_category_and_missing_receipts(self):
        self.events.extend([
            attempt(role="attention_judge", protocol="open_ai_compat", model_kind="chat",
                    tokens=12, logical_id="retry", ok=False),
            attempt(role="attention_judge", protocol="typesafe_jev", logical_id="retry", tokens=0),
            attempt(role="memory_embedder", protocol="gemini", model_kind="embedding"),
            attempt(model_kind="chat", arena=None, seq=None),
            attempt(protocol="open_ai_compat", arena=None, seq=None),
        ])
        stats = analyze(self.scene, self.trace)["requests"]
        self.assertEqual(stats["unlinked"], 2)
        self.assertEqual(stats["additional_attempts_with_same_id"], 1)
        self.assertEqual(stats["by_kind"]["llm"]["failed"], 1)
        self.assertEqual(stats["by_kind"]["jev"]["total_tokens"], 0)
        for kind in ("mock", "embedding", "unknown"):
            self.assertIsNone(stats["by_kind"][kind]["reported_tokens"])
        self.assertEqual(stats["reported_tokens"], 12)
        self.assertIsNone(stats["total_tokens"])
        self.assertEqual(self.response()["state"], "passed_without_observed_plan_or_start")

    def test_synthetic_load_is_separate_and_checked(self):
        self.scene["inputs"].append({"type": "usage", "at_s": 1, "trusted_tokens": 20000})
        self.trace["attempt_observer"] = True
        with self.assertRaisesRegex(ValueError, "synthetic load"):
            self.response()
        self.events.append({"kind": "synthetic_load", "observed_ms": 1000, "trusted_tokens": 20000})
        self.assertEqual(analyze(self.scene, self.trace)["requests"]["attempts"], 0)

    def test_reference_integrity_and_repeat_gate(self):
        self.scene.update(id="due_reminder", inputs=[dict(
            type="note", title="test", due_s=1, arena="group", integrity="TrustedPeer")])
        self.events[0].update(origin="InternalDmn", content="[待办到期提醒] test: sample")
        self.trace.update(id=self.scene["id"])
        spec = {"scenarios": [self.scene]}
        fingerprint = run.digest(json.dumps(spec).encode())
        names = ("baseline", "repeat")
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "results.json"
            conditions = {}
            for index, name in enumerate(names):
                # Independent runs differ in reminder time, not in decision or scope.
                self.events[0]["stimulus_ms"] = 1000 + index * 50
                raw = json.dumps([self.trace]).encode()
                (path.parent / f"{name}.json.gz").write_bytes(gzip.compress(raw))
                conditions[name] = {"trace_sha256": run.digest(raw),
                                    "scenarios": {"due_reminder": analyze(self.scene, self.trace)}}
            run.write_json(path, dict(scenarios_sha256=fingerprint, conditions=conditions))
            ref = run.remeasure(path, spec, fingerprint, names)
            with self.assertRaisesRegex(ValueError, "scenarios differ"):
                run.remeasure(path, spec, "other", names)
            (path.parent / "baseline.json.gz").write_bytes(gzip.compress(raw))
            with self.assertRaisesRegex(ValueError, "invalid reference trace checksum"):
                run.remeasure(path, spec, fingerprint, names)
        self.assertNotEqual(ref["baseline"]["due_reminder"]["due_lateness_ms"],
                            ref["repeat"]["due_reminder"]["due_lateness_ms"])
        before = run.stable_measurements(ref["baseline"])
        self.assertEqual(before, run.stable_measurements(ref["repeat"]))
        changed = deepcopy(ref["baseline"])
        reminder = next(iter(changed["due_reminder"]["responses"].values()))
        self.assertEqual(reminder["fulfillment"], "unverified")
        reminder["started"] += 1
        self.assertNotEqual(before, run.stable_measurements(changed))


if __name__ == "__main__":
    unittest.main()

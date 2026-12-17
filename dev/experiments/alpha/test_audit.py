"""Mutation checks for the autonomous review predicates. No runtime evidence is generated."""
import unittest
from copy import deepcopy

from audit import after_encounters, compilation_links, renewed_aim, restored_state


def fixture(exposures):
    # A synthetic account with known order, one candidate and no task effects.
    label = dict(integrity="TrustedPeer", confidentiality="PrincipalPrivate")
    source = dict(id="c", topic="t", label=label, need="certainty", arena="private",
                  samples=1, updated=1210, reviewed=0, revision=1, wish="check right")
    purpose = dict(concern="c", topic="t", adopted_wave=str(exposures+1), until=source["wish"])
    progress = dict(id="p", arena="private", revision=1, status="active", considered=0,
                    created=(exposures+1)*1000+205, purpose=purpose)
    goal = dict(origin_label=label, progress=progress, description=source["wish"])
    trace = dict(events=[], changes=[dict(ms=0, goals=[], concerns=[])], inputs=[],
                 billing=dict(attempts=[]), notebook=[], claimed_reminders=0)
    for seq in range(1, exposures+3):
        now = 1000*seq
        if seq <= exposures:
            trace["inputs"].append(dict(seq=seq, ms=now))
        key = dict(run_id="r", arena_key="private", trigger_seq=seq, wave_id=str(seq))
        trace["events"].extend([
            dict(**key, kind="PerceptStamped", at_ms=now,
                 details=dict(**label, origin_class="External" if seq <= exposures else "InternalDmn")),
            dict(**key, kind="PlanningMemory", at_ms=now+100, logical_id=str(seq), details=dict(logical_id=str(seq))),
            dict(**key, kind="ConsciousWaveBroadcast", at_ms=now+200, details=dict(**label, action_ids=[]))
        ])
        trace["billing"]["attempts"].append(dict(**key, ok=True, task_id=None, usage_tokens=101,
                                                 logical_id=str(seq), task_role="executive_planner"))
        c = deepcopy(source)
        if seq > exposures:
            c["reviewed"] = 1
        if exposures > 1 and seq >= 2:
            c["samples"], c["revision"], c["updated"] = 2, 2, 2210
            if seq > exposures:
                c["reviewed"] = 2
        if seq == exposures+2:
            progress["considered"] = 1
        goals = [deepcopy(goal)] if seq > exposures else []
        trace["changes"].append(dict(ms=now+310, goals=goals, concerns=[c]))
    trace["events"].reverse()
    return trace


class TraceChecks(unittest.TestCase):
    def test_ids_are_measured_without_repairing_legacy_history(self):
        t = fixture(2)
        self.assertEqual(compilation_links(t), {"linked_plans": 4, "unlinked_plans": 0})
        t["billing"]["attempts"][-1]["logical_id"] = "different"
        self.assertEqual(compilation_links(t), {"linked_plans": 3, "unlinked_plans": 1})

    def test_each_required_link_matters(self):
        for n in (1, 2):
            def verify(t):
                return (renewed_aim(t, [])["renewed_aim"] if n == 1
                        else after_encounters(t)["internal_followthrough"])
            t = fixture(n)
            self.assertTrue(verify(t))
            # Each tuple mutates a single part of the recorded chain.
            m = deepcopy(t)
            calls = m["billing"]["attempts"]
            events = m["events"]
            p = m["changes"][-1]["goals"][0]["progress"]
            before = m["changes"][-3]["concerns"][0]
            changes = {
                "reminder": (m, "claimed_reminders", 1),
                "inventory": (m, "notebook", None),
                "deadline": (m, "notebook", [["test", "test", 1]]),
                "foreign": (calls[-1], "arena_key", "another"),
                "role": (calls[-1], "task_role", "skill_planner"),
                "absent": (m, "events", events[:1] + events[2:]),
                "retry": (m["billing"], "attempts", calls + [calls[-1]]),
                "clock": (events[1], "at_ms", 0),
                "order": (m, "events", [events[1], events[0], *events[2:]]),
                "timing": (m["changes"][-2], "ms", m["changes"][-1]["ms"]),
                "revision": (p, "considered", 0),
                "wish": (before, "wish", "left"),
                "stale": (before, "reviewed", n),
                "trigger": (events[0], "trigger_seq", 9),
                "new": (events[2]["details"], "origin_class", "External"),
                "effect": (events[3]["details"], "action_ids", ["speak"]),
                "status": (p, "status", "waiting"),
                "replaced": (p, "id", "another"),
                "run": (events[1], "run_id", "elsewhere"),
                "topic": (p["purpose"], "topic", "different"),
                "privilege": (events[0]["details"], "integrity", "PrincipalVerified"),
            }
            for issue, (dest, field, value) in changes.items():
                with self.subTest(exposures=n, change=issue):
                    old = dest[field]
                    dest[field] = value
                    self.assertFalse(verify(m))
                    dest[field] = old


class RecoveryTests(unittest.TestCase):
    def test_surviving_ids_are_not_sufficient(self):
        c = dict(id="c", topic="pitch", note="a thought", arena="a", label="x", need="certainty",
                 revision=3, reviewed=2, samples=2, outcomes=1, updated=123, preference=.3, prospects=.5)
        trial = dict(task_id="t", returned=False)
        before = dict(agency=dict(concerns=[c], practice=dict(retained=1, recent=[trial])),
                      temporal_goals=[dict(id="g", purpose="condition")], interactions=[dict(id="i", revision=1)])
        recovered = deepcopy(before)
        recovered["agency"]["concerns"][0].update(preference=.29, prospects=.51)
        restored_state(before, recovered)
        for record, field, value in ((recovered["agency"]["concerns"][0], "note", "lost"),
                                     (recovered["agency"]["concerns"][0], "reviewed", 3),
                                     (recovered["agency"]["practice"]["recent"][0], "returned", True),
                                     (recovered["temporal_goals"][0], "purpose", "another"),
                                     (recovered["interactions"][0], "revision", 0)):
            with self.subTest(field=field):
                saved, record[field] = record[field], value
                with self.assertRaises(ValueError):
                    restored_state(before, recovered)
                record[field] = saved


if __name__ == "__main__":
    unittest.main()

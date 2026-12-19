"""Offline identity experiments. No external accounts, plugins or model requests."""

from dataclasses import replace
from pathlib import Path
import tomllib
import unittest

from identity_contract import Judgment, Speaker, Trial, anchor, arena, hard_index


class IdentityTests(unittest.TestCase):
    def setUp(self):
        self.t = Trial()
        self.conn, routes = self.t.attach("east", "one", "login", {"42": "direct", "club": "group"})
        self.dm, self.club = routes["42"], routes["club"]
        self.west = self.t.attach("west", "two", "login", {"42": "direct"})[1]["42"]
        self.all = {self.dm.scope, self.club.scope, self.west.scope}

    def test_existing_principal_seeds_are_multi_source(self):
        for path in ("bootstrap/personas", "personas"):
            config = Path(__file__).resolve().parents[2] / "config" / path / "default_seeds.toml"
            entities = tomllib.loads(config.read_text(encoding="utf-8"))["seed_entities"]
            index = hard_index(entities)
            self.assertEqual(index["cli:principal"], index["control:principal"])
            self.assertTrue(index["cli:principal"])
            self.assertNotIn(anchor(self.dm.scope, "cli:principal"), index)

    def test_seed_lookup_fails_closed_on_colliding_spellings(self):
        seeds = [{"seed_id": "one", "hard_anchors": {"east": "same"}},
                 {"seed_id": "two", "hard_anchors": {"west": "east:same"}},
                 {"seed_id": "obs:old", "hard_anchors": {"observed": "ignored"}}]
        index = hard_index(seeds)
        self.assertIsNone(index["east:same"])
        self.assertNotIn("ignored", index)
        a, b = Speaker(self.dm.scope, "east:same"), Speaker(self.west.scope, "same")
        self.assertEqual(Trial(seeds).judge(a, b, self.all), Judgment("ambiguous"))
        with self.assertRaises(ValueError):
            Trial(seeds).edit(a, b, "confirmed")

    def test_multiple_origins_can_be_one_registered_entity_without_leaking(self):
        seeds = [{"seed_id": "known", "hard_anchors": {
            "east": anchor(self.dm.scope, "42"), "west": anchor(self.west.scope, "42")}}]
        t = Trial(seeds)
        a, b = [t.receive(t.attach(p, i, "login", {"42": "direct"})[1]["42"], "evt", p)
                for p, i in [("east", "one"), ("west", "two")]]
        self.assertEqual(t.judge(a.speaker, b.speaker, self.all), Judgment("registered"))
        self.assertEqual(t.recall(a.speaker, self.all), [a, b])
        self.assertEqual(t.recall(a.speaker, {a.speaker.scope}), [a])

    def test_same_string_is_not_an_identity_across_platform_account_room_or_instance(self):
        keys = [arena("east", "one", "login", "direct", "42"),
                arena("east", "another", "login", "direct", "42"),
                arena("east", "one", "login", "group", "42"),
                arena("east", "one", "other", "direct", "42"),
                arena("west", "one", "login", "direct", "42")]
        self.assertEqual(len({anchor(key, "42") for key in keys}), 5)
        self.assertNotEqual(arena("a", "bc", "x", "direct", "42"),
                            arena("ab", "c", "x", "direct", "42"))
        a = self.t.receive(self.dm, "1", "Same name and text")
        b = self.t.receive(self.west, "1", a.text)
        self.assertEqual(self.t.judge(a.speaker, b.speaker, self.all), Judgment("unknown"))

    def test_group_quote_does_not_transfer_authorship(self):
        with self.assertRaises(ValueError):
            self.t.receive(self.club, "missing", "missing sender")
        with self.assertRaises(ValueError):
            self.t.receive(self.dm, "forged", "caller", sender="control:principal")
        first = self.t.receive(self.club, "1", "I will bring the key", sender="a")
        quoted = self.t.receive(self.club, "2", "Alex said that", sender="b", quote=first)
        self.assertNotEqual(first.speaker, quoted.speaker)
        self.assertEqual(self.t.recall(first.speaker, self.all), [first])
        with self.assertRaises(ValueError):
            self.t.hypothesize(quoted, first, supports=True, visible=self.all)
        with self.assertRaises(ValueError):
            self.t.receive(self.club, "2", "I said that", sender="b", revision=2)
        with self.assertRaises(ValueError):
            self.t.receive(self.dm, "3", "another account", quote=first)

    def test_text_and_call_share_a_speaker_but_not_an_event(self):
        text = self.t.receive(self.dm, "t", "I made it")
        call = self.t.connected(self.conn, "42", "voice", "s1")
        interim = self.t.receive(call, "t", "Not", state="partial")
        self.assertEqual(self.t.recall(text.speaker, self.all), [text])
        final = self.t.receive(call, "t", "Not yet", revision=2)
        self.assertNotEqual(text.root, final.root)
        self.assertEqual(interim.root, final.root)
        self.assertEqual(text.speaker, final.speaker)
        self.assertEqual(self.t.recall(text.speaker, self.all), [text, final])
        self.t.hangup(call)
        with self.assertRaises(PermissionError):
            self.t.receive(call, "t", "late", revision=3)
        with self.assertRaises(PermissionError):
            self.t.connected(self.conn, "42", "voice", "s1")

    def test_call_grant_is_independent_and_old_generations_are_rejected(self):
        old = self.t.receive(self.dm, "1", "old")
        other, empty = self.t.attach("east", "one", "second", {})
        self.assertFalse(empty)
        with self.assertRaises(PermissionError):
            self.t.receive(self.dm, "2", "late")
        with self.assertRaises(PermissionError):
            self.t.connected(self.conn, "42", "voice", "stale")
        call = self.t.connected(other, "42", "voice", "s2")
        current = self.t.receive(call, "1", "different")
        self.assertNotEqual(old.speaker, current.speaker)
        with self.assertRaises(PermissionError):
            self.t.receive(replace(call), "3", "copied reference")

    def test_redelivery_and_stale_revisions_cannot_change_the_author_or_reopen(self):
        first = self.t.receive(self.club, "e", "one", sender="42", source_ms=33)
        self.assertIs(first, self.t.receive(self.club, "e", "one", sender="42", source_ms=33))
        for revision, sender in [(1, "42"), (2, "43")]:
            with self.assertRaises(ValueError):
                self.t.receive(self.club, "e", "two", sender=sender, revision=revision)
        self.t.receive(self.club, "e", "", sender="42", revision=3, state="withdrawn")
        for revision in [2, 4]:
            with self.assertRaises(ValueError):
                self.t.receive(self.club, "e", "back", sender="42", revision=revision)
        self.assertFalse(self.t.recall(first.speaker, self.all))

    def test_journal_restores_roots_and_tombstones_without_restoring_a_grant(self):
        first = self.t.receive(self.dm, "1", "same text")
        self.t.receive(self.dm, "2", "I agree", quote=first)
        self.t.receive(self.dm, "2", "", revision=2, state="withdrawn")
        restored = Trial(replay=self.t.journal())
        with self.assertRaises(PermissionError):
            restored.receive(self.dm, "1", "same text")
        _, routes = restored.attach("east", "one", "login", {"42": "direct"})
        dm = routes["42"]
        self.assertEqual(first, restored.receive(dm, "1", "same text"))
        with self.assertRaises(ValueError):
            restored.receive(dm, "2", "back", revision=3)
        fresh = restored.receive(dm, "3", "same text")
        self.assertEqual(restored.recall(first.speaker, self.all), [first, fresh])

    def test_negative_operator_decision_can_be_reopened_without_erasing_evidence(self):
        a = self.t.receive(self.dm, "1", "see you")
        b = self.t.receive(self.west, "1", "the meeting is on")
        self.t.hypothesize(a, b, supports=True, visible=self.all)
        self.t.edit(a.speaker, b.speaker, "distinct")
        self.assertEqual(self.t.judge(a.speaker, b.speaker, self.all), Judgment("distinct"))
        self.t.edit(a.speaker, b.speaker, "revoke")
        self.assertEqual(self.t.judge(a.speaker, b.speaker, self.all), Judgment("possible", 1))

    def test_a_hundred_replays_and_a_shared_witness_do_not_confirm(self):
        a = self.t.receive(self.dm, "a", "Got the ticket")
        b = self.t.receive(self.west, "b", "That ticket was mine")
        for _ in range(100):
            self.t.hypothesize(b, a, supports=True, visible=self.all)
        for i in range(10):
            copy = self.t.receive(self.dm, str(i), "Another reference to that ticket")
            self.t.hypothesize(copy, b, supports=True, visible=self.all)
        self.assertEqual(self.t.judge(a.speaker, b.speaker, self.all), Judgment("possible", 1))
        self.assertEqual(self.t.recall(b.speaker, self.all), [b])

    def test_many_separate_reports_never_create_a_binding(self):
        a = b = None
        for i in range(100):
            a = self.t.receive(self.dm, str(i), f"Meet at gate {i}")
            b = self.t.receive(self.west, str(i), f"I am at gate {i}")
            self.t.hypothesize(a, b, supports=True, visible=self.all)
        self.assertEqual(self.t.judge(a.speaker, b.speaker, self.all), Judgment("possible", 100))
        self.assertEqual({x.speaker for x in self.t.recall(a.speaker, self.all)}, {a.speaker})

    def test_correction_and_retraction_remove_only_their_own_support(self):
        a = self.t.receive(self.dm, "a", "I am also on the other service")
        b = self.t.receive(self.west, "b", "I am the same person")
        c = self.t.receive(self.dm, "c", "Only I used this account")
        d = self.t.receive(self.west, "d", "This one is shared")
        self.t.hypothesize(a, b, supports=True, visible=self.all)
        self.t.hypothesize(c, d, supports=False, visible=self.all)
        judge = lambda: self.t.judge(a.speaker, b.speaker, self.all)
        self.assertEqual(judge(), Judgment("disputed", 1, 1))
        self.t.receive(self.west, "b", "I meant my friend", revision=2)
        self.assertEqual(judge(), Judgment("counterevidence", 0, 1))
        with self.assertRaises(ValueError):
            self.t.hypothesize(a, b, supports=True, visible=self.all)
        self.t.receive(self.dm, "c", "", revision=2, state="withdrawn")
        self.assertEqual(judge(), Judgment("unknown"))

    def test_direct_revocable_bindings_preserve_episode_ownership(self):
        a = self.t.receive(self.dm, "a", "first")
        b = self.t.receive(self.west, "b", "second")
        c = self.t.receive(self.club, "c", "third", sender="b")
        self.t.edit(a.speaker, b.speaker, "confirmed")
        self.t.edit(b.speaker, c.speaker, "confirmed")
        self.assertEqual(self.t.recall(a.speaker, self.all), [a, b])
        self.assertEqual(self.t.judge(a.speaker, c.speaker, self.all), Judgment("unknown"))
        self.t.edit(a.speaker, b.speaker, "revoke")
        self.assertEqual(self.t.recall(a.speaker, self.all), [a])
        self.assertEqual(self.t.recall(b.speaker, self.all), [b, c])

    def test_hidden_evidence_cannot_change_group_results_even_after_confirmation(self):
        group = self.t.receive(self.club, "g", "group news", sender="42")
        public = {self.club.scope}
        before = self.t.recall(group.speaker, public)
        private = self.t.receive(self.dm, "d", "private news")
        with self.assertRaises(ValueError):
            self.t.hypothesize(group, private, supports=True, visible=public)
        self.t.hypothesize(group, private, supports=True, visible=self.all)
        self.t.edit(group.speaker, private.speaker, "confirmed")
        self.assertEqual(self.t.recall(group.speaker, self.all), [group, private])
        self.assertEqual(self.t.recall(group.speaker, public), before)
        self.assertEqual(self.t.judge(group.speaker, private.speaker, public), Judgment("unknown"))


if __name__ == "__main__":
    unittest.main(verbosity=2)

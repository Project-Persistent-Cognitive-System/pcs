"""Exercise cross-repository release boundaries without changing the developer checkout."""
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from contract import check_ref, check_versions, git, pin, versions


class Compatibility(unittest.TestCase):
    def test_current_components(self):
        v = versions()
        self.assertEqual(v["pcs"], v["pcs-webui"])

    def test_mismatches_fail_closed(self):
        voice = {"id": "live-voice", "version": "0.5.1", "api": 2}
        web = {"version": "1.3.0"}
        defaults = dict(version="1.3.0", web=web, lock={**web, "packages": {"": web}},
                        sdk=["0.8.3"] * 3, voice="0.5.1", manifest=voice, fixture=voice)
        check_versions(**defaults)
        for delta in (dict(web={"version": "1.2.9"}), dict(sdk=["1.0.0"] * 2 + ["2.0.0"]),
                      dict(fixture={**voice, "id": "wrong"}), dict(voice="0.5.2"),
                      dict(manifest={**voice, "api": 3}, fixture={**voice, "api": 3}),
                      dict(lock={**web, "packages": {"": {"version": "1.2.9"}}})):
            with self.subTest(delta=delta), self.assertRaises(ValueError):
                check_versions(**{**defaults, **delta})

    def test_branch_names(self):
        check_ref(None, "refs/heads/main", "0.2.0")
        check_ref(None, "refs/heads/release/0.2", "0.2.1")
        check_ref(None, "refs/pull/12/merge", "0.2.0", "feat/qq-audio")
        for name in ("codex/pcs", "release/1.3.2", "main", "feat/../escape", "feat/"):
            with self.subTest(name=name), self.assertRaises(ValueError):
                check_ref(None, "refs/pull/1/merge", "0.2.0", name)


def init(repo):
    repo.mkdir()
    git(repo, "init", "-q", "-b", "main")
    for key, value in (("user.name", "Fixture"), ("user.email", "test@example.invalid"),
                       ("commit.gpgsign", "false"), ("tag.gpgsign", "false")):
        git(repo, "config", key, value)
    git(repo, "commit", "-q", "--allow-empty", "-m", "fixture")


class Provenance(unittest.TestCase):
    def test_pinned_revision_and_dirty_dependency(self):
        with TemporaryDirectory() as directory:
            root = Path(directory) / "host"
            init(root)
            child = root / "component"
            init(child)
            commit = git(child, "rev-parse", "HEAD")
            git(root, "update-index", "--add", "--cacheinfo", f"160000,{commit},component")
            git(root, "commit", "-qm", "pin")
            self.assertEqual(pin(root, "component"), commit)
            (child / "untracked").write_text("unreleased", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "dirty"):
                pin(root, "component")
            git(child, "add", "untracked")
            git(child, "commit", "-qm", "next")
            with self.assertRaisesRegex(ValueError, "unpinned"):
                pin(root, "component")

    def test_tag_must_be_annotated_reachable_and_exact(self):
        with TemporaryDirectory() as directory:
            root = Path(directory) / "host"
            init(root)
            git(root, "tag", "v0.2.0-alpha.1")
            git(root, "tag", "-a", "v0.2.0", "-m", "tested")
            ref = "refs/tags/v0.2.0"
            with self.assertRaisesRegex(ValueError, "annotated"):
                check_ref(root, ref + "-alpha.1", "0.2.0-alpha.1")
            with self.assertRaisesRegex(ValueError, "history"):
                check_ref(root, ref, "0.2.0")
            git(root, "update-ref", "refs/remotes/origin/main", "HEAD")
            check_ref(root, ref, "0.2.0")
            with self.assertRaisesRegex(ValueError, "match"):
                check_ref(root, ref, "0.2.1")
            git(root, "commit", "-q", "--allow-empty", "-m", "next")
            with self.assertRaisesRegex(ValueError, "target"):
                check_ref(root, ref, "0.2.0")


if __name__ == "__main__":
    unittest.main()

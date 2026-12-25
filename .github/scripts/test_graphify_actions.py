import fnmatch
import importlib.util
import os
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest import mock

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import graphify_gate as gate
import graphify_ci as ci


def pr(author="writer", branch="release/v1.4.4"):
    return {"number": 17, "state": "open", "user": {"login": author},
            "base": {"ref": branch, "sha": "a" * 40}, "head": {"sha": "b" * 40, "repo": {"full_name": "org/repo"}}}


class FakeAPI:
    repo = "org/repo"
    def __init__(self, maintainers=()):
        self.maintainers = set(maintainers)
        self.notices = []
        self.pull = pr()
    def maintainer(self, login):
        return login in self.maintainers
    def notice(self, number, text, *, create):
        self.notices.append((number, text, create))
    def request(self, method, path, body=None):
        return self.pull


class GateTests(unittest.TestCase):
    def test_maintainer_pr_runs_automatically(self):
        api = FakeAPI({"maintainer"})
        event = {"pull_request": pr("maintainer"), "sender": {"login": "maintainer"}}
        result = gate.decide("pull_request_target", event, api)
        self.assertEqual(result["head"], "b" * 40)
        self.assertEqual(result["branch"], "release/v1.4.4")

    def test_maintainer_fork_requires_explicit_approval(self):
        api = FakeAPI({"maintainer"})
        fork = pr("maintainer")
        fork["head"]["repo"]["full_name"] = "maintainer/fork"
        result = gate.decide("pull_request_target", {"pull_request": fork, "sender": {"login": "maintainer"}}, api)
        self.assertIsNone(result)
        self.assertIn("/graphify approve", api.notices[0][1])
        api.pull = fork
        event = {"issue": {"number": 17, "pull_request": {"url": "present"}},
                 "comment": {"body": "/graphify approve " + "b" * 40, "user": {"login": "maintainer"}}}
        self.assertEqual(gate.decide("issue_comment", event, api)["head"], "b" * 40)

    def test_untrusted_author_or_sender_requires_approval(self):
        for author, actor in (("writer", "writer"), ("maintainer", "writer")):
            api = FakeAPI({"maintainer"})
            result = gate.decide("pull_request_target", {"pull_request": pr(author), "sender": {"login": actor}}, api)
            self.assertIsNone(result)
            self.assertIn("/graphify approve", api.notices[0][1])

    def test_only_maintainer_comment_approves_current_head(self):
        api = FakeAPI({"maintainer"})
        event = {"issue": {"number": 17, "pull_request": {}},
                 "comment": {"body": "/graphify approve " + "b" * 40, "user": {"login": "writer"}}}
        # GitHub includes a populated pull_request link in issue_comment events.
        event["issue"]["pull_request"] = {"url": "present"}
        self.assertIsNone(gate.decide("issue_comment", event, api))
        event["comment"]["user"]["login"] = "maintainer"
        self.assertEqual(gate.decide("issue_comment", event, api)["head"], "b" * 40)
        event["comment"]["body"] = "/graphify approve extra"
        self.assertIsNone(gate.decide("issue_comment", event, api))

    def test_approval_rejects_a_stale_commit(self):
        api = FakeAPI({"maintainer"})
        event = {"issue": {"number": 17, "pull_request": {"url": "present"}},
                 "comment": {"body": "/graphify approve " + "a" * 40, "user": {"login": "maintainer"}}}
        self.assertIsNone(gate.decide("issue_comment", event, api))

    def test_approval_does_not_enable_nonrelease_or_closed_pr(self):
        api = FakeAPI({"maintainer"})
        event = {"issue": {"number": 17, "pull_request": {"url": "present"}},
                 "comment": {"body": "/graphify approve " + "b" * 40, "user": {"login": "maintainer"}}}
        api.pull = pr(branch="main")
        self.assertIsNone(gate.decide("issue_comment", event, api))
        api.pull = pr()
        api.pull["state"] = "closed"
        self.assertIsNone(gate.decide("issue_comment", event, api))

    def test_permission_uses_maintain_role_not_generic_write(self):
        api = gate.API("https://example.test", "org/repo", "token")
        with mock.patch.object(api, "request", return_value={"permission": "write", "role_name": "maintain"}):
            self.assertTrue(api.maintainer("m"))
        with mock.patch.object(api, "request", return_value={"permission": "write", "role_name": "write"}):
            self.assertFalse(api.maintainer("w"))


class AdvisoryTests(unittest.TestCase):
    def test_comments_cover_no_findings_findings_and_incomplete(self):
        for findings, skipped, expected in (([], 0, "No findings"), ([object()], 0, "Advisory findings"), ([], 1, "Check incomplete")):
            with self.subTest(expected=expected), tempfile.TemporaryDirectory() as temp:
                report = SimpleNamespace(findings=findings, skipped_by_cap=skipped, nothing_compared="")
                engine = SimpleNamespace(git=lambda *args: "b" * 40, connection=lambda: ("https://example.test", "u", "p", ""))
                analyze = mock.Mock(return_value=report)
                duplicates = SimpleNamespace(parse_diff=lambda diff: diff, git_diff=lambda *args: "diff", NornicDB=lambda *args, **kw: None,
                    analyze=analyze, render_summary=lambda *args, **kw: "summary", DEFAULT_IGNORE=("scripts/*",))
                api = FakeAPI()
                env = {"PR_NUMBER": "17", "PR_BASE_SHA": "a" * 40, "PR_HEAD_SHA": "b" * 40,
                       "GITHUB_REPOSITORY": "org/repo", "GITHUB_API_URL": "https://example.test", "GITHUB_TOKEN": "test",
                       "RUNNER_TEMP": temp}
                with mock.patch.dict(os.environ, env), mock.patch.object(ci, "snapshot"), mock.patch.object(ci, "tools", return_value=(Path(temp), engine, duplicates)), mock.patch.object(ci, "API", return_value=api), mock.patch.object(ci, "upsert") as upsert:
                    ci.check()
                    self.assertIn(expected, upsert.call_args.args[2])
                    options = analyze.call_args.kwargs["options"]
                    self.assertGreater(options["max_candidates"], 65)
                    self.assertEqual(options["min_body_lines"], 1)
                    self.assertEqual(options["min_tokens"], 0)
                    self.assertEqual(options["min_added_fraction"], 0)
                    self.assertFalse(any(fnmatch.fnmatch("scripts/handwritten.py", x) for x in analyze.call_args.kwargs["ignore"]))

class GeneratedTests(unittest.TestCase):
    def test_references_to_generated_data_are_handwritten(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            for path in ("testing/cypher/differential/corpus.go", "testing/storagecensus/load.go"):
                (root / path).parent.mkdir(parents=True, exist_ok=True)
                (root / path).write_bytes((HERE.parents[1] / path).read_bytes())
            (root / "tool.go").write_text("// Generated by tool. DO NOT EDIT.\npackage tool\n")
            patterns = ci.generated_ignore(root)
            self.assertNotIn("testing/cypher/differential/corpus.go", patterns)
            self.assertNotIn("testing/storagecensus/load.go", patterns)
            self.assertIn("tool.go", patterns)

    def test_generated_headers_and_paths_are_ignored_but_handwritten_sources_are_not(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            files = {
                "pkg/lexer.go": "// Code generated from grammar by ANTLR. DO NOT EDIT.\npackage parser\n",
                "pkg/schema.resolvers.go": "package resolvers\n\n// Code generated by gqlgen version 1\nimport (\n)",
                "pkg/search/candidate_gen.go": "package search\n\nfunc Generate() {}\n",
                "scripts/handwritten.py": "# Handwritten script\ndef generate(): pass\n",
                "pkg/not_generated.go": "package x\n\nfunc example() {\n// Code generated by a customer.\n}\n",
                "pkg/a[1].go": "// Code generated by test. DO NOT EDIT.\npackage x\n",
                "pkg/generated.pb.go": "package proto\n",
            }
            for path, contents in files.items():
                target = root / path
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_text(contents)
            patterns = ci.generated_ignore(root)
            for path in ("pkg/lexer.go", "pkg/schema.resolvers.go", "pkg/a[1].go", "pkg/generated.pb.go", "vendor/dependency/file.go"):
                self.assertTrue(any(fnmatch.fnmatch(path, pattern) for pattern in patterns), path)
            for path in ("pkg/search/candidate_gen.go", "scripts/handwritten.py", "pkg/not_generated.go", "pkg/a1.go"):
                self.assertFalse(any(fnmatch.fnmatch(path, pattern) for pattern in patterns), path)


class CommentTests(unittest.TestCase):
    def setUp(self):
        env = mock.patch.dict(os.environ, {
            "PR_NUMBER": "17", "PR_BASE_SHA": "a" * 40, "PR_HEAD_SHA": "b" * 40,
            "GITHUB_REPOSITORY": "org/repo", "GITHUB_API_URL": "https://example.test",
            "GITHUB_TOKEN": "test", "GITHUB_SERVER_URL": "https://example.test", "GITHUB_RUN_ID": "42",
        })
        env.start()
        self.addCleanup(env.stop)

    def test_failure_checks_both_revisions_before_writing(self):
        for change in ("head", "base", "closed", "current"):
            for existing in (True, False):
                with self.subTest(change=change, existing=existing):
                    current = pr()
                    if change == "closed":
                        current["state"] = "closed"
                    elif change != "current":
                        current[change]["sha"] = "c" * 40
                    api = FakeAPI()
                    writes = []
                    def request(method, path, body=None):
                        if method != "GET":
                            writes.append(method)
                        elif path.endswith("/pulls/17"):
                            return current
                        else:
                            return [{"id": 23, "body": ci.MARKER, "user": {"login": "github-actions[bot]"}}] if existing else []
                    api.request = request
                    with mock.patch.object(ci, "API", return_value=api):
                        ci.failed()
                    self.assertEqual(writes, ["PATCH" if existing else "POST"] if change == "current" else [])

    def test_upsert_ignores_marker_from_untrusted_user(self):
        api = FakeAPI()
        calls = []
        def request(method, path, body=None):
            if path.endswith("/pulls/17"):
                return pr()
            calls.append((method, path, body))
            if method == "GET":
                return [{"id": 12, "body": ci.MARKER, "user": {"login": "other"}}]
        api.request = request
        ci.upsert(api, 17, "**No findings.**")
        self.assertEqual(calls[-1][0], "POST")
        self.assertIn("No findings", calls[-1][2]["body"])

    def test_upsert_updates_own_comment(self):
        api = FakeAPI()
        calls = []
        def request(method, path, body=None):
            if path.endswith("/pulls/17"):
                return pr()
            calls.append((method, path, body))
            if method == "GET":
                return [{"id": 23, "body": ci.MARKER, "user": {"login": "github-actions[bot]"}}]
        api.request = request
        ci.upsert(api, 17, "**No findings.**")
        self.assertEqual(calls[-1][0], "PATCH")
        self.assertTrue(calls[-1][1].endswith("/comments/23"))


if __name__ == "__main__":
    unittest.main()

import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

import qwen_review_ci as review


class ReviewTests(unittest.TestCase):
    def test_only_maintainer_command_pins_open_pr(self):
        event = {"comment": {"id": 42, "body": "/review", "user": {"type": "User", "login": "reviewer"}},
                 "issue": {"number": 7, "pull_request": {}}}
        # The GitHub event includes a nonempty pull_request object.
        event["issue"]["pull_request"]["url"] = "https://api.github.com/repos/example/repo/pulls/7"
        api = Mock(repo="example/repo")
        api.request.return_value = {"state": "open", "head": {"sha": "a" * 40},
                                    "base": {"sha": "b" * 40, "ref": "main"}}
        with tempfile.TemporaryDirectory() as directory:
            payload, outputs = Path(directory) / "event.json", Path(directory) / "outputs"
            payload.write_text(json.dumps(event))
            with patch.dict(os.environ, GITHUB_EVENT_PATH=str(payload), GITHUB_OUTPUT=str(outputs)):
                api.maintainer.return_value = False
                review.authorize(api)
                self.assertFalse(outputs.exists())
                api.request.assert_not_called()
                api.maintainer.return_value = True
                review.authorize(api)
                self.assertEqual(json.loads(outputs.read_text().split("=", 1)[1])["head"], "a" * 40)

    def test_posts_anchored_findings_inline_and_others_in_body(self):
        api = Mock(repo="example/repo")
        api.request.side_effect = [
            [],
            [{"filename": "value.go", "patch": "@@ -5,2 +5,2 @@\n unchanged\n-old\n+new"}],
            {},
        ]
        results = {"report": "Found issues.", "findings": [
            {"path": "value.go", "line": 6, "side": "RIGHT", "body": "New code breaks this case."},
            {"path": "value.go", "line": 40, "side": "RIGHT", "body": "Outside the visible patch."},
        ]}
        with patch.dict(os.environ, GITHUB_RUN_ID="1"):
            review.post_review(api, "/pulls/7", {"head": "a" * 40, "comment": 42}, results)
        method, url, body = api.request.call_args.args
        self.assertEqual((method, url, body["event"]), ("POST", "/pulls/7/reviews", "COMMENT"))
        self.assertEqual([(entry["line"], entry["side"]) for entry in body["comments"]], [(6, "RIGHT")])
        self.assertIn("Outside the visible patch.", body["body"])
        self.assertEqual(set(review.diff_anchors("@@ -5,2 +5,2 @@\n unchanged\n-old\n+new")),
                         {("LEFT", 5), ("RIGHT", 5), ("LEFT", 6), ("RIGHT", 6)})

    def test_clean_review_uses_exact_phrase(self):
        api = Mock(repo="example/repo")
        api.request.side_effect = [[], {}]
        review.post_review(api, "/pulls/7", {"head": "a" * 40, "comment": 42},
                           {"report": "No findings.", "findings": [], "clean": True})
        self.assertEqual(api.request.call_args.args[2]["body"], "Beep[boop] 🚀")
        self.assertEqual(api.request.call_args.args[2]["event"], "COMMENT")


if __name__ == "__main__":
    unittest.main()

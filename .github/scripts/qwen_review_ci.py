"""Authorize a maintainer's review request and post a non-blocking PR comment."""
import json
import os
import re
import sys
import urllib.error
import urllib.request
from pathlib import Path

from graphify_gate import API


def authorize(api):
    event = json.loads(Path(os.environ["GITHUB_EVENT_PATH"]).read_text(encoding="utf-8"))
    comment = event["comment"]
    author = comment["user"]
    issue = event["issue"]
    if not (issue.get("pull_request") and comment["body"] == "/review"
            and author["type"] == "User" and api.maintainer(author["login"])):
        return
    number = int(issue["number"])
    pr = api.request("GET", f"/repos/{api.repo}/pulls/{number}")
    if pr["state"] != "open":
        return
    data = {"number": number, "comment": int(comment["id"]),
            "head": pr["head"]["sha"], "base": pr["base"]["sha"], "base_ref": pr["base"]["ref"]}
    with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as output:
        print("request=" + json.dumps(data, separators=(",", ":")), file=output)


def diff_anchors(patch):
    """Yield reviewable patch coordinates from the GitHub file representation."""
    old = new = None
    for line in patch.splitlines():
        hunk = re.match(r"^@@ -(\d+)(?:,\d+)? \+(\d+)(?:,\d+)? @@", line)
        if hunk:
            old, new = map(int, hunk.groups())
        elif old is not None:
            if line.startswith(("-", " ")):
                yield "LEFT", old
                old += 1
            if line.startswith(("+", " ")):
                yield "RIGHT", new
                new += 1


def literal(text):
    fence = "`" * max(3, 1 + max((len(part) for part in re.findall(r"`+", text)), default=0))
    return f"{fence}text\n{text}\n{fence}"


def partition_findings(api, path, findings):
    if not findings:
        return [], []
    paths = {entry["path"] for entry in findings}
    anchors = {}
    for page in range(1, 31):
        files = api.request("GET", f"{path}/files?per_page=100&page={page}")
        for file in files:
            if file["filename"] in paths:
                anchors[file["filename"]] = set(diff_anchors(file.get("patch") or ""))
        if len(files) < 100 or paths <= anchors.keys():
            break
    inline, fallback = [], []
    for finding in findings:
        if (finding["side"], finding["line"]) in anchors.get(finding["path"], ()):
            inline.append({"path": finding["path"], "line": finding["line"], "side": finding["side"],
                           "body": literal(finding["body"])})
        else:
            fallback.append(finding)
    return inline, fallback


def post_review(api, path, data, result):
    marker = f"<!-- qwen-review:{data['comment']} -->"
    clean = result.get("clean") is True and not result["findings"]
    reviews_path = path + "/reviews"
    for page in range(1, 26):
        reviews = api.request("GET", f"{reviews_path}?per_page=100&page={page}")
        for item in reviews:
            if item["user"]["login"] == "github-actions[bot]" and (
                item["body"].startswith(marker + "\n") or
                (clean and item["body"] == "Beep[boop] 🚀" and item["commit_id"] == data["head"])
            ):
                return
        if len(reviews) < 100:
            break
    else:
        raise RuntimeError("Could not check for an existing Qwen review.")

    review_data = {"commit_id": data["head"], "event": "COMMENT"}
    if clean:
        api.request("POST", reviews_path, {**review_data, "body": "Beep[boop] 🚀"})
        return
    inline, remaining = partition_findings(api, path, result["findings"])
    run = os.environ["GITHUB_RUN_ID"]
    title = f"{marker}\n### Qwen review of `{data['head'][:12]}`\n\n"
    footer = f"\n\n[Workflow run](https://github.com/{api.repo}/actions/runs/{run})"

    def body(unanchored):
        text = result["report"]
        if unanchored:
            text += "\n\nAdditional findings\n" + "\n\n".join(
                f"{item['path']}:{item['line']} ({item['side']})\n{item['body']}" for item in unanchored)
        return title + literal(text) + footer

    try:
        api.request("POST", reviews_path, {**review_data, "body": body(remaining), "comments": inline})
    except urllib.error.HTTPError as error:
        if error.code != 422 or not inline:
            raise
        api.request("POST", reviews_path, {**review_data, "body": body(result["findings"])})


def review(api):
    data = json.loads(os.environ["QWEN_REVIEW_REQUEST"])
    number = data["number"]
    path = f"/repos/{api.repo}/pulls/{number}"
    pr = api.request("GET", path)
    if pr["state"] != "open" or pr["head"]["sha"] != data["head"] or pr["base"]["sha"] != data["base"]:
        print("The PR changed while queued. Comment /review again.")
        return
    origin = os.environ["QWEN_REVIEW_ORIGIN"].rstrip("/")
    if origin != "https://radeon.tail2f19fb.ts.net:8444":
        raise ValueError("Unexpected Radeon review origin.")
    req = urllib.request.Request(origin + "/review", data=json.dumps(data).encode(), headers={
        "Content-Type": "application/json", "Authorization": "Bearer " + os.environ["QWEN_REVIEW_TOKEN"],
    })
    try:
        with urllib.request.urlopen(req, timeout=610) as response:
            result = json.loads(response.read(65537))
        text = result["report"]
        if not isinstance(text, str) or not text.strip() or len(text) > 16000:
            raise ValueError("Invalid review response")
        if not isinstance(result["findings"], list):
            raise ValueError("Invalid findings response")
    except (OSError, ValueError, KeyError):
        text = "Review unavailable. See the workflow run or ask a maintainer to check the Radeon review service."
        result = {"report": text, "findings": [], "clean": False}
        unavailable = True
    else:
        unavailable = text.startswith("Review unavailable.")
    current = api.request("GET", path)
    if current["state"] != "open" or current["head"]["sha"] != data["head"] or current["base"]["sha"] != data["base"]:
        print("The PR changed during review. Discarding the result.")
        return
    post_review(api, path, data, result)
    if unavailable:
        raise RuntimeError("Radeon review unavailable.")


if __name__ == "__main__":
    github = API(os.environ["GITHUB_API_URL"], os.environ["GITHUB_REPOSITORY"], os.environ["GITHUB_TOKEN"])
    {"authorize": authorize, "review": review}[sys.argv[1]](github)

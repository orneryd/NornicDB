"""Read-only evidence collected by the host before the PR review."""
import json
import re
import subprocess
import urllib.parse
import urllib.request
from pathlib import Path

GRAPH_BRIDGE = Path.home() / ".local/bin/nornic-mcp-buttocks"
SAFE_PATH = re.compile(r"(?:[A-Za-z0-9_][A-Za-z0-9_.-]*/)*[A-Za-z0-9_][A-Za-z0-9_.-]*\.(?:go|md|ts|tsx|py)")
TOPICS = {
    "security": ("NornicDB authentication role permissions database isolation audit test",
                 "repo:neo4j/neo4j read only authorization"),
    "storage": ("NornicDB storage transaction concurrency isolation tests",
                "repo:golang/go context cancellation concurrency"),
    "query": ("NornicDB Cypher query parser transaction regression tests",
              "repo:neo4j/neo4j Cypher parser"),
    "ui": ("NornicDB browser HTTP API error handling and accessibility",
           "repo:facebook/react accessibility focus"),
    "general": ("NornicDB implementation and regression test ownership",
                "repo:orneryd/NornicDB regression tests"),
}


def topic(paths):
    for name, prefixes in (
        ("security", ("pkg/auth/", "pkg/audit/", "pkg/server/", "pkg/bolt/", "pkg/mcp/",
                      "pkg/config/", "cmd/nornicdb/", "docs/security/", ".github/workflows/")),
        ("storage", ("pkg/storage/", "pkg/multidb/")),
        ("query", ("pkg/cypher/",)),
        ("ui", ("ui/", "docs-site/")),
    ):
        if any(path.startswith(prefixes) for path in paths):
            return name
    return "general"


def upstream_issues(query):
    params = urllib.parse.urlencode({"q": "is:issue " + query, "per_page": 3})
    request = urllib.request.Request("https://api.github.com/search/issues?" + params, headers={
        "Accept": "application/vnd.github+json", "User-Agent": "NornicDB-PR-review",
    })
    with urllib.request.urlopen(request, timeout=6) as response:
        data = json.loads(response.read(262145))
    return [{"title": item["title"][:180], "url": item["html_url"]}
            for item in data["items"][:3]
            if re.fullmatch(r"https://github\.com/[\w.-]+/[\w.-]+/issues/\d+", item["html_url"])]


def graph_matches(query):
    request = {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {
        "name": "discover", "arguments": {"query": query, "limit": 4, "depth": 1},
    }}
    result = subprocess.run([str(GRAPH_BRIDGE)], input=json.dumps(request) + "\n",
                            text=True, capture_output=True, timeout=10, check=True)
    reply = json.loads(result.stdout)
    if "error" in reply or reply["result"].get("isError"):
        raise ValueError("NornicDB lookup failed")
    for item in reply["result"]["content"]:
        if item["type"] == "text":
            yield from json.loads(item["text"])["results"][:4]


def graph_excerpts(query, base, git):
    excerpts = []
    seen = set()
    for hit in graph_matches(query):
        properties = hit.get("properties", {})
        path = properties.get("source_file")
        if (properties.get("repo") != "orneryd/NornicDB" or not isinstance(path, str)
                or not SAFE_PATH.fullmatch(path) or path in seen):
            continue
        location = re.fullmatch(r"L([1-9]\d{0,5})", str(properties.get("source_location")))
        if not location:
            continue
        object_name = f"{base}:{path}"
        try:
            if int(git("cat-file", "-s", object_name)) > 262144:
                continue
            lines = git("show", object_name).decode("utf-8", errors="replace").splitlines()
        except subprocess.SubprocessError:
            continue
        line = int(location[1])
        if line > len(lines):
            continue
        seen.add(path)
        first = max(1, line - 3)
        excerpts.append({"path": path, "start_line": first,
                         "base_excerpt": "\n".join(lines[first - 1:line + 9])[:1400]})
    return excerpts


def collect_evidence(paths, base, git):
    graph_query, web_query = TOPICS[topic(paths)]
    result = {}
    for name, lookup in (
        ("public_issue_search", lambda: upstream_issues(web_query)),
        ("nornic_code_graph", lambda: graph_excerpts(graph_query, base, git)),
    ):
        try:
            result[name] = lookup()
        except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError):
            result[name] = {"status": "unavailable"}
    return result

"""Isolate a fresh SAGA test host from automatic Heimdall plugin retrieval."""

import json
import re
from pathlib import Path


def isolate(env, run):
    """Use private empty discovery directories; load SAGA by explicit path."""
    for key, name in (("NORNICDB_PLUGINS_DIR", "empty-plugins"),
                      ("NORNICDB_HEIMDALL_PLUGINS_DIR", "empty-heimdall")):
        path = run / name
        path.mkdir(mode=0o700)
        env[key] = str(path.resolve())


def verify(log, requests):
    """Reject a run with missing or unexpected startup, hook or tool events."""
    ready = [json.loads(line) for line in log.splitlines()
             if line.startswith("{") and '"server.heimdall.ready"' in line]
    if len(ready) != 1 or ready[0].get("plugins_loaded") != 1 or "Heimdall using saga:" not in log:
        raise RuntimeError("expected exactly one Heimdall plugin and the SAGA provider")
    hooks = re.findall(r"PrePrompt hooks: request=(\S+) plugins=(\d+) hooks=(\d+)", log)
    if (len(hooks) != requests or len({key for key, _, _ in hooks}) != requests
            or any((plugins, count) != ("1", "0") for _, plugins, count in hooks)):
        raise RuntimeError("unexpected pre-prompt hooks or missing request evidence")
    if any(marker in log for marker in ("HeimdallCodingAgent", "Graph-RAG", "event_id=heimdall.tool.call")):
        raise RuntimeError("unexpected coding-agent retrieval or tool execution")
    return {"plugins": 1, "requests": requests, "pre_prompt_hooks": 0, "tool_calls": 0}


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Audit a dedicated SAGA host log for extra retrieval hooks.")
    parser.add_argument("log", type=Path)
    parser.add_argument("--requests", type=int, required=True, help="Expected authenticated Bifrost chat requests")
    args = parser.parse_args()
    print(json.dumps(verify(args.log.read_text(), args.requests)))

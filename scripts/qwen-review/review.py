"""Radeon review endpoint, native T3 workflow worker, and sandboxed Go checks."""
import hmac
import json
import os
import re
import signal
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path, PurePosixPath
from uuid import uuid4

from review_evidence import collect_evidence, topic

HOME = Path.home()
HERE = Path(__file__).resolve().parent
REPO = HOME / "src/NornicDB"
T3 = HOME / ".local/bin/t3"
T3_STATE = HOME / ".local/share/radeon-t3/state"
SANDBOX = "nornic-qwen-review:local"
REQUEST_SIZE = 4096
DIFF_SIZE = 64000
BUSY = threading.Lock()


def command(args, *, timeout, data=None, **kwargs):
    return subprocess.run(args, input=data, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                          timeout=timeout, check=True, **kwargs).stdout


def validate(payload):
    for key in ("number", "comment"):
        if type(payload[key]) is not int or not 0 < payload[key] < 2**63:
            raise ValueError("Invalid request ID")
    for key in ("head", "base"):
        if not isinstance(payload[key], str) or not re.fullmatch("[0-9a-f]{40}", payload[key]):
            raise ValueError("Invalid revision")
    ref = payload["base_ref"]
    if not isinstance(ref, str) or not re.fullmatch(r"[a-zA-Z0-9_./-]{1,120}", ref):
        raise ValueError("Invalid base ref")
    command(["git", "check-ref-format", f"refs/heads/{ref}"], timeout=5)
    return {key: payload[key] for key in ("number", "comment", "head", "base", "base_ref")}


def git(*args, timeout=20):
    return command(["git", "-C", str(REPO), "-c", "core.hooksPath=/dev/null",
                    "-c", "protocol.file.allow=never", *args], timeout=timeout)


def sandbox(worktree, packages, patch="", timeout=205):
    container = f"nornic-qwen-review-{uuid4().hex}"
    args = ["sudo", "-n", "docker", "run", "--rm", "--name", container, "-i", "--network=none",
            "--read-only", "--cap-drop=ALL", "--security-opt=no-new-privileges",
            "--memory=4g", "--memory-swap=4g", "--cpus=2", "--pids-limit=256",
            "--user=65534:65534", "--tmpfs=/scratch:exec,size=3500m,mode=1777",
            "--tmpfs=/tmp:exec,size=512m,mode=1777", "--log-driver=none",
            "--env=HOME=/scratch", "--env=GOCACHE=/scratch/cache", "--env=GOTMPDIR=/scratch",
            "--env=GOPROXY=off",
            "--env=GOSUMDB=off", "--env=GOWORK=off", "--env=GOTOOLCHAIN=local",
            "--env=GOFLAGS=-mod=readonly -p=2", "--env=GOMAXPROCS=2",
            "--mount", f"type=bind,src={worktree},dst=/source,readonly",
            "--mount", f"type=bind,src={HERE / 'check.sh'},dst=/check.sh,readonly",
            SANDBOX, "/bin/sh", "/check.sh", "patch" if patch else "as-is", *packages]
    try:
        with tempfile.TemporaryFile() as log:
            process = subprocess.run(["prlimit", "--fsize=262144", "--", *args],
                                     input=patch.encode(), stdout=log, stderr=log, timeout=timeout)
            log.seek(0)
            output = log.read(12000).decode(errors="replace")
            if log.read(1):
                output += "\n[Check output truncated]"
            if process.returncode:
                output += f"\nSandbox exited with status {process.returncode}."
            return output
    except subprocess.TimeoutExpired:
        return "Sandbox exceeded its time limit."
    finally:
        subprocess.run(["sudo", "-n", "docker", "rm", "-f", container], stdout=subprocess.DEVNULL,
                       stderr=subprocess.DEVNULL, timeout=15, check=False)


def infer(system, evidence, tokens, timeout):
    key = (HOME / "radeon-llm/heimdall-api.key").read_text().strip()
    request = urllib.request.Request("http://172.17.0.1:4271/v1/chat/completions",
                                     headers={"Content-Type": "application/json", "Authorization": f"Bearer {key}"},
                                     data=json.dumps({
                                         "model": "qwen4-35b-a3b", "temperature": 0.15, "max_tokens": tokens,
                                         "chat_template_kwargs": {"enable_thinking": False},
                                         "response_format": {"type": "json_object"},
                                         "messages": [{"role": "system", "content": system},
                                                      {"role": "user", "content": json.dumps(evidence)}],
                                     }).encode())
    with urllib.request.urlopen(request, timeout=timeout) as response:
        choice = json.loads(response.read(256000))["choices"][0]
    if choice["finish_reason"] != "stop":
        raise ValueError("Qwen did not finish its response")
    return json.loads(choice["message"]["content"])


def collect(payload):
    # The checked-out revision and its metadata come from the fixed public origin.
    # PR text is input to Qwen. No checked-out script runs on Radeon itself.
    deadline = time.monotonic() + 520
    unique = uuid4().hex
    head_ref, base_ref = (f"refs/qwen-review/{unique}/{end}" for end in ("head", "base"))
    with tempfile.TemporaryDirectory(prefix="nornic-qwen-") as temp:
        worktree = Path(temp) / "tree"
        try:
            git("fetch", "--no-tags", "--no-recurse-submodules", "--no-write-fetch-head",
                "https://github.com/orneryd/NornicDB.git",
                f"refs/pull/{payload['number']}/head:{head_ref}",
                    f"refs/heads/{payload['base_ref']}:{base_ref}", timeout=45)
            if git("rev-parse", head_ref).decode().strip() != payload["head"]:
                raise ValueError("PR head changed while queued")
            git("merge-base", "--is-ancestor", payload["base"], base_ref)
            os.environ["GIT_LFS_SKIP_SMUDGE"] = "1"
            git("worktree", "add", "--detach", str(worktree), payload["head"], timeout=45)
            span = f"{payload['base']}...{payload['head']}"
            names = git("diff", "--name-only", "-z", span).decode().split("\0")
            changed_folders = {str(PurePosixPath(name).parent) for name in names if name.endswith(".go")}
            folders = sorted(name for name in changed_folders if (worktree / name).is_dir())
            unchecked_modules = any(PurePosixPath(name).name in ("go.mod", "go.sum", "go.work") for name in names)
            packages = ["./" + name for name in folders[:4]]
            with tempfile.TemporaryFile() as diff:
                subprocess.run(["git", "-C", str(REPO), "diff", "--no-ext-diff", "--no-textconv", span],
                               stdout=diff, stderr=subprocess.DEVNULL, check=True, timeout=20)
                diff.seek(0)
                excerpt = diff.read(DIFF_SIZE).decode(errors="replace")
                truncated = bool(diff.read(1))
            checks = sandbox(worktree, packages) if packages else "No changed Go packages selected."
            evidence = {"diff": excerpt, "diff_truncated": truncated, "checks": checks,
                        "packages_checked": packages, "go_packages_total": len(changed_folders),
                        "module_files_changed": unchecked_modules}
            evidence.update(collect_evidence(names, payload["base"], git))
            system = (HERE / "prompt.txt").read_text() + "\n\n" + (HERE / "review-skills.txt").read_text()
            review = infer(system, evidence, 1800, 95)
            report = review["report"].strip()
            if not report or len(report) > 7000:
                raise ValueError("Invalid model report")
            findings = review["findings"]
            if not isinstance(findings, list) or len(findings) > 20:
                raise ValueError("Invalid findings")
            for finding in findings:
                if (not isinstance(finding, dict) or not isinstance(finding.get("path"), str)
                        or type(finding.get("line")) is not int or finding["line"] < 0
                        or finding.get("side") not in ("LEFT", "RIGHT")
                        or not isinstance(finding.get("body"), str) or not 0 < len(finding["body"]) <= 1800):
                    raise ValueError("Invalid inline finding")
            patch = review.get("patch")
            remaining = len(changed_folders) - len(packages)
            coverage = "Diff: first 64 KB only.\n" if truncated else ""
            if remaining:
                coverage += f"Go checks: {len(packages)} of {len(changed_folders)} changed package paths.\n"
            if unchecked_modules:
                coverage += "Module files changed. Full dependency impact was outside this review.\n"
            complete = not (truncated or remaining or unchecked_modules)
            if packages:
                statuses = re.findall(r"^=== (vet|staticcheck|test) exit (\d+) ===$", checks, re.M)
                checks_passed = statuses == [("vet", "0"), ("staticcheck", "0"), ("test", "0")]
                complete &= checks_passed
                coverage += "Packages: " + ", ".join(packages) + "\n"
                coverage += "Checks: " + (", ".join(f"{name}={code}" for name, code in statuses)
                                         if statuses else checks[:500].strip()) + "\n"
                if statuses and not checks_passed:
                    coverage += "Check output excerpt:\n" + checks[:1600].strip() + "\n"
            # Re-run only when the baseline produced a test result and the analyzers both finished.
            # This preserves the separate budget for exploring alternatives.
            time_left = deadline - time.monotonic()
            if (time_left > 30 and packages and topic(names) != "security"
                    and statuses[:2] == [("vet", "0"), ("staticcheck", "0")]
                    and ("test", "124") not in statuses and len(statuses) == 3
                    and isinstance(patch, str) and patch.startswith("diff --git ") and len(patch) <= 8000):
                outcome = sandbox(worktree, packages, patch, timeout=min(205, time_left))
                statuses = re.findall(r"^=== (vet|staticcheck|test) exit (\d+) ===$", outcome, re.M)
                coverage += "Scratch alternative: " + (", ".join(f"{name}={code}" for name, code in statuses)
                                                      if statuses else outcome[:500].strip()) + "\n"
            clean = complete and not findings
            return {"report": (coverage + "\n" + report).strip(), "findings": findings, "clean": clean}
        finally:
            if worktree.exists():
                git("worktree", "remove", "--force", str(worktree), timeout=25)
            for ref in (head_ref, base_ref):
                git("update-ref", "-d", ref)


def t3_call(operation, *args):
    return json.loads(command([str(T3), "workflow", operation, *args,
                               "--base-dir", str(T3_STATE), "--json"], timeout=12))


class Handler(BaseHTTPRequestHandler):
    def send_json(self, code, body):
        data = json.dumps(body).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_POST(self):
        if self.path != "/review":
            self.send_json(404, {"error": "Unknown route"})
            return
        if not hmac.compare_digest(self.headers.get("Authorization", "").encode(), self.server.authorization):
            self.send_json(401, {"error": "Authorization required"})
            return
        if not BUSY.acquire(blocking=False):
            self.send_json(429, {"error": "Radeon is reviewing another PR"})
            return
        try:
            size = int(self.headers.get("Content-Length", "0"))
            if not 0 < size <= REQUEST_SIZE:
                self.send_json(413, {"error": "Invalid request size"})
                return
            self.connection.settimeout(8)
            data = validate(json.loads(self.rfile.read(size)))
            self.connection.settimeout(20)
            start = t3_call("start", "nornic-qwen-review", "--input", json.dumps(data),
                            "--key", f"pr-{data['number']}-comment-{data['comment']}")
            run_id = start["run"]["runId"]
            end = time.monotonic() + 585
            while time.monotonic() < end:
                result = t3_call("show", run_id)
                status = result["run"]["status"]
                if status == "completed":
                    self.send_json(200, result["run"]["result"])
                    return
                if status not in ("queued", "running"):
                    raise RuntimeError(f"T3 review status: {status}")
                time.sleep(3)
            raise TimeoutError("T3 review expired")
        except (OSError, ValueError, KeyError, TypeError, RuntimeError, subprocess.SubprocessError) as exc:
            print(f"Review request failed: {type(exc).__name__}", file=sys.stderr, flush=True)
            self.send_json(502, {"error": "Radeon review did not complete"})
        finally:
            BUSY.release()


if __name__ == "__main__":
    if sys.argv[1:] == ["collect"]:
        signal.signal(signal.SIGTERM, lambda *_: sys.exit(1))
        print(json.dumps(collect(validate(json.load(sys.stdin)))))
    elif sys.argv[1:] == ["serve"]:
        server = ThreadingHTTPServer(("127.0.0.1", 4388), Handler)
        server.authorization = b"Bearer " + (HERE / "review.key").read_bytes().strip()
        server.serve_forever()
    else:
        sys.exit("Expected collect or serve")

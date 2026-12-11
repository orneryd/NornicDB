import { execFile } from "node:child_process";
import { homedir } from "node:os";
import { join } from "node:path";

const { workflow, step, subject } = T3;
const Request = Schema.Struct({
  number: Schema.Number, comment: Schema.Number, head: Schema.String,
  base: Schema.String, base_ref: Schema.String,
});
const Report = Schema.Struct({
  report: Schema.String,
  clean: Schema.Boolean,
  findings: Schema.Array(Schema.Struct({
    path: Schema.String, line: Schema.Number, side: Schema.Literals(["LEFT", "RIGHT"]), body: Schema.String,
  })),
});

const unavailable = (report: string) => ({ report, clean: false, findings: [] });

export default workflow(
  "nornic-qwen-review",
  { version: 1, payload: Request, concurrency: 1 },
  Effect.fn(function* (request) {
    yield* subject(`https://github.com/orneryd/NornicDB/pull/${request.number}`);
    return yield* step("review", { returns: Report }, Effect.promise(() => new Promise((resolve) => {
      const home = homedir();
      const child = execFile("/usr/bin/python3", [
        join(home, ".codex/mesh/slot.py"), "/usr/bin/python3",
        join(home, ".local/share/radeon-t3/qwen-review/review.py"), "collect",
      ], { timeout: 550_000, maxBuffer: 32_768, killSignal: "SIGTERM" }, (error, stdout) => {
        if (error) {
          console.error("Qwen PR review worker failed", { number: request.number, code: error.code });
          resolve(unavailable("Review unavailable. Check the Radeon review worker log and run /review again."));
          return;
        }
        try {
          resolve(JSON.parse(stdout));
        } catch {
          resolve(unavailable("Review unavailable. Radeon returned an invalid result."));
        }
      });
      child.stdin?.on("error", () => {});
      child.stdin?.end(JSON.stringify(request));
    })));
  }),
);

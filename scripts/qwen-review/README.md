# Radeon PR reviews

A maintainer or administrator can comment `/review` on an open NornicDB pull request. The job uses the default branch workflow, captures the exact base and head, and queues one native T3 workflow on Radeon. The GitHub job posts an advisory review with inline findings anchored to the diff. Findings that GitHub cannot anchor appear in the review body. A complete clean review says `Beep[boop] 🚀`.

The worker fetches the public PR into a detached worktree from `/home/tj/src/NornicDB`. It removes the worktree and its temporary refs when done. Qwen receives the diff and evidence from Go vet, Staticcheck's SA checks, and package tests. Tests run without network access in a container that gets a read-only copy of the worktree and a writable scratch filesystem. The model can propose one patch to try with the same checks. The patch and its changes stay in the sandbox. The report discloses truncation, missing dependencies, package limits, and check failures.

## Deploy on Radeon

Copy the runtime files in this directory to `/home/tj/.local/share/radeon-t3/qwen-review/`. Place the trusted default branch `go.mod` and `go.sum` in a separate Docker build context with this Dockerfile. Build `nornic-qwen-review:local` and repeat when the default branch's dependencies change. The image contains the public dependencies needed offline. Install `nornic-qwen-review.ts` in `/home/tj/.local/share/radeon-t3/state/workflows/` and enable Workflows in T3 Settings. Install and start the systemd unit. The intake expects a random bearer key in `qwen-review/review.key` with mode 0600. Expose the listener through Tailscale Serve on HTTPS port 8444 and keep Funnel disabled.

Create the GitHub environment `qwen-review` and restrict it to `main`. Add environment secret `QWEN_REVIEW_TOKEN` from the Radeon key. Set `QWEN_REVIEW_ORIGIN` to `https://radeon.tail2f19fb.ts.net:8444`. The workflow uses the repository secrets `TS_OAUTH_CLIENT_ID` and `TS_OAUTH_CLIENT_SECRET` and the `tag:nornic-ci` runner tag already used by Release Graphify. The tailnet policy must allow that tag to reach Radeon on TCP port 8444. The review service also requires the environment's bearer token. Enable comment-triggered reviews by merging the workflow to `main` and post `/review` on an open pull request to verify hosted runner access. See the [Tailscale OAuth setup](https://tailscale.com/docs/integrations/github/github-action?tab=oauth+client).

## Maintenance

Edit the source in `scripts/qwen-review/` and `.github/{scripts,workflows}/` in your regular T3 session. The live copies are under `/home/tj/.local/share/radeon-t3/qwen-review/` and `/home/tj/.local/share/radeon-t3/state/workflows/nornic-qwen-review.ts`. Deploy updates after reviewing their diff and running the focused checks. The PR review worker itself can exercise an alternative patch to the proposed change. System config, credentials, and deployed workflow files stay outside that worker's sandbox.

#!/usr/bin/env bash
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
fixture="$(mktemp -d)"
trap 'rm -rf "${fixture}"' EXIT
mkdir -p "${fixture}/bin"

cat > "${fixture}/bin/docker" <<'DOCKER'
#!/usr/bin/env bash
set -euo pipefail
printf '%s\n' "$*" >> "${FAKE_DOCKER_LOG}"
case "$1" in
  pull)
    count=0
    if [[ -f "${FAKE_DOCKER_STATE}" ]]; then
      count="$(cat "${FAKE_DOCKER_STATE}")"
    fi
    count=$((count + 1))
    printf '%s\n' "${count}" > "${FAKE_DOCKER_STATE}"
    if (( count <= FAKE_PULL_FAILURES )); then
      echo 'Docker Hub returned 502 Bad Gateway' >&2
      exit 1
    fi
    ;;
  create) printf '%s\n' fixture-container ;;
  cp|rm) ;;
  *) echo "unexpected docker command: $*" >&2; exit 2 ;;
esac
DOCKER
cat > "${fixture}/bin/sleep" <<'SLEEP'
#!/usr/bin/env bash
exit 0
SLEEP
chmod +x "${fixture}/bin/docker" "${fixture}/bin/sleep"

assert_count() {
  local command="$1" expected="$2" actual
  actual="$(grep -c "^${command} " "${FAKE_DOCKER_LOG}" || true)"
  if [[ "${actual}" != "${expected}" ]]; then
    echo "expected ${expected} ${command} calls, got ${actual}" >&2
    cat "${FAKE_DOCKER_LOG}" >&2
    exit 1
  fi
}

export FAKE_DOCKER_LOG="${fixture}/docker.log"
export FAKE_DOCKER_STATE="${fixture}/pull-count"
export PATH="${fixture}/bin:${PATH}"

export FAKE_PULL_FAILURES=0
if ! bash "${root}/scripts/hydrate-llama-cpu-libs.sh" > "${fixture}/success.out" 2>&1; then
  echo 'successful pull failed' >&2
  cat "${fixture}/success.out" >&2
  exit 1
fi
assert_count pull 1
assert_count create 1
assert_count cp 2
assert_count rm 1

: > "${FAKE_DOCKER_LOG}"
printf '0\n' > "${FAKE_DOCKER_STATE}"
export FAKE_PULL_FAILURES=1
if ! bash "${root}/scripts/hydrate-llama-cpu-libs.sh" > "${fixture}/transient.out" 2>&1; then
  echo 'transient Docker Hub failure was not retried' >&2
  cat "${fixture}/transient.out" >&2
  exit 1
fi
assert_count pull 2
assert_count create 1
assert_count cp 2
assert_count rm 1
digest="$(tr -d '\r\n' < "${root}/lib/llama/CPU_IMAGE_DIGEST")"
if [[ "$(grep -Fc "@${digest}" "${FAKE_DOCKER_LOG}" || true)" != 3 ]]; then
  echo 'pull lost the pinned image digest' >&2
  exit 1
fi

: > "${FAKE_DOCKER_LOG}"
printf '0\n' > "${FAKE_DOCKER_STATE}"
export FAKE_PULL_FAILURES=4
if bash "${root}/scripts/hydrate-llama-cpu-libs.sh" > "${fixture}/permanent.out" 2>&1; then
  echo 'permanent pull failure was silently accepted' >&2
  exit 1
fi
assert_count pull 4
assert_count create 0
assert_count cp 0

echo 'PASS: successful and transient pulls preserved the digest; permanent failure propagated'

#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${ROOT_DIR}"

LLAMA_VERSION="$(sed -n 's/^LLAMA_VERSION ?= //p' Makefile | head -n1)"
if [[ -z "${LLAMA_VERSION}" ]]; then
  echo "Failed to determine LLAMA_VERSION from Makefile" >&2
  exit 1
fi

LLAMA_DIGEST="$(tr -d '\r\n' < lib/llama/CPU_IMAGE_DIGEST)"
LLAMA_IMAGE="timothyswt/llama-cpu-libs:${LLAMA_VERSION}@${LLAMA_DIGEST}"
# Docker Hub can return a temporary 5xx while the pinned artifact is healthy.
# Retry only the transfer; never continue to extraction without a successful
# pull, and keep the digest pin on every attempt.
for attempt in 1 2 3 4; do
  if docker pull "${LLAMA_IMAGE}"; then
    break
  fi
  if (( attempt == 4 )); then
    echo "Failed to pull pinned llama CPU libraries after ${attempt} attempts" >&2
    exit 1
  fi
  delay=$((1 << attempt))
  echo "Retrying pinned llama CPU library pull in ${delay}s (attempt ${attempt}/4)" >&2
  sleep "${delay}"
done

CID="$(docker create --platform linux/amd64 "${LLAMA_IMAGE}")"
cleanup() {
  docker rm -f "${CID}" >/dev/null 2>&1 || true
}
trap cleanup EXIT

mkdir -p lib/llama
docker cp "${CID}:/output/lib/libllama_combined.a" "lib/llama/libllama_linux_amd64.a"
docker cp "${CID}:/output/include/." "lib/llama/"

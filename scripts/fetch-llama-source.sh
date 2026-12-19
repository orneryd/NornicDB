#!/bin/sh
# Linux prerequisite builds run this in their empty source directory.
set -eu

pins=$(dirname "$0")
version=$(tr -d '\r\n' < "$pins/VERSION")
revision=$(tr -d '\r\n' < "$pins/REVISION")
digest=$(tr -d '\r\n' < "$pins/SOURCE_SHA256")
if [ "$1" != "$version" ]; then
    echo "Requested llama.cpp $1 does not match pinned version $version" >&2
    exit 1
fi

# Fetch by immutable revision. Network retries must never bypass verification.
archive=$(mktemp)
trap 'rm -f "$archive"' EXIT
curl --fail --show-error --silent --retry 4 --retry-all-errors \
    --connect-timeout 15 --max-time 120 --retry-max-time 300 \
    --output "$archive" "https://codeload.github.com/ggml-org/llama.cpp/tar.gz/$revision"
printf '%s  %s\n' "$digest" "$archive" | sha256sum --check -
tar -xzf "$archive" --strip-components=1 "llama.cpp-$revision"

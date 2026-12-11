#!/bin/sh
set -eu
mkdir /scratch/repo
cd /source
tar --exclude=./.git -cf - . | tar -C /scratch/repo -xf -
cd /scratch/repo
mode=$1
shift
if [ "$mode" = patch ]; then
    git apply --whitespace=nowarn -
fi
for check in vet staticcheck test; do
    printf '\n=== %s ===\n' "$check"
    case "$check" in
        vet) timeout 100s go vet "$@" && status=0 || status=$? ;;
        staticcheck) timeout 75s staticcheck -checks=SA* "$@" && status=0 || status=$? ;;
        test) timeout 90s go test -vet=off -p=2 -timeout=60s "$@" && status=0 || status=$? ;;
    esac
    printf '=== %s exit %s ===\n' "$check" "$status"
done

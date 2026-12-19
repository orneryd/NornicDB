#!/bin/sh
# Run offline. Only the HTTP transfer is replaced, so a bad archive must fail
# the production checksum check before tar can write any source files.
set -eu
root=$(cd "$(dirname "$0")/../.." && pwd)
fixture=$(mktemp -d)
trap 'rm -rf "$fixture"' EXIT
export fixture
cd "$fixture"
cp "$root/scripts/fetch-llama-source.sh" "$root/lib/llama/VERSION" "$root/lib/llama/REVISION" .
version=$(cat VERSION)
revision=$(cat REVISION)
mkdir "llama.cpp-$revision" output
echo "fixture" > "llama.cpp-$revision/CMakeLists.txt"
tar -czf source.tar.gz "llama.cpp-$revision"
sha256sum source.tar.gz | cut -d ' ' -f 1 > SOURCE_SHA256
cat > curl <<'MOCK'
#!/bin/sh
set -eu
while [ "$1" != --output ]; do shift; done
test "$3" = "https://codeload.github.com/ggml-org/llama.cpp/tar.gz/$(cat "$fixture/REVISION")"
cp "$fixture/source.tar.gz" "$2"
MOCK
chmod +x curl
export PATH="$fixture:$PATH"
cd output
if sh ../fetch-llama-source.sh wrong-version; then exit 1; fi
test ! -e CMakeLists.txt
sh ../fetch-llama-source.sh "$version"
cmp "../llama.cpp-$revision/CMakeLists.txt" CMakeLists.txt
rm CMakeLists.txt
printf '%064d\n' 0 > ../SOURCE_SHA256
if sh ../fetch-llama-source.sh "$version"; then exit 1; fi
test ! -e CMakeLists.txt
echo "PASS: pinned llama.cpp source, mismatched version and invalid digest"

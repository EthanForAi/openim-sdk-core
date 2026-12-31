#!/usr/bin/env bash
# Compiles the repository, including the web version, and runs the unit tests that need no external service.
# Used by .github/workflows/unit-tests.yml. Run it locally with: bash scripts/unit-tests.sh

# Only packages whose tests were read and use no real database, server or push provider.
# Do not replace the list with ./... because some older tests use the addresses of real servers.
# Read all _test.go files of a package, including init and TestMain, before adding it.
# A regular expression after the package limits the run to the matching tests.
TESTS='
./internal/conversation_msg
./internal/group
./internal/interaction
./internal/relation
./internal/third ^Test(LogTailAndZip|UploadLogs|Third_|Log_|Zip_|KnownIssue_)
./internal/third/file ^Test(AC[0-9]|Multipart|UploadCancel|UploadFile_|FileHelper_|KnownIssue_)
./internal/user
./open_im_sdk
./open_im_sdk_callback
./pkg/api
./pkg/cache
./pkg/ccontext
./pkg/cliconf
./pkg/common
./pkg/content_type
./pkg/converter
./pkg/datafetcher
./pkg/db ^Test(LocalDB|KnownIssue_|ConversationListSplit)
./pkg/network ^Test(AC[0-9]|ApiPost|HTTPClient_|Paging_|KnownIssue_)
./pkg/sdkerrs
./pkg/syncer
./pkg/utils
./pkg/version
./sdk_struct
'

# Packages with a known data race, tested without -race. Remove a package once its race is fixed,
# and do not add packages to make the check pass.
NO_RACE='
'

set -o pipefail
# UNIT_TESTS_DIR runs this copy of the script against another checkout.
cd "${UNIT_TESTS_DIR:-$(dirname "${BASH_SOURCE[0]}")/..}" || exit 1

failed=""
ran=0
out=$(mktemp) || exit 1
trap 'rm -f "$out"' EXIT

run() {
  echo "+ $*"
  "$@" 2>&1 | tee "$out"
  local code=$?
  [ "$code" -eq 0 ] || failed="$failed
  $*"
  return "$code"
}

go_test() {
  run go test -timeout 300s "$@"
  ran=$((ran + $(grep -E '^ok[[:space:]]' "$out" | grep -cv 'no tests to run')))
}

# Some tests touch known races of the product code and are left out by -race. Their packages have a
# test file with a !race build tag.
has_tests_without_race() {
  grep -Eqs '^//go:build .*!race' "$1"/*_test.go
}

run go build ./... || exit 1

race=() plain=()
while read -r pkg pattern; do
  [ -n "$pkg" ] || continue
  # Packages that only exist on other branches.
  [ -d "$pkg" ] || { echo "skipped, not on this branch: $pkg"; continue; }
  no_race=""
  grep -Fxq -- "$pkg" <<<"$NO_RACE" && no_race=1
  if [ -n "$pattern" ]; then
    [ -n "$no_race" ] || go_test -race -run "$pattern" "$pkg"
    if [ -n "$no_race" ] || has_tests_without_race "$pkg"; then go_test -run "$pattern" "$pkg"; fi
  else
    [ -n "$no_race" ] || race+=("$pkg")
    if [ -n "$no_race" ] || has_tests_without_race "$pkg"; then plain+=("$pkg"); fi
  fi
done <<<"$TESTS"
[ "${#race[@]}" -eq 0 ] || go_test -race "${race[@]}"
[ "${#plain[@]}" -eq 0 ] || go_test "${plain[@]}"

# The web version has a js build tag, so "go build ./..." does not compile it.
run env GOOS=js GOARCH=wasm go build -o /dev/null ./wasm/cmd

if [ "$ran" -eq 0 ]; then
  echo "No test ran, check the list in scripts/unit-tests.sh"
  exit 1
fi
if [ -n "$failed" ]; then
  echo "FAILED:$failed"
  exit 1
fi
echo "All checks passed, $ran packages tested"

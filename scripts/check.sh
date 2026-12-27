#!/usr/bin/env bash
# Runs the same checks as .github/workflows/ci.yml, so a push doesn't fail on CI.
# Usage: ./scripts/check.sh
set -euo pipefail

cd "$(dirname "$0")/.."

step() { printf '\n==> %s\n' "$1"; }

step "Verify dependencies"
go mod verify

step "Check formatting"
unformatted=$(gofmt -l .)
if [ -n "$unformatted" ]; then
	echo "These files need gofmt (run: gofmt -w .):"
	echo "$unformatted"
	exit 1
fi

step "Vet"
go vet ./...

step "Build"
go build ./...

step "Test (with the race detector)"
go test -race -count=1 -timeout 10m ./...

printf '\nAll checks passed.\n'

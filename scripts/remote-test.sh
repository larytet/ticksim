#!/usr/bin/env bash
# Build static test binaries here, copy the tree and the binaries to the test host, and run them there (ENV-2).
# Go is not needed on the host. The host is not in the repository: set TICKSIM_HOST (user@host) and, if datafeedfs is
# not in ~/datafeedfs there, TICKSIM_DFS_DIR, in the environment or in an untracked .ticksim.local next to the Makefile.
#
# Usage: scripts/remote-test.sh [test binary flags]
#   scripts/remote-test.sh                                  # all tests
#   scripts/remote-test.sh -test.run 'TestBOOK'             # some tests
#   scripts/remote-test.sh -test.run '^$' -test.bench .     # benchmarks only
set -euo pipefail
cd "$(dirname "$0")/.."
if [ -f .ticksim.local ]; then . ./.ticksim.local; fi
HOST=${TICKSIM_HOST:?set TICKSIM_HOST=user@host, in the environment or in .ticksim.local}
DIR=${TICKSIM_REMOTE_DIR:-ticksim-run}
DFS_DIR=${TICKSIM_DFS_DIR:-}

rm -rf bin/tests && mkdir -p bin/tests
: > bin/tests/list
for p in $(go list ./...); do
  rel=${p#github.com/larytet/ticksim}; rel=${rel#/}; [ -z "$rel" ] && rel=.
  name=$(echo "$rel" | tr / _)
  CGO_ENABLED=0 go test -c -o "bin/tests/$name.test" "./$rel"
  # packages without tests produce no binary
  if [ -f "bin/tests/$name.test" ]; then echo "$rel $name" >> bin/tests/list; fi
done
CGO_ENABLED=0 go build -o bin/ticksim ./cmd/ticksim

rsync -az --delete --exclude .git --exclude .ticksim.local ./ "$HOST:$DIR/"

flags=$(printf '%q ' "$@")
ssh -o BatchMode=yes "$HOST" bash -s <<EOF
set -u
if [ -n "$DFS_DIR" ]; then export TICKSIM_DFS_DIR="$DFS_DIR"; fi
cd "\$HOME/$DIR"
rc=0
while read -r rel name; do
  echo "=== package \$rel"
  ( cd "\$rel" && "\$HOME/$DIR/bin/tests/\$name.test" -test.v -test.count=1 $flags ) || rc=1
done < bin/tests/list
exit \$rc
EOF

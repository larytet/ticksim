#!/bin/sh
# End-to-end test, happy path (CI-3), and the single-core performance floor (CI-5).
set -eu
DAY=2019-06-04
SYM=AAPL

echo "== integrity of the sample"
ticksim integrity --data /data --pull never "$DAY" "$SYM" | tee /tmp/report
grep -q "^integrity $SYM $DAY: usable" /tmp/report

echo "== single-core performance"
ticksim integrity --data /data --pull never --timing "$DAY" "$SYM" 2>/tmp/timing >/dev/null
cat /tmp/timing
rate=$(sed -n 's/.*: \([0-9]*\) events\/s.*/\1/p' /tmp/timing)
floor=${TICKSIM_PERF_FLOOR:-$(grep -v '^#' /e2e/perf_floor | head -1)}
if [ -z "$rate" ] || [ "$rate" -lt "$floor" ]; then
  echo "FAIL: ${rate:-no} events/s, floor $floor events/s"
  exit 1
fi
echo "PASS: $rate events/s, floor $floor events/s"

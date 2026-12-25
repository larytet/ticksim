#!/bin/sh
# End-to-end test, happy path (CI-3), and the single-core performance floor (CI-5).
# DATA is the sample tree (default /data, as mounted by docker-compose.yml); TMP a scratch directory.
set -eu
DAY=2019-06-04
SYM=AAPL
DATA=${DATA:-/data}
TMP=${TMP:-/tmp}
OUT=$TMP/ticksim-e2e
rm -rf "$OUT"

echo "== integrity of the sample (step 1)"
ticksim integrity --data "$DATA" --pull never "$DAY" "$SYM" | tee "$TMP/report"
grep -q "^integrity $SYM $DAY: usable" "$TMP/report"

echo "== shadow tests (step 3, VAL-2, VAL-3)"
ticksim shadow --data "$DATA" --pull never --fraction 1 "$DAY" "$SYM" | tee "$TMP/shadow"
grep -q "back  (VAL-2): 0 unexplained mismatches" "$TMP/shadow"
grep -q "front (VAL-3): 0 unexplained mismatches" "$TMP/shadow"

echo "== replay gate (step 3, VAL-7): runs and gives a verdict"
ticksim gate --data "$DATA" --pull never --fraction 1 "$DAY" "$SYM" | tee "$TMP/gate"
grep -Eq "^gate $SYM/$DAY .*the gate (passes|FAILS)" "$TMP/gate"

echo "== taking orders (step 4)"
ticksim run take "$DAY" "$SYM" --data "$DATA" --pull never --param every=200,size=100 | tee "$TMP/take"
taken=$(sed -n 's/^ *taken shares *\([0-9]*\) .*/\1/p' "$TMP/take" | head -1)
if [ -z "$taken" ] || [ "$taken" -le 0 ]; then echo "FAIL: no shares taken"; exit 1; fi

echo "== strategy run with the range of outcomes (step 5)"
ticksim run join "$DAY" "$SYM" --data "$DATA" --pull never --param size=100 --out "$OUT" | tee "$TMP/join"
grep -q "pessimistic *point *optimistic" "$TMP/join"
for f in fills orders summary; do
  test -s "$OUT/join/$DAY/$f.parquet" || { echo "FAIL: no $f.parquet"; exit 1; }
done

echo "== single-core performance"
ticksim integrity --data "$DATA" --pull never --timing "$DAY" "$SYM" 2>"$TMP/timing" >/dev/null
cat "$TMP/timing"
rate=$(sed -n 's/.*: \([0-9]*\) events\/s.*/\1/p' "$TMP/timing")
floor=${TICKSIM_PERF_FLOOR:-$(grep -v '^#' "${PERF_FLOOR_FILE:-/e2e/perf_floor}" | head -1)}
if [ -z "$rate" ] || [ "$rate" -lt "$floor" ]; then
  echo "FAIL: ${rate:-no} events/s, floor $floor events/s"
  exit 1
fi
echo "PASS: $rate events/s, floor $floor events/s"

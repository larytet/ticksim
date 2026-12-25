# ticksim: test plan

Every requirement in `docs/requirements.md` is covered by at least one test below. Each test has an id, a level, and
the place where it runs:

- **unit**: hand-written inputs, runs anywhere (`go test ./...`), no datafeedfs needed.
- **sample**: small fixed parquet files committed under `testdata/`, runs anywhere.
- **host**: real data from the datafeedfs cache on the test host, run by `make remote-test`. It is skipped, not
  failed, when its symbol and day are not cached, and it never triggers a pull (ENV-3).
- **bench**: `go test -bench` on the host, compared with the PERF targets.

The test names are Go test functions; the ids appear in their names (`TestDATA4_PullBatchesOneDay`, ...).

## How to run

```
make test            # unit + sample tests, locally
make remote-test     # build static test binaries, copy them to the host, run unit + sample + host tests there
make remote-bench    # the benchmarks on the host
make e2e             # the CI end-to-end test in Docker Compose
```

## D. Data access (step 1)

| id | level | checks | covers |
|---|---|---|---|
| TEST-D-1 | unit | Detecting cached files on a fake mount: size > 0 is cached, size 0 is missing, a missing directory is missing. No file is opened (checked with a recording filesystem). | DATA-3, DATA-5 |
| TEST-D-2 | unit | Pull planning: missing (symbol, day) pairs are grouped into one `prefetch --kind stream` call per day with all of that day's symbols, sorted. A fake `datafeedfs-go` script records its arguments. | DATA-4 |
| TEST-D-3 | unit | Pull modes: `block` waits for the fake prefetch and then reads; `async` exits with status 3 and lists what is pending; `never` fails and lists the missing files. | DATA-4 |
| TEST-D-4 | unit | A failed pass (non-zero exit, or `failed` in a fake `/.status`) is an error that names the day and the log. No retry. | DATA-4 |
| TEST-D-5 | sample | An empty table (a symbol without trading that day) reads as an empty, valid day. | DATA-4 |
| TEST-D-6 | unit | Settings: flags override the environment, which overrides the defaults; `--feed` builds the per-feed path. | DATA-6 |
| TEST-D-7 | sample | `--data DIR` reads the local layout; a missing file there is an error, never a pull. | DATA-7 |
| TEST-D-8 | host | On the host, `ticksim days` and `ticksim symbols` list without opening any file: the datafeedfs `/.status` shows no new pass before and after. | DATA-5 |

## E. Adapter (step 1)

| id | level | checks | covers |
|---|---|---|---|
| TEST-E-1 | unit | Each stream event letter maps to the right kind, side and size (table in EVT-2), including `U` with both ids and `P`/`Q` with ref 0. | EVT-1, EVT-2 |
| TEST-E-2 | unit | Price conversion: 123.4567 becomes 1234567; 0.0001 becomes 1; a price that is off-grid by more than 1e-6 is an error; NaN is allowed only where the price is not used. | EVT-3 |
| TEST-E-6 | unit | TRADE_HIDDEN gets side None whatever the row says; the passive side is inferred at or through the bid and the ask, and is unknown strictly inside the spread. | EVT-7 |
| TEST-E-7 | host | On each reference day: the P rows' side column is constant (the reason for EVT-7), and the share of hidden prints at, through and inside the touch is reported. | EVT-7 |
| TEST-E-3 | unit | A decreasing `(ts, seq)` is an error; gaps in `seq` are not. | EVT-5 |
| TEST-E-4 | sample | Read a committed sample parquet (written in the datafeedfs schema by a test helper) and compare it with the expected event list. | DATA-2, EVT-1 |
| TEST-E-5 | host | For each reference day, every row converts without an error, and the counts by kind equal a count made directly on the parquet columns. | DATA-2, EVT-2 |

## B. Book and integrity (step 1)

| id | level | checks | covers |
|---|---|---|---|
| TEST-B-1 | unit | FIFO: three adds at one price, one execute on the first, then the queue order and sizes. Same nanosecond, different seq: seq order. | BOOK-1, BOOK-2 |
| TEST-B-2 | unit | REDUCE keeps priority; REPLACE (even a size-down at the same price) goes to the back; CANCEL removes; EXEC to zero removes; an emptied level disappears and the best price moves. | BOOK-2, EVT-6 |
| TEST-B-3 | unit | TRADE_HIDDEN and CROSS leave the book unchanged. | BOOK-2 |
| TEST-B-4 | unit | Integrity: events on unknown orders, negative sizes, side mismatch, and a crossed book are each counted, and the book is not repaired; crossed time is summed in ns. | BOOK-3, BOOK-4 |
| TEST-B-5 | host | Cross-check: at every `Q` and `T` row of the datafeedfs `tick` file for the reference day (if cached), the rebuilt best bid, ask and sizes equal the tick row joined on `seq`. Target: zero mismatches. | BOOK-2, BOOK-6 |
| TEST-B-6 | unit | Usable day: a pass log with seq gaps, or unknown executions above 0.01%, marks the day unusable. | BOOK-5 |
| TEST-B-7 | host | `ticksim integrity` on every reference day: a usable day, and unknown-order events listed (expected near zero, because datafeedfs tracks orders from the start of the pcap). | BOOK-4, BOOK-5 |
| TEST-B-8 | unit | Snapshot of the top N levels and of the queue of one level. | BOOK-6 |
| TEST-B-9 | unit | Shares by kind and the hidden share; zero-size adds counted. | BOOK-4 |

## M. Empirical tables (step 2)

| id | level | checks | covers |
|---|---|---|---|
| TEST-M-0 | unit | Replace chains: ADD, two REPLACEs and a fill form one chain with one fate and three links; per-chain and per-link fill counts differ as expected. | EMP-1a |
| TEST-M-1 | unit | On a hand-written day with known fates (filled after 2 ms, partly filled, cancelled, live at the close): the fate, time to first and full fill, rank and shares ahead at arrival are exact. | EMP-1 |
| TEST-M-2 | unit | Fill probability within the horizons, on a constructed set: the buckets and counts are exact. | EMP-2 |
| TEST-M-3 | unit | Midpoint first-print time, markouts at each horizon, and maker income on constructed data. | EMP-3, EMP-4, EMP-5 |
| TEST-M-4 | unit | Arrival race counts after a new level forms. | EMP-6 |
| TEST-M-6 | unit | Kaplan-Meier: on a constructed set with cancels, the estimate and its Greenwood interval equal values computed by hand, and differ from the naive share. | EMP-8 |
| TEST-M-7 | unit | State at arrival: each position class, rank, shares ahead, spread, midpoint flag and imbalance on hand-written books. | EMP-9 |
| TEST-M-8 | unit | `--min-rest L`: orders cancelled or filled before L leave the curve; the conditional probability equals the hand computation. | EMP-10 |
| TEST-M-9 | unit | Reactions: joins, step-ahead and opposite-touch times after a new inside order. | EMP-11 |
| TEST-M-10 | unit | Hidden prints at the midpoint and inside the spread per minute. | EMP-12 |
| TEST-M-11 | unit | Escaped fills: a ghost after a cancel is filled when executions at its price use up the shares ahead of it, or by a trade-through; not by a quote move, nor by a hidden print; not after 100 ms; the delay buckets and markouts are exact. | EMP-14 |
| TEST-M-12 | unit | Late entry at L: an order filled before L is not in the risk set; one cancelled before L is not counted as unfilled; the curve equals the hand computation. | EMP-10 |
| TEST-M-13 | unit + host | Out-of-sample matching: the seeded split is stable and even; on the host the share of test orders whose bucket passes is reported per horizon with the gate verdict (reported, not asserted: the gate is a finding). | EMP-15 |
| TEST-M-14 | unit | Prior days: `ticksim curves` for day D reads only days before D within the window, and the excluded days list; pooled curves equal the curves of the concatenated per-order tables. | EMP-17 |
| TEST-M-15 | host | Midday updating: prior-days against prior-days plus same-day-so-far prediction error, per day (step 2b, needs several cached days). | EMP-18 |
| TEST-M-5 | host | `ticksim empirical` on the reference days: tables are written; sanity bounds (probabilities in [0,1] and rising with the horizon, fills do not exceed executed volume). | EMP-1..7 |

## O. Overlay (steps 3 and 4)

| id | level | checks | covers |
|---|---|---|---|
| TEST-O-1 | unit | Latency: the strategy sees the book through m; an order lands at ts(m) + t_decide + t_order and a cancel at ts(m) + t_decide + t_cancel, after all events up to that time; arrival-cost counts. | OVL-1, OVL-2, STR-1 |
| TEST-O-2 | unit | Queue within one nanosecond: we go behind a same-ts order with a lower seq. | OVL-3, VAL-1 |
| TEST-O-3 | unit | Shares ahead fall by exactly the cancel, reduce or execution of an order ahead; orders added later are behind. | OVL-3 |
| TEST-O-4 | unit | Rule 1: an execution against an order ahead is not a fill. | OVL-4 |
| TEST-O-5 | unit | Rule 3: a trade through fills us first, up to its size. | OVL-4, VAL-1 |
| TEST-O-6 | unit | Rule 5: the quote moves to or through our price without a print: no fill. | OVL-4, VAL-1 |
| TEST-O-7 | unit | Rule 6: a hidden execution does not fill us and is counted as traded past us. | OVL-4, VAL-1 |
| TEST-O-8 | unit | Rule 7: a partial fill keeps its place for the remainder. | OVL-4, VAL-1 |
| TEST-O-9 | unit | Cancel race: an execution before `ts + t_cancel` fills us and is counted. | OVL-6, VAL-1 |
| TEST-O-10 | unit | Alone at a new price, and a recorded order reaching that price first takes the front. | OVL-3, VAL-1 |
| TEST-O-11 | unit | Replace loses priority for our order too. | EVT-6, VAL-1 |
| TEST-O-12 | unit | Rule 2: an execution against an order behind us fills us first; the recorded order keeps the rest. | OVL-4 |
| TEST-O-13 | unit | Rule 4: alone inside, a marketable order at the old touch fills us first. | OVL-4 |
| TEST-O-14 | unit | Taking orders (step 4): consume level by level, never more than displayed, up to a limit, the rest cancelled; what was taken stays hidden until the next event at that level, or for a fixed time with `RecoverAfter`. | OVL-5 |
| TEST-O-16 | unit | Rule 8 (off by default): a hidden print at our price while we are displayed fills us only when switched on, tagged 8, reported apart. | OVL-4 |
| TEST-O-17 | unit | Sweeps: a trade-through across three levels at one timestamp fills us once, not once per level; executions at different timestamps are separate sweeps. | OVL-8 |
| TEST-O-15 | unit | With rules 2 and 4 off, rule 2 fills disappear and rule 4 fills become rule 3 (a trade through is certain); nothing else changes. | OVL-7 |
| TEST-O-18 | unit | An EXEC_PRICE printed at a better price than displayed counts at the printed price: no rule 2 at the displayed price, rule 3 at and through the printed one; the same case as EXEC fills by rules 2 and 3. The shadow tests leave out real orders executed this way. | OVL-4 |

## V. Validation (steps 3 to 5)

| id | level | checks | covers |
|---|---|---|---|
| TEST-V-1 | host | Back shadow on a seeded 10% sample of real orders per reference day: mismatches reported, split into those explained by executions out of queue order at the clone's price and the rest; the rest must be 0. | VAL-2 |
| TEST-V-2 | host | Front shadow on the same sample: no clone fills later or smaller than its real order, except where explained as in TEST-V-1. | VAL-3 |
| TEST-V-3 | host | Calibration (step 5): clone fill probability and time to fill against the empirical tables, binomial test at 99%, by bucket. | VAL-4 |
| TEST-V-4 | unit + host | Conservation (step 4): no recorded execution fills our orders more than once; displaced shares reported by rule; with rules 2 and 4 off they displace nothing. Host: a probe strategy (posts, cancels after 2 s, taking orders) over a full AAPL day, both rule settings. | VAL-5 |
| TEST-V-5 | sample | Determinism: run twice and compare the output files byte for byte. | VAL-6, C-3 |
| TEST-V-7 | unit + host | Matched estimate against queue replay by bucket (step 3): the gate for the analog model. The unit test runs it end to end on a synthetic day; on the host (AAPL) the verdict is reported, not asserted. | VAL-7 |
| TEST-V-6 | sample | Shadow tests on the committed sample, so CI covers them without the host. | VAL-2, VAL-3 |

## S. Strategy and outputs (step 5)

| id | level | checks | covers |
|---|---|---|---|
| TEST-S-1 | unit | The strategy is called after each event with the book through it, never later. | STR-1 |
| TEST-S-7 | unit | Positions are marked and flattened at the 16:00 touch, not at an after-hours stub quote; a day without regular hours falls back to its last valid touch. | OUT-1 |
| TEST-S-2 | unit | Multi-symbol merge order by `(ts, seq)`; netted inventory; an order on Y decided on X's event lands at X's time plus latency, not Y's last event's. | STR-2 |
| TEST-S-3 | sample | Output tables have their columns, and the totals restricted to rules 1 and 3 are present. | OUT-1 |
| TEST-S-4 | sample | Each stress flag changes what it should change and nothing else. | OUT-2 |
| TEST-S-6 | sample | Ranges: pessimistic <= point <= optimistic fills on the sample; analog draws are seeded and reproducible. | OUT-4, OVL-9 |
| TEST-S-5 | host | `ticksim run` with the example strategy over the reference days, including the latency curve. | OUT-1, OUT-3 |

## R. Market reaction (step 6)

| id | level | checks | covers |
|---|---|---|---|
| TEST-R-1 | unit | Triggers on a hand-written day: each kind (join, new inside price, behind, level emptied, sweep) is found once, with its state and size relative to the queue. | REACT-1 |
| TEST-R-2 | unit | Responses per window at the trigger's price, at both touches and over the book are exact on a hand-written day; an event exactly at the window end is inside it. | REACT-2 |
| TEST-R-3 | unit | Excess: with planted extra adds after every trigger, the excess equals the planted amount; with activity independent of the triggers (a burst before and after), the excess is zero within its interval while the raw response is not. | REACT-3 |
| TEST-R-3a | unit | A common outside cause: a planted move of the reference symbol causes both the trigger and the response; with the driver in the matching state the excess is zero within its interval, without it it is not. | REACT-3 |
| TEST-R-3b | unit | Mechanical orders: same-size adds at fixed intervals are detected as such and their reaction is reported apart; random-time adds are not. | REACT-3a |
| TEST-R-4b | unit | Pooling: a symbol below 50,000 events a day is fitted with its class over the window, and the pool is named in the output. | REACT-4 |
| TEST-R-4 | unit | Hawkes fit on events simulated from known parameters (seeded): the branching ratios are recovered within 10%. | REACT-4 |
| TEST-R-5 | host | Reaction tables on AAPL and A for the reference day: written, intervals reported, the out-of-sample verdict printed when prior days are cached (reported, not asserted: the gate is a finding). | REACT-5, REACT-7 |
| TEST-R-6 | unit | Reactive variant (only if built): synthetic events are seeded and reproducible, tagged, kept out of the recorded fills, and with a zero reaction the variant equals the point variant. | REACT-6 |

## P. Performance (every step)

| id | level | checks | covers |
|---|---|---|---|
| TEST-P-1 | bench | Parquet to events, events per second, on the largest cached reference file. | PERF-1 |
| TEST-P-2 | bench | Book rebuild with integrity, events per second. | PERF-2 |
| TEST-P-3 | bench | Overlay run with the example strategy, events per second (step 3 on). | PERF-3 |
| TEST-P-4 | host | Peak memory (`/usr/bin/time -v`) for the largest reference day. | PERF-4 |
| TEST-P-5 | host | `ticksim integrity` on all reference (symbol, day) pairs in parallel: wall time against 1 core times the number of pairs. | PERF-5 |
| TEST-P-6 | bench | Decoding one stream file with 1 worker and with all cores: the speed-up is reported; the events are identical. | PERF-5, C-3 |

## C. Continuous integration (step 1a)

| id | level | checks | covers |
|---|---|---|---|
| TEST-C-1 | unit | `ticksim sample` from the start of a hand-written day has no snapshot and exactly the first messages; from a later start: the snapshot holds exactly the orders live at the window start, with their remaining sizes and original (ts, seq); the window holds exactly the messages inside it; the result rebuilds to the same book as the full day at the window end. | CI-4 |
| TEST-C-2 | e2e | In Docker Compose, `ticksim integrity --data /data --pull never 2019-06-04 AAPL` exits 0 and reports the day usable. | CI-2, CI-3 |
| TEST-C-5 | e2e | Steps 3 to 5 on the sample: `shadow` reports 0 unexplained mismatches; `gate` prints a verdict; `run take` takes shares; `run join` prints the three variants and writes fills, orders and summary. | CI-3 |
| TEST-C-3 | e2e | On one CPU, `--timing` events per second are at or above `e2e/perf_floor`. | CI-5 |
| TEST-C-4 | ci | The workflow runs the unit tests and the e2e job on every push, with LFS checkout. | CI-1 |

## Reference data

`testdata/reference_days.txt` lists the (day, symbols) pairs used by the host tests. The first is 2026-12-21:
A, AAPL, NVDA, SPY, pulled once with
`datafeedfs-go prefetch --kind stream config.toml 2026-12-21 AAPL SPY NVDA A`.
Before a new day is added to the list, it is pulled explicitly (`ticksim pull`).

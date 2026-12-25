# ticksim: system requirements

This document turns the design in `README.md` into testable requirements. Each requirement has an id (`DATA-3`,
`BOOK-2`, ...). `docs/testplan.md` names the tests that cover each one. Where this document and the README differ,
this document wins. The README describes the intent; this document describes what is built.

## 1. Goals and constraints

- **G-1** Answer, for an order of ours placed into a recorded order-level book at a given latency: was it filled,
  when, at what price, under which fill rule, and at what cost.
- **G-2** Make the two classic replay errors impossible to commit silently: a fill without a print, and jumping the
  queue ahead of orders already resting at our price.
- **G-3** Validate the fill model against what real orders in the data experienced (shadow tests, calibration).
- **C-1 Language.** The whole system is written in Go (1.26 or newer, as required by parquet-go v0.32). No Python, no cgo in the core. One static
  binary, `ticksim`, plus the Go packages for use as a library.
- **C-2 Speed.** See section 9. Speed is a requirement, not a later step. The README's step 6 ("a fast core in C or
  Rust") is dropped: the core is fast Go from the start.
- **C-3 Determinism.** The same inputs and parameters give byte-identical output (no map iteration order, no
  wall-clock time, no unseeded random numbers in any output).

## 2. Data source: datafeedfs

ticksim does not read pcap files or exchange feeds. Its only input is **datafeedfs**, the FUSE filesystem that
serves exchange data parsed from pcap captures (by default `~/datafeedfs`, mounted at `~/datafeedfs/mnt`;
Nasdaq TotalView-ITCH, one pcap per day).

- **DATA-1 Source kind.** ticksim reads the `stream` kind: every order message of the day for one symbol
  (`/stream/SYMBOL/DAY.parquet`). The `tick` and `orderbook` kinds are used only by tests that cross-check the
  rebuilt book (TEST-B-5).
- **DATA-2 Format.** ticksim reads the **parquet** files directly with `github.com/parquet-go/parquet-go` (the same
  library datafeedfs writes them with). It never reads the `.csv` renderings: they are several times larger,
  slower to parse, and rendered on demand. The stream row schema is:
  `timestamp int64 ns (UTC), event string, seq uint64, ref uint64, new_ref uint64, side string, price float64,
  shares int32`.
- **DATA-3 The cache is assumed to exist.** ticksim assumes a running datafeedfs with its cache directory
  (`[cache] dir` in the datafeedfs `config.toml`). A symbol and day whose `stream` file is in that cache is read
  from there, at disk speed.
- **DATA-4 A missing symbol triggers a pull in datafeedfs.** If the `stream` file of a requested symbol and day is
  not in the cache, ticksim triggers its extraction in datafeedfs. It does not try to build the data any other way.
  - Detecting a miss is free: `stat` of the file in the mount shows size 0 when it is not cached, and `stat` never
    starts an extraction (only `open` does).
  - ticksim gathers **all** missing symbols of one day before triggering, and asks for them in **one** pass:
    `datafeedfs-go prefetch --kind stream CONFIG DAY SYM1 SYM2 ...`. A pass over a day costs the same for one symbol
    or a thousand (one to two hours for a full Nasdaq day), so one pass per day, never one per symbol.
  - Different days may be pulled in parallel, up to the datafeedfs `max_parallel` setting.
  - Pull mode is a flag: `--pull=block` (the default: wait for the pass, report progress from the datafeedfs
    `/.status` file and the prefetch log), `--pull=async` (start the pass, report which symbols and days are
    pending, exit with status 3), `--pull=never` (fail with a list of the missing files).
  - A failed pass (listed under `failed` in `/.status`, or a non-zero prefetch exit) is an error that names the
    day and the datafeedfs log file. ticksim never retries a failed pass on its own.
  - A pulled day that holds an empty table for the symbol (the symbol did not trade that day) is a valid,
    empty day, not an error.
- **DATA-5 No accidental pulls.** No ticksim command, and no test, opens a file in the mount without first
  checking that it is cached or that a pull is intended. Listing days or symbols uses directory listings and
  `stat` only. (Opening a file that is not cached starts a full pass over the pcap.)
- **DATA-6 Configuration.** The datafeedfs mount point, its `config.toml` and the `datafeedfs-go` binary are
  ticksim settings (flags and the environment variables `TICKSIM_DFS_MOUNT`, `TICKSIM_DFS_CONFIG`,
  `TICKSIM_DFS_BIN`). `TICKSIM_DFS_DIR` sets the datafeedfs directory they default under (default `~/datafeedfs`). A feed name (`--feed`) selects a
  per-venue tree (`/FEED/stream/...`) when datafeedfs is configured with several feeds.
- **DATA-8 Printable flag (needed from datafeedfs).** ITCH marks each execution-with-price (`C`) as printable or
  not; a non-printable execution is reported again in a later print, typically the cross, so counting it as volume
  double counts. The datafeedfs stream schema does not carry the flag yet. Until it does, volume figures that add
  EXEC_PRICE and CROSS shares say that they may double count, and ticksim never sums them into one number without
  that note. When datafeedfs adds the flag, the adapter puts it in `flags` (bit 0 printable) and volume figures
  leave non-printable executions out.
- **DATA-7 Local files.** Any directory with the same `stream/SYMBOL/DAY.parquet` layout can be used instead of the
  mount (`--data DIR`). No pull is possible there; a missing file is an error. Small fixed samples for CI are kept
  in this form under `testdata/` (section 10).

## 3. Normalized events (the adapter)

The datafeedfs adapter turns each stream row into one normalized event. The core never sees feed columns.

- **EVT-1 Event record.** `ts int64` ns, `seq uint64`, `kind`, `order_id uint64`, `new_order_id uint64`,
  `side int8` (+1 bid, -1 ask, 0 none), `price int64` (ten-thousandths of a dollar), `size int32`, `flags uint32`.
  Records are fixed-size structs held in a slice, with no per-event allocation.
- **EVT-2 Mapping** from the stream `event` column:

  | stream | normalized | size means |
  |---|---|---|
  | `A` add | ADD | shares added |
  | `E` execute at the order's price | EXEC | shares executed |
  | `C` execute at another price | EXEC_PRICE (price = execution price) | shares executed |
  | `X` partial cancel | REDUCE | shares removed |
  | `D` delete | CANCEL | shares remaining before the delete |
  | `U` replace | REPLACE (`order_id` old, `new_order_id` new, new price and size) | new size |
  | `P` non-displayed trade | TRADE_HIDDEN, side None (EVT-7) | shares traded |
  | `Q` cross | CROSS | shares crossed |

  HALT and RESUME are not in the stream kind. They are absent in version 1, and this absence is stated in every
  integrity report (section 4).
- **EVT-3 Prices are integers.** Prices are converted as `round(price * 10000)` into an int64. A price that is not
  within 1e-6 of a whole ten-thousandth is an adapter error. NaN prices are allowed only on events that do not use
  a price (EXEC, REDUCE, CANCEL take the price of the order they act on) and on a CROSS of 0 shares (a cross that
  matched nothing, for example the Nasdaq cross of a symbol listed elsewhere).
- **EVT-4 Side.** `B` gives +1, `S` gives -1, except on TRADE_HIDDEN (EVT-7). For events that act on an existing order (E, C, X, D, U), the side and
  price of the order in the book are authoritative. If the row's side disagrees with the book, that is counted
  in the integrity report.
- **EVT-5 Order.** Events keep file order. Within one file, `(ts, seq)` must not decrease; a decrease is an adapter
  error. `seq` is the MoldUDP64 sequence number of the whole feed, so per symbol it has natural gaps (other
  symbols' messages). Those gaps are **not** data loss (see BOOK-5).
- **EVT-7 Hidden trades have no side.** Nasdaq has sent a constant in the buy/sell indicator of non-displayed trades
  since 2014 (every P row of every day checked says B), so the adapter sets the side of TRADE_HIDDEN to None. Where
  a use needs the passive side, it is inferred from the price against the displayed book just before the trade:
  at or below the best bid, the passive order was a hidden bid; at or above the best ask, a hidden ask; strictly
  inside the spread, unknown (reported as such, never guessed). On the days checked, 91 to 98% of hidden prints
  were strictly inside the spread (mostly midpoint), so the side is known for few of them.
- **EVT-6 Replace** loses queue priority: the new order goes to the back of its level, even for a size-down at the
  same price. ITCH has no size-down-only replace; a REDUCE (`X`) keeps priority.

## 4. Book rebuild and integrity report

- **BOOK-1 Book.** Per side, price levels are FIFO queues of orders. Each order keeps its id, side, price,
  remaining size and arrival key `(ts, seq)`. Lookup by id is O(1); best bid and ask are O(1) to read; adding or
  removing a level is O(log L) in the number of levels at most.
- **BOOK-2 Applied message by message.** Every event changes the book exactly as the feed says. ADD appends to the
  back of its level. EXEC and EXEC_PRICE reduce the order and remove it at zero. REDUCE reduces; CANCEL removes;
  REPLACE removes the old order and adds the new one at the back. TRADE_HIDDEN and CROSS do not touch the
  displayed book.
- **BOOK-3 Crossed and locked book.** After each event outside a cross, best bid < best ask. A violation is recorded
  (count and total crossed time in ns) and **never** repaired.
- **BOOK-4 Integrity report**, per symbol and day: events and shares by kind, with the share of hidden executions
  in all executed shares (14% to 40% on the days checked); ADD or REPLACE of size 0; events on unknown orders (by kind); sizes that
  would go negative; side mismatches (EVT-4); crossed and locked time; orders still live at the end of the day;
  first and last timestamp; the datafeedfs pass result for that day (`seq_gap_messages`, `duplicates` from the
  extraction log, when the log is reachable); and whether HALT/RESUME were available (always "no" in version 1).
- **BOOK-4a What datafeedfs already filters.** The datafeedfs decoder (`itch_tob --events`) keeps its own book and
  emits E, C, X, D and U rows only for orders it knows, with the side and price of that order, and clamps X to
  the remaining size. Events on unknown orders and negative sizes are therefore dropped upstream: ticksim counts
  them anyway, as a check of the adapter and of the decoder, and expects zero. The signal of lost data is the
  pass log (`seq_gap_messages`, `duplicates`), which is why it decides BOOK-5. Orders resting before the pcap
  starts are invisible to both; the integrity report gives the first timestamp so that a late start shows.
- **BOOK-5 Usable day.** A day is unusable if the datafeedfs pass reported sequence gaps or duplicates for that day,
  or if more than 0.01% of the events reference unknown orders. Executions on unknown orders are the critical
  measure, because they hide fills. An unusable day is reported and skipped by every later stage, never silently
  used.
- **BOOK-6 Snapshot.** At any event, the book can give the top N levels (price, total size, order count) and the
  queue of one level. This is used for the cross-check against the datafeedfs `tick` and `orderbook` files.

## 5. Empirical tables: the fate of real orders

- **EMP-1a Replace chains.** Replaces outnumber adds on liquid names (AAPL 2026-12-14: 1.63 M replaces against
  1.50 M adds). A replace is the same participant re-queuing, so the unit of the empirical tables is the **chain**:
  an ADD and every REPLACE that follows from it, ending with the last order's fill or cancel. Each chain has one
  fate. Each link (a new price or size, a new place in the queue) is also kept, so that fill probabilities can be
  given both per chain and per queue position, and tables say which they use. Without this, the tables would be
  dominated by quote flicker.
- **EMP-1** For each real displayed order (an ADD, and each link of its replace chain, EMP-1a): symbol, time of day, side, price
  relative to the touch and to the midpoint in ticks, size, shares ahead at arrival, queue rank at arrival,
  whether it formed a new price level, spread in ticks, and its fate (filled, partly filled, cancelled, live at
  the end), with time to first fill and time to full fill.
- **EMP-2** Per symbol and state bucket (side, position relative to the touch: at, one tick inside, midpoint;
  queue rank bucket): fill probability within 100 µs, 1 ms, 10 ms, 100 ms, 1 s, 10 s and 60 s.
- **EMP-3** Time from posting at the midpoint to the first print at or through the midpoint.
- **EMP-4** Markout of filled orders against the midpoint at 100 µs, 1 ms, 100 ms, 1 s, 10 s, 60 s and at the
  close.
- **EMP-5** Realized income of real makers: spread captured plus rebate less markout, by queue rank and symbol.
- **EMP-6** Arrival race: after a new price level forms, shares that join it within 5, 10, 20, 50, 100 µs and 1 ms.
- **EMP-7** Output as parquet (one table per kind) plus a short text summary. The tables are the reference for
  calibration (VAL-4).

## 6. The overlay: our orders

Recorded events are never changed. Our orders live in an overlay over the rebuilt book.

- **OVL-1 Latency, one definition.** Three parameters in ns: `t_decide`, `t_order`, `t_cancel`. The strategy is
  called after event `m` and sees the book through `m` (every event up to and including `m`, nothing later). An
  order it sends lands at `ts(m) + t_decide + t_order`; a cancel takes effect at `ts(m) + t_decide + t_cancel`.
  Every recorded event with a timestamp at or before that moment is applied first. There is no "book as of
  ts - t_decide": the time the decision takes is added after `m`, never subtracted before it.
- **OVL-2 Arrival cost.** For each of our orders: shares added at our price and shares executed at our price
  between the trigger and our arrival.
- **OVL-3 Queue position.** On joining an existing price, we go behind every order resting there at our arrival,
  including orders in the same nanosecond with a lower `seq`. Each order ahead of us is tracked by id. Its cancel,
  reduce or execution reduces the shares ahead by exactly that amount. There are no proportional or
  probabilistic rules for visible orders. Orders added after us are behind us. At a new price inside the spread we
  are first, unless a recorded order reached that price before our arrival.
- **OVL-4 Fill rules**, each fill tagged with its rule number:
  1. An execution at our price against an order ahead of us reduces the shares ahead. It is not a fill.
  2. An execution at our price against an order behind us fills us first, up to its size. The recorded order keeps
     the rest.
  3. An execution at a worse price than ours on our side (a trade through) fills us first, up to its size.
  4. When we are alone at an inside price, a marketable order that executed at the old touch or worse fills us
     first.
  5. A quote that moves to or through our price without an execution is never a fill.
  6. Hidden (TRADE_HIDDEN) and cross executions never fill us. They are counted as "traded past us", and
     reported by where they printed (at our price, inside it, elsewhere; EVT-7).
  7. Partial fills are tracked, and the remainder keeps its place.
  8. A hidden execution at our price while we are displayed there would have reached us first, because displayed
     orders have priority over hidden ones at the same price. It fills us, up to its size. **Off by default**,
     tagged with its own rule number and always reported apart; a run states whether it was on.
- **OVL-8 Sweeps.** Fill rules 2, 3, 4 and 8 need the incoming (aggressor) order, which the feed does not give:
  there is no match number. Consecutive executions (EXEC, EXEC_PRICE, TRADE_HIDDEN) with the same timestamp, on the
  same passive side where it is known, are grouped into one **sweep**, taken to be one incoming order. Each share of
  a sweep can fill us at most once, whatever rule would apply, so a trade-through over several levels is not
  counted again at each level. The sweep's size, levels and worst price are kept with every fill it produced.
- **OVL-5 Taking orders.** Our marketable order consumes displayed size at its arrival, level by level, never more
  than is displayed. The consumed size is hidden from the overlay book until the next recorded event at that
  level (default recovery rule; other rules are configurable).
- **OVL-6 Cancel race.** A cancel takes effect at `ts + t_cancel`. An execution that reaches us earlier fills us.
  "Cancel sent, filled anyway" is counted.
- **OVL-7 Rules 2 and 4 can be switched off.** Both are on by default, and every result is reported with and
  without them. Rule 8 is off by default (OVL-4).

## 7. Validation: the pass mark

The simulator is not used for results until all of these pass (testplan, section V):

- **VAL-1** Unit tests on hand-written sequences: queue order within one nanosecond, cancel race, partial fill,
  alone at a new price, trade through, replace losing priority, hidden execution not filling, quote move without
  a print not filling.
- **VAL-2 Back shadow.** A clone of a real order, one sequence number behind it, zero latency: filled if and only
  if executions at that price continued past the real order, and never before the real order is fully executed.
  The target mismatch rate is zero.
- **VAL-3 Front shadow.** A clone one sequence number ahead: its first fill is no later than the real order's
  first fill, and its filled size is no smaller, up to the executed volume.
- **VAL-4 Calibration.** Simulated fill probability and time to fill of clones, by queue rank and state, match the
  empirical tables within sampling error (two-sided binomial test, 99%).
- **VAL-5 Conservation.** Our fills plus recorded fills never exceed the recorded executed volume at that price and
  time, except under rules 2 and 4. For those, the displaced amount is reported.
- **VAL-6 Determinism.** Two runs give byte-identical output files.

## 8. Strategy interface and outputs

- **STR-1** A strategy is a Go interface:
  `OnEvent(book BookView, ev *Event, me *Account)`, called after each event `m` with the book through `m`. Its
  actions take effect with the delays of OVL-1.
  `Account` offers `Post`, `Cancel`, `Replace`, `Take`, `OpenOrders`, `Inventory`.
- **STR-2** Multi-symbol runs merge the streams of several symbols of one day by `(ts, seq)`. Inventory can be
  netted across a group of symbols.
- **OUT-1** `fills`, `orders`, `summary`, `latency_curve`, `daily` as described in the README, written as parquet
  and a text summary. Every summary also shows totals restricted to fill rules 1 and 3.
- **OUT-2** Stress flags: fees doubled, rebate zero, queue ahead doubled, rule 3 fills only, a rival behind us
  after a delay, a rival taking our place a share of the time, signals shifted by 1 s and 1 min.
- **OUT-3** A command-line tool: `ticksim days|symbols|pull|integrity|empirical|shadow|run`. `run` takes a
  strategy that is registered in Go code by name.

## 9. Performance

All figures are for one core of the test host (8 cores, 31 GB) with the data in the datafeedfs
cache:

- **PERF-1** Reading the stream parquet into normalized events: at least 6 million events per second with all
  cores, 4 million on one (columnar decode with the typed page readers of parquet-go). The first target, 20 million,
  was not reached through parquet-go (step 1 measured 6.5 to 7.9 million on a shared host; zstd and the page
  decoding dominate). If reading becomes the limit, the next step is a cache of decoded events next to the
  datafeedfs cache, read without decoding.
- **PERF-2** Book rebuild with the integrity report: at least 10 million events per second.
- **PERF-3** Overlay simulation with a simple strategy: at least 5 million events per second.
- **PERF-4** Memory: the events of one symbol and day stay in memory (32 bytes each, so 100 M events is 3.2 GB).
  The book uses memory in proportion to the live orders, not to the events.
- **PERF-5 Use the cores.** ticksim uses every core where the work allows it, by default `GOMAXPROCS` workers
  (`-j N` limits them). The replay of one book is sequential (each event depends on the state before it), so the
  parallelism is around it:
  - independent (symbol, day) pairs run in parallel, one worker each (integrity, empirical tables, runs);
  - decoding one stream file runs one goroutine per parquet row group, each writing into its own part of the
    event slice, so reading a day is not bound to one core;
  - the runs of a latency curve, of the stress settings and of a parameter sweep are independent replays of
    the same events and run in parallel, sharing the read-only event slice (decoded once, never copied);
  - shadow and calibration samples are split into chunks, each chunk replayed by its own worker;
  - multi-symbol runs (STR-2) are one sequential replay; their inputs are still decoded in parallel.
  Output is assembled in a fixed order after the workers finish, so parallelism never changes it (C-3).
  `TEST-P-5` measures the speed-up on the host.
- **PERF-6** Benchmarks (`go test -bench`) for PERF-1 to PERF-3 run on the test host in every step and are
  reported in the commit message of the step that changes them.

## 10. Test environment

- **ENV-1** Unit tests and tests on the fixed samples in `testdata/` run anywhere with `go test ./...`, without
  datafeedfs.
- **ENV-2** Tests on real data, benchmarks and validation run on the test host
  against the datafeedfs cache there. The host and its datafeedfs directory are not in the repository: they are
  set in `TICKSIM_HOST` and `TICKSIM_DFS_DIR`, or in an untracked `.ticksim.local` file read by the script. `make remote-test` builds the test
  binaries locally (static, `CGO_ENABLED=0`), copies them to the host, and runs them there. Go is not needed on
  the host.
- **ENV-3** Real-data tests skip with a clear message, and do not trigger a pull, when their symbol and day are not
  cached (DATA-5). Tests run on cached days only; pulls are explicit (`ticksim pull`).
- **ENV-4** The reference days for the real-data tests are listed in `testdata/reference_days.txt`. The first
  entry is 2026-12-21, with A, AAPL, NVDA and SPY (a thin name, two liquid names and an ETF).

## 10a. Continuous integration: end-to-end test

- **CI-1 Where.** Every push to GitHub runs a GitHub Actions workflow (`.github/workflows/ci.yml`) with two jobs:
  the unit and sample tests (`go vet`, `go test ./...`) and the end-to-end test.
- **CI-2 The e2e test runs in Docker Compose.** `docker compose -f e2e/docker-compose.yml up --build
  --exit-code-from e2e` builds the ticksim image (`Dockerfile`, a static binary) and runs `e2e/run.sh` in a
  container against the sample, with no datafeedfs and no network access to the test host. The job passes if and
  only if the container exits with 0. The same command runs locally (`make e2e`).
- **CI-3 Happy path only.** The e2e test checks that the sample reads, the book rebuilds and the integrity report
  says "usable", through the `ticksim` command line (`--data`, `--pull never`). Failure cases are left to the
  unit tests.
- **CI-4 The sample is one second of real data after the opening bell.** `testdata/e2e/stream/AAPL/2019-06-04.parquet`
  holds the real Nasdaq TotalView-ITCH messages for AAPL on 2019-06-04 from 09:30:00 New York time for one second
  (the window may be 100 ms to a few seconds), in the datafeedfs stream schema. It starts with a snapshot of the
  whole book at 09:30:00, built by replaying the day from its first message: one ADD row per resting order, with
  its remaining size and its original timestamp and sequence number, so queue order is kept and no message of the
  window refers to an unknown order. It is cut from the datafeedfs cache by
  `ticksim sample --at 09:30:00 --ms 1000` and stored in Git LFS (`.gitattributes`); the workflow checks out LFS
  files.
- **CI-5 One quick performance check.** The e2e container is limited to one CPU (`cpus: 1`, `GOMAXPROCS=1`).
  `ticksim integrity --timing` repeats the read and the rebuild of the sample for at least two seconds and prints
  events per second on stderr (never on stdout, so the report stays deterministic, C-3). The check fails only on a
  dramatic drop: below the floor in `e2e/perf_floor`, set at about a third of the single-core speed measured on the
  GitHub runner when the floor was last set (`TICKSIM_PERF_FLOOR` overrides it for a local run on a busy machine). It is a guard against regressions such as an accidental quadratic path, not a benchmark;
  the benchmarks are PERF-6.

## 11. Out of scope for version 1

Other venues and routing; hidden and midpoint liquidity that is not visible; auctions (crosses are counted, not
simulated); halts (not in the stream kind); the reaction of other participants beyond the stress settings. The
README's "Known limits" section describes how to bound each of these.

## 12. Build steps

Each step ends with all its tests passing, a commit and a push.

| step | content | requirements |
|---|---|---|
| 0 | specs, Go module, Makefile, remote test runner | C-1, ENV-1, ENV-2 |
| 1 | datafeedfs access with cache check and pull, adapter, book rebuild, integrity report, `ticksim integrity` | DATA-*, EVT-*, BOOK-*, PERF-1, PERF-2 |
| 2 | empirical tables, `ticksim empirical` | EMP-* |
| 3 | overlay with latency, queue tracking, fill rules 1, 3, 5, 6, 7, cancel race; unit and shadow tests | OVL-1..4, OVL-6, VAL-1..3, VAL-6 |
| 4 | fill rules 2 and 4, conservation report, taking orders | OVL-4, OVL-5, OVL-7, VAL-5 |
| 5 | strategy interface, multi-symbol merge, reports, stress settings, calibration | STR-*, OUT-*, VAL-4, PERF-3 |
| 1a | CI: `ticksim sample`, the LFS sample, Dockerfile, compose e2e test, single-core performance floor, workflow | CI-* |

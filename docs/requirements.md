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
- **EMP-8 Fill curves are survival estimates.** Most real orders are cancelled before they could be filled. A cancel
  (or a replace, for a link; or the end of the day) does not mean "not filled": it stops the clock. Time to first
  fill is estimated with the Kaplan-Meier estimator, a cancel being a censored observation, and the fill
  probability within each horizon is `1 - S(h)` with a 95% confidence interval (Greenwood). The naive share of
  orders filled within the horizon is given next to it, never instead of it. Estimates rest on the number of orders
  still at risk at the horizon, which is reported. Censoring by a cancel is only unbiased if cancelling is unrelated
  to what happens next; for fast makers it is the opposite (they cancel because a bad fill is coming), so these
  curves are complemented by the escaped fills of EMP-14 and are never used alone for an order slower than the
  real ones.
- **EMP-9 State of an order at arrival** (the matching key of EMP-13 and of the analog model): side; position
  (alone at a new price inside the spread, alone at the touch, joining the touch, 1, 2 to 5 or 6 and more ticks
  behind it); whether it is at the midpoint; queue rank and shares ahead; spread in ticks; size; time of day
  (pre-open, first 15 minutes, day, last 15 minutes, after the close: never averaged into the day); touch imbalance (own side heavy, balanced, own
  side light); recent volatility (midpoint changes in the last second); and, when orders of several symbols are
  pooled, the symbol's hidden share of executed volume that day (15% to 45% on the days checked). Fill curves and markouts are given by
  position alone and by position crossed with each other feature, per chain and per link (EMP-1a).
- **EMP-10 Fast participants' cancels (selection bias).** Real orders that improve the spread mostly belong to fast
  participants who cancel when the market turns; their fills are less adverse than those of a slower order. Every
  curve can be computed for orders still resting after a minimum time `L` (`--min-rest`, typically our cancel
  latency), as **late entry**, not as a filter: every order joins the risk set at `L` if it is still resting then,
  and the curve gives the probability of a fill by `L + h` given that it was. Orders that ended before `L` are not
  thrown away: a fill before `L` is reported as such, and a cancel before `L` contributes its escaped fill
  (EMP-14) for a slower order. Markouts are reported by how long the order had rested before its fill.
- **EMP-11 Reaction to new inside orders.** After a real order forms a new price inside the spread: shares that join
  behind it (EMP-6), time until another order steps ahead of it (a better price on its side), and time until the
  opposite touch changes, within 5, 10, 20, 50, 100 microseconds and 1 ms. Our order is matched to real orders
  that met these reactions, so the reactions come with the match.
- **EMP-12 Hidden midpoint bound.** Hidden orders cannot be followed: only their executions are seen. Per symbol and
  day: hidden prints and shares at the midpoint and elsewhere inside the spread, per minute of regular hours. A
  midpoint order at the front of the hidden queue could be filled at most at this rate: an upper bound, never a
  fill model.
- **EMP-14 Escaped fills (what a cancel avoided).** After a real order is cancelled (or replaced away), its place is
  followed for up to 100 ms as a ghost: same side and price, with the shares that were ahead of it at the cancel.
  The ghost would have been filled when executions at its price on its side have used up the shares that were ahead
  of it, or when an execution on its side trades through its price; a quote that moves through it without an
  execution never fills it (rule 5), and hidden prints do not count (rule 6). Orders ahead that cancel after the
  ghost was created are not subtracted, so the escaped fills are, if anything, late and few: a conservative count.
  For cancel delays of 5, 10, 20, 50, 100 microseconds, 1, 10 and 100 ms, by position (EMP-9): the share of cancels
  that a cancel landing that much later would not have escaped, and the markout of those escaped fills at the
  standard horizons, reported next to the markout of the fills the real orders actually took. The difference is what
  latency is worth. These are replay facts, not a model.
- **EMP-15 Matching is checked out of sample (first gate).** Chains are split in two halves with a seeded hash of
  their id. Each test-half chain is matched (EMP-13) to the finest bucket whose training half holds at least 100
  orders at risk at 1 s. Per matched bucket and horizon, the Kaplan-Meier fill probability of the training half (the
  prediction) is compared with that of the test half of the same bucket (the outcome); a bucket passes when the
  difference is within 1.96 times the combined Greenwood standard error. The gate passes when, at every horizon,
  buckets holding at least 90% of the test orders pass (about 95% would by chance alone if matching were exact).
  The table (`matching.parquet`) gives level, key, sizes, both probabilities and the error. The analog model (OVL-9)
  is not built while this check fails. First result, AAPL 2026-12-21: 87-94% per horizon, so the gate fails narrowly.
  The likely reasons: orders of one day are not independent (bursts from one participant land in one bucket), which
  the Greenwood error ignores, and the coarse fallback mixes states. This is to be rechecked on prior-day windows
  (EMP-17) before the analog model is built.
- **EMP-17 Prior days only, rolling window.** Curves used to predict (the analog model, agents' research) are
  estimated from prior days only, never from the day being simulated (that would be look-ahead): by default the 20
  trading days before it, a rolling window so that drift over weeks (fees, tick size, competitors) is followed.
  Because survival curves cannot be added up, each day is written as per-order tables (state at arrival, fate,
  durations, escaped fill), and `ticksim curves` builds curves from the per-order tables of any window of days.
  Where a symbol is too thin, similar symbols can be pooled (same hidden-share and spread buckets), and the pool is
  reported. Regime days (news, earnings, index rebalance, halts) are where prior-day curves can be badly wrong;
  days can be excluded from a window by a list.
- **EMP-18 Is midday updating worth it (measured, not assumed).** For each day, the error in predicting that day's
  outcomes of the prior-days curve is compared with that of a curve that also uses the same day up to the minute of
  each order. If the same-day-so-far curve predicts clearly better, fill conditions persist within a day (a finding
  for live quoting); if not, prior days plus state is the design. It needs several cached days (step 2b).
- **EMP-16 For agents.** Fill curves, markouts and escaped fills are written as parquet per symbol and day under the
  output directory (`DIR/SYMBOL/DAY/*.parquet`), readable on their own before the overlay exists.
- **EMP-13 Matching for the analog model.** For a given state, the real orders matched are those of the finest
  bucket of EMP-9 that holds at least a minimum number of orders still at risk at the horizon (default 100); with
  fewer, the match falls back to a coarser bucket (dropping volatility, then imbalance, then time of day, size and
  spread), and the bucket used is reported with every estimate.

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
     first. This is a trade through our price, so it is certain: with rule 4 switched off it still fills, tagged as
     rule 3; rule 4 only names the case so that it can be counted apart.
  5. A quote that moves to or through our price without an execution is never a fill.
  6. Hidden (TRADE_HIDDEN) and cross executions never fill us. They are counted as "traded past us", and
     reported by where they printed (at our price, inside it, elsewhere; EVT-7).
  7. Partial fills are tracked, and the remainder keeps its place.
  An execution printed at another price than the executed order's displayed one (EXEC_PRICE, ITCH C). On the
  reference day nearly every C is in regular hours and printed at a better price than displayed (AAPL 754 of 770,
  NVDA 4,122 of 4,133): an order that rested at the printed price without displaying it there. Such a C counts at
  its printed price: our orders through it fill by rule 3 (or 4), ours displayed at it fill by rule 3 too (displayed
  orders had priority over the undisplayed price, so this is as certain as a trade through), and ours at the
  displayed price are not reached (no rule 2; an executed order ahead of us still leaves the queue). A C printed at a
  worse price (a few rows, mostly in the closing cross) counts at its displayed price. The shadow tests do not
  compare the clones of a real order that executed this way: they sit at its displayed price, where it never was.
  (A first attempt treated every C at its displayed price; its fills at that price were the over-fills a review
  reported.)
  8. A hidden execution at our price while we are displayed there would have reached us first, because displayed
     orders have priority over hidden ones at the same price. It fills us, up to its size. **Off by default**,
     tagged with its own rule number and always reported apart; a run states whether it was on.
- **OVL-9 Analog fill model, where there is no real order to follow.** When our order is alone at a new price, or is
  a hidden midpoint order, no recorded order is in our place and the queue replay cannot decide. The analog model
  takes the fill hazard of the real orders matched to our order's state (EMP-13, with EMP-10 at our cancel
  latency) and gives our order a fill probability curve over time, with its confidence band, instead of a yes or
  no. A run draws fills from these curves with a seeded random generator, many times (`--draws`, default 1000),
  and reports the distribution of the result. Each analog fill is tagged as such and reported apart. For hidden
  midpoint orders the curve is the EMP-12 upper bound and is labelled so.
- **OVL-8 Sweeps.** Fill rules 2, 3, 4 and 8 need the incoming (aggressor) order, which the feed does not give:
  there is no match number. Consecutive executions (EXEC, EXEC_PRICE, TRADE_HIDDEN) with the same timestamp, on the
  same passive side where it is known, are grouped into one **sweep**, taken to be one incoming order. Each share of
  a sweep can fill us at most once, whatever rule would apply, so a trade-through over several levels is not
  counted again at each level. The sweep's size, levels and worst price are kept with every fill it produced.
- **OVL-5 Taking orders.** Our marketable order consumes displayed size at its arrival, level by level, never more
  than is displayed. The consumed size is hidden from the overlay book until the next recorded event at that
  level (default recovery rule; other rules are configurable).
  As built: `Take(side, size, limit)` is immediate or cancel: it lands with the order latency, takes displayed size
  best price first, never beyond `limit` (0: none), and what it cannot take at once is cancelled. Taking fills are
  tagged rule 0. Recovery: at the next recorded event at that level (default), or after a fixed time
  (`RecoverAfter`). A `Post` at a marketable price is rejected: a strategy takes with `Take`. Our own resting
  orders are never taken, and shares we took are not subtracted from the queue ahead of our resting orders on that
  side (a known simplification).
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
  The target mismatch rate is zero for mismatches not explained by the data (below).
  **Executions out of queue order.** The recorded data does not always follow price-time priority: on 2026-12-21,
  1.3% of AAPL's executions, 1.5% of SPY's and 3.4% of NVDA's hit an order with displayed orders ahead of it at its
  price. They are concentrated after the open (09:30-09:40) and in the last ten minutes. The orders skipped arrived
  earlier (never in the same nanosecond) and mostly execute later; a replace at the same price with fewer shares
  keeps its place in about a third to a half of cases, but such replaces are too few to explain the rest. The cause
  is not settled (candidate exchange rules: self-match prevention, order types with execution conditions). Each
  such execution is counted, and a shadow mismatch is reported as explained when one happened at the clone's price
  while the clone was live. First result (10% of real orders, the four reference symbols): 0 unexplained
  mismatches; explained ones are 0.01-0.2% of back clones and 0.6-3.9% of front clones that should have filled.
  The overlay keeps strict queue order: around the open and the close it can be wrong in both directions for an
  order deep in the queue.
- **VAL-3 Front shadow.** A clone one sequence number ahead: its first fill is no later than the real order's
  first fill, and its filled size is no smaller, up to the executed volume.
- **VAL-4 Calibration.** Simulated fill probability and time to fill of clones, by queue rank and state, match the
  empirical tables within sampling error (two-sided binomial test, 99%).
- **VAL-5 Conservation.** Our fills plus recorded fills never exceed the recorded executed volume at that price and
  time, except under rules 2 and 4. For those, the displaced amount is reported.
  As built: each share of a recorded execution fills our orders at most once (checked per execution), and the shares
  our passive fills took from recorded orders are reported by rule. Rule 3 displaces too: the price traded through
  ours went to recorded orders at worse prices, which would have come after us. First result (probe strategy on AAPL
  2026-12-21: 1,652 orders, 694 of them taking): 0 violations in 1,045 executions; displaced 11,140 shares by rule 2,
  13,899 by rule 3, 341 by rule 4. With rules 2 and 4 off, 19,197 shares fill by rule 3 (orders rest longer).
- **VAL-6 Determinism.** Two runs give byte-identical output files (with the same seed for analog draws).
- **VAL-7 Analog against replay.** On orders where a real order is in our place, the analog model (OVL-9) is run as
  well as the queue replay, and their fill probabilities and times are compared by bucket. The analog model is
  used where replay is impossible only to the extent that it agrees with replay where both are possible; the
  disagreement is reported. This is the second gate: it runs in step 3, as soon as the queue replay exists, and the
  analog model (OVL-9) is built only if it passes.
  As built (`ticksim gate`): our order is a clone half a sequence number behind a sampled real order of the test
  half (EMP-15's split; every link, the ADD and each replace), cancelled at once when that real order is cancelled
  or replaced, otherwise left to the replay. The analog side is the Kaplan-Meier curve of the training half's links
  in the matched bucket (EMP-13) of the real order's state. Per bucket and horizon they are compared as in EMP-15,
  with the same 90% gate. First result, AAPL 2026-12-21, 20% of the test half's links (245,158): the gate fails,
  79-90% per horizon. Replay is lower than the analog curves up to 1 s for new inside and touch-joining orders
  (the clone is one place behind its real order, so it fills only after that order is fully executed), and higher
  at 10 s and 60 s. The analog model is not built while this fails; the next things to check are the state of the
  clone itself (one rank behind) as the matching key, and pooled prior days (EMP-17).
- **VAL-8 Live check (outside the code).** The only ground truth for what recorded data cannot contain is a small
  number of real orders (a few hundred over a few weeks) placed on purpose and compared with the simulation of the
  same orders. ticksim can replay given order times and prices for this comparison (`run` with a list of orders).

## 8. Strategy interface and outputs

- **STR-1** A strategy is a Go interface:
  `OnEvent(book BookView, ev *Event, me *Account)`, called after each event `m` with the book through `m`. Its
  actions take effect with the delays of OVL-1.
  `Account` offers `Post`, `Cancel`, `Replace`, `Take`, `OpenOrders`, `Inventory`.
  **Decoupling (as built).** The simulator (packages `book`, `overlay`, `dfs`, `empirical`) knows nothing of
  strategies. Package `strategy` is only what a strategy sees: a read-only `Book` view, the event, an `Account`,
  fills (optional `OnFill`), parameters and a registry by name; it does not import the simulator. Package `run` is
  the only place where the two meet: one account per symbol backed by an overlay simulation, the accounting, the
  outputs, and engines (variants) stepping through one merged stream in parallel. Example strategies live in
  package `strategies`; a strategy kept elsewhere registers itself the same way.
- **STR-2** Multi-symbol runs merge the streams of several symbols of one day by `(ts, seq)`. Inventory can be
  netted across a group of symbols. One clock for the run: before each event, every symbol's clock moves to that
  event's time (applying its actions due before it), so that an action on symbol Y decided on symbol X's event is
  timed from X's event, never from Y's last one (which would be look-ahead for pair and driver rules).
- **OUT-1** `fills`, `orders`, `summary`, `latency_curve`, `daily` as described in the README, written as parquet
  and a text summary. Every summary also shows totals restricted to fill rules 1 and 3.
- **OUT-4 Always a range.** Every result is given three times: pessimistic (fills by rules 1 and 3 only: the price
  traded through ours), point (all switched-on rules, with the analog model where replay cannot decide) and
  optimistic (any touch of our price fills us). A strategy that wins only in the optimistic case is reported as
  such. The analog results are a distribution (OVL-9).
  As built: three engines over one merged stream, each with its own strategy instance (fills change what a
  strategy does next, so each bound is its own run). Pessimistic: rules 2, 4 and 8 off (taking fills count: they
  are certain). Optimistic: every rule plus rule 9 ("touch": every execution at our price whatever is ahead, a
  hidden print at it, and an opposite quote reaching it fill us). The text summary says in which variants the net
  is positive, and "wins only in the optimistic case" when that is so. The analog part waits for the gates.
- **OUT-2** Stress flags: fees doubled, rebate zero, queue ahead doubled, rule 3 fills only, a rival behind us
  after a delay, a rival taking our place a share of the time, signals shifted by 1 s and 1 min.
- **OUT-3** A command-line tool: `ticksim days|symbols|pull|integrity|empirical|shadow|run`. `run` takes a
  strategy that is registered in Go code by name.

## 8a. Market reaction to an order (step 6)

The recording cannot react to our order: a replay shows the book as if nobody saw us. Real participants do react to
a new order (joining it, cancelling ahead of it, stepping ahead, taking it, moving away), and activity at one price,
or in one stock, tends to bring more activity there. This step measures that reaction on real orders, and only if it
is material, lets the simulator apply it to our orders in the same market state.

- **REACT-1 Trigger events.** Every real event of one of these kinds is a trigger: a new order joining the touch, a
  new order forming a new price inside the spread, a new order behind the touch (1, 2 to 5, 6 and more ticks), a
  cancel or replace that empties a level, and a taking execution (a sweep, OVL-8). Each trigger has the state of
  EMP-9 at its time, and its size relative to the queue at its price.
- **REACT-2 Responses.** After each trigger, within 1 ms, 10 ms, 100 ms, 1 s and 10 s: adds, cancels and executed
  shares at the trigger's price, at the touch on each side, and over the whole book; the number of sweeps; the
  midpoint change in ticks; the spread; and whether the trigger's own order was joined, stepped ahead of, taken or
  left alone. The stock-level response (event rate over all levels) is reported apart from the response at the
  trigger's price.
- **REACT-3 Excess over matched controls (cause, not coincidence).** Orders arrive in bursts, so raw activity
  after a trigger overstates its effect. For each trigger, controls are moments of the same symbol and day in the
  same state bucket (EMP-9, matched as in EMP-13) with no trigger of that kind in the window before. The reaction is
  the response after triggers minus the response after controls, with a 95% confidence interval. Raw responses are
  reported next to it, never instead of it.
  **The state includes the driver.** A real order often appears because something moved elsewhere (the index
  future, the sector fund, the underlying of a leveraged fund), and what follows is a response to that move, not to
  the order. The matching state therefore includes the recent move of a reference symbol: SPY by default, or the
  name's own driver from a list (`--driver SYM:REF`), as its midpoint change in ticks over the last 100 ms and 1 s,
  bucketed. The reference symbol's stream is merged by `(ts, seq)` as in STR-2.
- **REACT-3a Selection of the triggers.** Real orders are placed by participants who chose their moment, mostly
  fast makers reacting to information; an order from a different rule may draw a different reaction. As a partial
  check, the reaction is also measured on orders that look mechanical: child orders of one size arriving at near
  fixed clock intervals (detected by the spacing of same-size, same-side adds from one price-time pattern), and
  attributed orders where the feed names the participant. If their reaction matches the rest within the intervals,
  selection matters little; if not, the reaction of mechanical orders is the one applied to ours (REACT-6), and the
  difference is reported.
- **REACT-4 Self-exciting model (a check on REACT-3).** A multivariate Hawkes process over the trigger and response
  event types, with exponential kernels, fitted per symbol and day by maximum likelihood. A thin name (a few
  thousand events a day) is too small for stable branching ratios: below 50,000 events a day, the fit pools the
  symbol's class (hidden-share and spread buckets, as in EMP-17) over the prior-day window, and the pool is
  reported, so that the cross-check does not disagree with REACT-3 from noise alone. Its branching ratios say
  how much of the activity is reaction to earlier events. Where REACT-3 and REACT-4 disagree in sign or by more than
  their intervals, the disagreement is reported.
- **REACT-5 Out of sample.** As for the fill curves (EMP-15, EMP-17), reactions fitted on prior days must predict
  the next day's responses to real triggers: per state bucket and window, within the confidence interval for at
  least 90% of triggers. This is the gate for REACT-6.
- **REACT-6 Reactive variant (only if REACT-5 passes and the excess is material).** A fourth variant next to the
  range of OUT-4: when our order lands, the simulator adds synthetic events drawn, with a seeded random generator,
  from the excess reaction in our order's state: orders joining behind or ahead of us, cancels at our price, extra
  takers, the opposite touch moving away. Synthetic events are tagged, are never mixed with recorded ones in the
  fills table, and the variant is reported as a model, like the analog fills (OVL-9). It replaces the rival stress
  settings of OUT-2 where it is built. Material: an excess at our price of at least 5% of the shares ahead of a
  typical order, or a midpoint move of at least 0.1 tick, within 1 s.
- **REACT-7 Outputs.** `ticksim reaction DAY SYMBOL...` writes `triggers.parquet` (one row per trigger: state,
  responses), `reaction.parquet` (excess by state bucket and window, with the interval and the control count) and
  `hawkes.parquet`, and prints a text summary. Expected from first principles: little measurable reaction to a
  small order joining a deep queue on a liquid name; a clear one to orders that form or empty a level, and on thin
  names.
- **REACT-8 Limits.** ITCH carries no participant ids (apart from the few attributed orders), so a reaction cannot
  be split by who reacts; only the aggregate is measured. The validation of REACT-6 is out of sample prediction
  (REACT-5) and, in the end, real orders (VAL-8): shadow tests cannot test it, because the recording never reacts to
  clones.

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
  First result (AAPL 2026-12-21, a strategy following the best bid, one engine): 2.7 million events per second,
  short of the target. Most of the time was the rebuild of the recorded book, where adding or removing a price level
  far from the touch shifted every better level in memory. The book now keeps each side on a price ladder: a window
  of 65,536 price steps (about $6.55) holding the best level and its neighbours in flat slots, and a map for levels
  worse than the window; nothing shifts, and the window moves only when the best price leaves it. Measured old and
  new back to back on the busy shared host: rebuild of AAPL 5.5M to 7.0-7.5M events/s (+30%), synthetic book
  7.6M to 9.5-12.3M, PERF-3 1.7M to 1.9-2.2M (+15-30%); the book's share of the PERF-3 run halved. Still short of
  5M: what remains is spread over the order index, the overlay (growing the slice of our orders) and the strategy.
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
  unit tests. From step 3 on it also runs, on the same sample: `shadow` (0 unexplained mismatches), `gate` (runs and
  gives a verdict), `run take` (shares are taken, step 4) and `run join` (three variants printed; fills, orders and
  summary tables written, step 5).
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
simulated); halts (not in the stream kind); the reaction of other participants beyond the stress settings, until
step 6 measures it (section 8a). The
README's "Known limits" section describes how to bound each of these.

## 12. Build steps

Each step ends with all its tests passing, a commit and a push.

| step | content | requirements |
|---|---|---|
| 0 | specs, Go module, Makefile, remote test runner | C-1, ENV-1, ENV-2 |
| 1 | datafeedfs access with cache check and pull, adapter, book rebuild, integrity report, `ticksim integrity` | DATA-*, EVT-*, BOOK-*, PERF-1, PERF-2 |
| 2 | per-order tables of real orders (chains and links, state, fate, escaped fills, markouts), per-day survival curves, reactions, hidden bound, out-of-sample matching check, `ticksim empirical` | EMP-1..16 |
| 2b | curves from a rolling window of prior days, symbol pooling, the midday-updating comparison, `ticksim curves` | EMP-17, EMP-18 |
| 3 | overlay with latency, queue tracking, fill rules 1-8 (2, 4 and 8 switchable: the shadow tests need rule 2), sweeps, cancel race; unit and shadow tests; matched estimate against replay (the gate for the analog model) | OVL-1..4, OVL-6, OVL-8, VAL-1..3, VAL-6, VAL-7 |
| 4 | taking orders, conservation report, every result with and without rules 2 and 4 (`Pair`) | OVL-5, OVL-7, VAL-5 |
| 5 | strategy interface, multi-symbol merge, reports, stress settings, calibration, analog model and ranges | STR-*, OUT-*, OVL-9, VAL-4, VAL-7, PERF-3 |
| 5a | before step 6, because they decide whether the middle of the range is right: C rows at their printed price, positions marked at the 16:00 touch | OVL-4, OUT-1 |
| 6 | market reaction: trigger events, responses, excess over matched controls, Hawkes check, out-of-sample gate, `ticksim reaction`; then, only if the gate passes and the excess is material, the reactive variant | REACT-* |
| 1a | CI: `ticksim sample`, the LFS sample, Dockerfile, compose e2e test, single-core performance floor, workflow | CI-* |

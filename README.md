# ticksim

> Implementation: Go. Requirements in [docs/requirements.md](docs/requirements.md), tests in
> [docs/testplan.md](docs/testplan.md). Data comes from datafeedfs (order-level `stream` parquet files); a symbol
> missing from its cache triggers a pull there. Where the docs and this design differ, the docs win.

A market simulator that replays recorded exchange messages and answers one question honestly:
if my order had been in this book, at this latency, would it have been filled, when, and at what cost?

It exists because ad hoc replay engines are easy to get wrong. Two typical faults, each large enough to turn a losing
market-making rule into a "confirmed" winner:

- counting a fill when the opposite quote moves to our price but nothing trades;
- placing our order ahead of an order that was already resting at that price.

ticksim is built so that neither fault can happen silently, and so that its fill model is validated against what real
orders in the data actually experienced.

## Scope

- One venue per instance, order-level (market-by-order) data: add, cancel, replace or reduce, execute, trade.
- Nanosecond exchange timestamps and the feed sequence number. Message order inside one timestamp is preserved.
- Displayed limit orders only for our side (post, cancel, replace) plus marketable orders that take displayed size.
- Not in scope for version 1: other venues, routing, hidden and midpoint liquidity we cannot see, auctions, the reaction
  of other participants to our order. Each is listed under "Known limits" with the way to bound its effect.

## Inputs

A thin adapter turns any feed into one normalized event table per symbol and day. The core never sees feed-specific
columns.

| field | type | meaning |
|---|---|---|
| ts | int64 ns | exchange timestamp |
| seq | int64 | feed sequence number, strictly increasing per day |
| kind | enum | ADD, CANCEL, REDUCE, REPLACE, EXEC, EXEC_PRICE, TRADE_HIDDEN, CROSS, HALT, RESUME |
| order_id | int64 | exchange order reference, 0 when not applicable |
| new_order_id | int64 | for REPLACE |
| side | int8 | +1 bid, -1 ask |
| price | int64 | integer price in ten-thousandths of a dollar |
| size | int32 | shares added, removed or executed |
| flags | int32 | printable, odd lot, attributed, and so on |

Rules for the adapter:

- prices are integers, never floats;
- a REPLACE loses queue priority unless the feed says size-down only;
- an execution against a non-displayed order is TRADE_HIDDEN and never touches the displayed book;
- every day must pass the book integrity check below before it is usable.

## Core: the book

- Price levels are FIFO queues of orders. Each order keeps its remaining size and its arrival key `(ts, seq)`.
- The book is rebuilt message by message. After every message the best bid is below the best ask outside halts and
  crosses; a violation is recorded in the day's integrity report and never silently repaired.
- Integrity report per symbol and day: messages by kind, executions that reference unknown orders, negative sizes,
  crossed-book time, gaps in `seq`. A day with gaps is marked unusable.

## Core: our orders

We never change the recorded messages. Our orders live in an overlay on top of the recorded book.

### Latency

Three delays, each a parameter, each added to the exchange timestamp of the message that triggered the decision:

- `t_decide`: feed to decision (for example 5 or 20 microseconds);
- `t_order`: decision to our order being in the book;
- `t_cancel`: decision to our cancel taking effect.

An action triggered by message `m` takes effect at `ts(m) + delay`. Every recorded message with a timestamp at or
before that moment is applied first. The simulator reports, for every order, how many shares were added at our price
and how many executed between the trigger and our arrival, so the cost of being 5 against 20 microseconds late is a
number in the output and not an assumption.

### Queue position

- Joining an existing price: our order goes strictly behind every order resting at that price at our arrival time,
  including orders that arrived in the same nanosecond with a lower `seq`.
- Each order ahead of us is tracked by its id. When it is cancelled, reduced or executed, the shares ahead of us fall
  by exactly that amount. No proportional or probabilistic rule is used for orders we can see.
- Orders added after us are behind us.
- A new price inside the spread: we are first at that price, if and only if no recorded order reaches that price
  before our arrival time.

### Fills

Our displayed order is filled only by a recorded execution, under these rules:

1. An execution at our price against an order ahead of us reduces the shares ahead. It does not fill us.
2. An execution at our price against an order behind us means the incoming order would have reached us first. We are
   filled for up to that size, and the recorded order behind us keeps what is left.
3. An execution at a worse price than ours on our side (a trade through our price) fills us first, up to its size.
4. When we are alone at an inside price, any marketable order that executed at the old touch or worse fills us first.
5. A quote moving to or through our price without an execution is never a fill.
6. Hidden and midpoint executions never fill a displayed order. They are counted separately as "traded past us".
7. Partial fills are tracked; the remainder keeps its place.

Every fill is stored with the rule number that produced it. Results are always reported split by rule, because
rules 2 and 4 change the recorded history and carry the most model risk.

### Our marketable orders

A taking order consumes displayed size at the recorded prices at its arrival time, level by level, never more than is
displayed. The consumed size is removed from the overlay book only, with a configurable recovery rule (default: the
recorded book stands again after the next recorded message at that level).

### Cancels and races

A cancel takes effect at `ts + t_cancel`. An execution that reaches us before that moment fills us. The count of
"cancel sent, filled anyway" is a standard output.

## Empirical tables: what real orders experienced

Independent of any strategy, ticksim measures the fate of every real displayed order in the data. These tables answer
directly the questions a quoting strategy depends on, with no simulation assumptions at all.

For each real order: symbol, time of day, side, price relative to the touch and to the midpoint, size, shares ahead at
arrival, queue rank, whether it was alone at a new price, spread in ticks, and its fate: filled, partly filled or
cancelled, with time to first fill and time to full fill.

From these, per symbol and per state bucket:

- probability that an order at the bid or at the ask is filled within 100 microseconds, 1 ms, 10 ms, 100 ms, 1 s,
  10 s and 60 s, by queue rank at arrival;
- the same for an order one tick inside the spread and for an order at the midpoint where the tick allows it;
- how fast a midpoint order gets a fill: time from posting to the first print at or through the midpoint;
- markout of filled orders against the midpoint at 100 microseconds, 1 ms, 100 ms, 1 s, 10 s, 60 s and at the close;
- realized income of real makers: spread captured plus rebate less markout, by queue rank and by symbol;
- arrival race: after a new price level forms, shares that join in the first 5, 10, 20, 50, 100 microseconds and
  1 ms, which gives the queue rank a participant with a given latency would get.

These tables are also the reference the simulator is validated against.

## Validation: the pass mark

The simulator is not usable until all of these pass. They run in CI on a small fixed sample.

1. **Unit tests** on hand-written message sequences: queue order within one nanosecond, cancel race, partial fill,
   alone at a new price, trade through, replace losing priority, hidden execution not filling a displayed order,
   quote move without a print not filling.
2. **Shadow test.** For a large random sample of real orders, insert a clone of the same size one sequence number
   behind the real order with zero latency. The clone must be filled if and only if executions at that price
   continued past the real order, and never before the real order is fully executed. Report the mismatch rate; the
   target is zero.
3. **Front shadow.** Insert a clone one sequence number ahead of a real order. Its fill time must be no later than the
   real order's first fill, and its filled size no smaller, up to the executed volume.
4. **Calibration.** Simulated fill probability and time to fill of clones, by queue rank and state, must match the
   empirical tables of the real orders they shadow within sampling error.
5. **Conservation.** Shares we are filled plus shares the recorded orders are filled never exceed the recorded
   executed volume at that price and time, except under rules 2 and 4, where the displaced amount is reported.
6. **Determinism.** Same inputs and parameters give byte-identical output.

## Strategy interface

A strategy is a callback on events. It sees only what was public at `ts - t_decide`.

```python
import ticksim as ts

sim = ts.Simulator(latency=ts.Latency(decide_ns=5_000, order_ns=15_000, cancel_ns=15_000),
                   fees=ts.Fees(make_rebate=0.0018, take_fee=0.0030))
day = sim.load("SYMBOL", "2026-01-05")          # normalized events for one symbol and day

def on_event(book, event, me):
    if me.open_orders(side=ts.BID) == 0 and book.spread_ticks() >= 2:
        me.post(side=ts.BID, price=book.best_bid() + book.tick, size=100)
    if event.kind == ts.EXEC and me.inventory() > 0:
        me.post(side=ts.ASK, price=book.best_ask(), size=me.inventory())

result = sim.run(day, on_event)
print(result.fills.groupby("rule").shares.sum())   # fills split by the rule that produced them
print(result.summary())                            # pnl, fees, markouts, cancel races, shares ahead at arrival
```

Multi-symbol runs merge the event streams by `(ts, seq)` so that a quote in one symbol can depend on another, for
example selling X at its ask and buying a correlated Y at its bid, with inventory netted across the pair or the book.

## Outputs

- `fills`: time, symbol, side, price, size, rule, shares ahead at arrival, queue rank at arrival, delay from trigger.
- `orders`: every order we sent, its life and its end (filled, cancelled, lost the cancel race, expired).
- `summary`: per symbol and per day: fills, shares, gross spread captured, fees and rebates, markouts at the standard
  horizons, inventory path, end-of-day flatten cost, and the same totals restricted to fill rules 1 and 3 only.
- `latency_curve`: the run repeated at 5, 10, 20, 50, 100 microseconds and 1 ms with nothing else changed.
- `daily`: net profit per day and its annualized Sharpe, with the number of days stated next to it.

Standard stress settings, one flag each: fees doubled, rebate zero, queue ahead doubled, fills by rule 3 only, a rival
that joins behind us after a chosen delay, a rival that takes our place a chosen share of the time, signals shifted
by one second and by one minute.

## Known limits and how to bound them

- **One venue.** A price that is inside this venue's spread may lock or cross another venue, and flow we count on may
  be routed elsewhere. Bound: report results for quotes at this venue's touch only, and for symbols listed here.
- **Hidden liquidity.** Hidden orders at or inside our price trade before us at the same price on most venues only if
  they have price priority; at our price displayed has priority. Bound: report "traded past us" volume.
- **Others react to us.** Real participants may join, improve or cancel when our order appears. Bound: the rival
  stress settings above, calibrated from how fast real inside-spread orders were matched or bettered in the data.
- **Our own impact.** Fills under rules 2 and 4 remove volume from recorded orders, whose owners would then have acted
  differently. Bound: always report results with and without those fills.
- **Small samples.** Five days cannot distinguish a Sharpe of 5 from luck after thousands of tries. Search on scan
  days, then confirm once on days never read.

## Similar projects

Close matches found in December 2026, most similar first. None of them combines exact queue tracking from
market-by-order data with a pessimistic, point and optimistic range and shadow orders checked against the fate of
the real orders they follow.

| project | what it is | queue position and fills of our orders | latency |
|---|---|---|---|
| [hftbacktest](https://github.com/nkaz001/hftbacktest) (Rust, Python) | tick-level backtester on L2 and L3 feeds | exact FIFO with L3 data ([tutorial](https://hftbacktest.readthedocs.io/en/latest/tutorials/Level-3%20Backtesting.html)); probabilistic queue models with L2; partial or no partial fills | feed and order latency apart; order latency can be interpolated from measured real latencies |
| [ordersim](https://github.com/tradingexpert/ordersim) (C++, Python, alpha) | our orders on recorded Databento MBO, or on MBO rebuilt from L2 and trades | visible size ahead of us; conservative and optimistic fill policies | constant |
| [NautilusTrader](https://nautilustrader.io/docs/latest/concepts/backtesting/trade-execution/) (Rust, Python) | trading platform with a backtester | displayed size at our price on arrival, reduced by trades and deletes; one print cannot fill two of our orders; probabilistic [fill models](https://nautilustrader.io/docs/latest/concepts/backtesting/fill-models/) | constant, per action type |
| [Databento queue position example](https://databento.com/docs/examples/order-book/queue-position) (Python) | exact queue position from MBO, and an L2 estimate checked against it | a size increase or price change goes to the back | none |
| [flox](https://flox-foundation.github.io/flox/) (C++) | trading framework with a simulated executor | fills only when trades use up the queue ahead (top of book or every level) | configurable |
| [ABIDES](https://github.com/jpmorganchase/abides-jpmc-public) (Python) | agent-based exchange simulation, not replay | a full matching engine: other agents react to us | per message |
| [ahtik/itch](https://github.com/ahtik/itch) (C++) | ITCH 5.0 book rebuild | no orders of ours | none |

Related papers: Kaplan-Meier fill curves on AAPL with cancels as censored observations
([arXiv:2306.05479](https://arxiv.org/abs/2306.05479)); fill probability depends on the state of the book, and
curves estimated from real orders carry selection bias ([arXiv:2307.04863](https://arxiv.org/abs/2307.04863));
limit order fills cluster in adverse moves ([arXiv:2407.16527](https://arxiv.org/abs/2407.16527)).

## Layout

```
ticksim/
  cmd/ticksim/     the command-line tool
  dfs/             datafeedfs access: cache check, pull, stream parquet reader (the adapter)
  event/           normalized events
  book/            FIFO book rebuild and integrity report
  empirical/       fate of real orders, fill probability and markout tables
  overlay/         our orders, latency, queue tracking, fill rules
  strategy/        callback interface, multi-symbol merge
  report/          fills, orders, summary, latency curve, stress runs
  testdata/        small fixed samples and the list of reference days
  docs/            requirements and test plan
```

## Build order

See docs/requirements.md, section 12. The Python API sketch above is the intent; the interface built is the Go
interface in the requirements (STR-1). No separate fast core is needed: the core is Go from the start.

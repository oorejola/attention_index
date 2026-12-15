# Attention Index Pipeline

A small, working data system for a tradable index built from sources that update at
different speeds. It collects several inputs per artist, each on its own schedule,
computes an index, publishes a value every 15 minutes, and can reproduce any value it
has ever published.

![24 hours of real data: official, indicative and shadow values](docs/live.png)

The chart is 24 hours on real data from four free sources, run as separate collector
and publisher processes. It published 96 of 96 ticks per artist on time, with no process
restarts and zero replay mismatches in 4,896 values, through two YouTube outages and a
stream stall ([details](#a-24-hour-run-on-real-data)).

The design answers three questions:

- **How are sources on different schedules lined up in time?** One rule decides which
  data counts at each tick, and live publishing, backtests and replay all use it.
- **What happens when collection fails?** The last good value is carried with a flag,
  then publishing stops. A failure is never stored or published as zero.
- **How is a formula changed safely?** A formula is a config file plus a pure function.
  A candidate runs beside the live one on the same inputs before anything is switched.

**The default run uses synthetic, seeded data, and no test calls an external API.**
The live profile runs the same pipeline code on real sources.

## The problem

Each artist has three inputs, collected on different schedules:

| Input | Metric | Collected |
|---|---|---|
| YouTube (Y) | total views on matching videos published in the last 24 hours | hourly |
| Reddit (R) | matching posts created in the last 24 hours | every 15 minutes |
| Spotify (S) | follower count | daily |

    index = 100 * [0.5 * ln(1 + Y) + 0.3 * ln(1 + R) + 0.2 * ln(1 + S)]

The index is published every 15 minutes. Published values must be reproducible, anomalies
must be traceable to raw data, and collection failures must not corrupt the output.

## Quick start

Requires [uv](https://docs.astral.sh/uv/). Python 3.12 is installed automatically.

```bash
uv sync
uv run pytest                                   # 379 tests, about 90 seconds

# Seven simulated days, three artists, with injected failures. About 25 seconds.
uv run index run --fresh --days 7 --faults config/faults_demo.yaml \
    --shadow baseline_ema_v1 --shadow baseline_weights_v2

uv run index replay                             # recompute every published value
uv run index explain charli_xcx 2026-12-02T10:15:00Z   # trace one value to its inputs
uv run index runs                               # formulas, promotions and runs
uv run python3 -m scripts.make_charts           # regenerate the outage and formula charts

# The same pipeline as separate processes: two collectors and a publisher, on a clock
# running 600 times faster than real time. Six simulated hours in about 40 seconds.
uv run index --db out/up.db up --fresh --speed 600 --hours 6 --collectors 2 \
    --feed published_up
uv run index --db out/up.db status              # processes, leases, jobs, latest ticks
uv run python3 -m scripts.chaos_demo            # kill processes mid-run, check nothing is lost
```

`index replay` recomputes all 6,048 values from stored inputs and reports zero mismatches.

## Architecture

```mermaid
flowchart TD
    subgraph Collection
        direction LR
        P["Job planner<br/>one slot per source, artist, time"] --> J[("jobs<br/>unique per slot")]
        J --> W["Worker<br/>leases, retries, rate limits, breaker"]
        A["Polled sources<br/>one adapter each"] --> W
        S["Stream source<br/>live feed, written every 30 s"]
    end

    W --> R[("raw responses<br/>kept for investigation")]
    S --> R
    R --> O[("observations<br/>value, status, three timestamps")]

    subgraph Publication
        direction LR
        SN["As-of snapshot at T<br/>the only read path"] --> E["Tick engine<br/>status, value, lineage"]
        F[("Formula registry<br/>immutable versions")] --> E
    end

    O --> SN
    E --> V[("index_values + index_inputs<br/>append-only system of record")]
    V --> OF["Official feed<br/>every 15 minutes"]
    V --> IF["Indicative feed<br/>every minute, optional"]
    V -. "replay recomputes every value" .-> SN
```

Collection and publication meet only in the database: one writes observations, the
other reads them. All code takes time from an injected clock, so a simulated week,
failures included, runs in seconds on one event loop and is repeatable byte for byte.
In operation the same code runs as [separate processes](#running-as-separate-processes).

Storage is SQLite, for its transactions and unique constraints. The schema moves to
Postgres unchanged in shape.

[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) has a diagram per part and the format of
everything passed between them. [docs/system.png](docs/system.png) puts the whole system
on one page, with the file that implements each part.

## Three questions the design answers

### 1. How are sources on different schedules lined up in time?

Sources do not need to be collected at the same moment. What must be fixed is the rule for
which data counts at tick time `T`. Every observation carries three timestamps: when it
was due, the moment it describes, and when it became available. There is one rule:

> For each input, use the latest usable observation that describes a moment at or before
> `T` and became available strictly before `T`.

Live publishing, shadow runs, replay and backtests all read through this one function.
That matters most in backtests: a backtest that uses data which had not arrived yet looks
better than live trading ever could. Here a backtest over a past period returns the live
values exactly, and a test proves it.

The publisher never waits for a slow source. A late result is used at the next tick, and a
published value is never edited. A correction is a new revision that points at the
original.

### 2. What happens when collection fails or hits a rate limit?

![Reddit outage: naive pipeline against this one](docs/outage.png)

When a source goes down, a naive pipeline keeps publishing and the index falls about 150
points on a number that is wrong. This pipeline carries the last good value forward
with a flag, stops publishing when that value is too old to trust, and resumes when the
source returns. A failed collection is never stored as zero: the database rejects it.

Each source has its own token-bucket limiter and a daily quota that is saved to the
database and checked before every call, so a restart cannot overspend it. Failures are
handled by type:

| Failure | Response |
|---|---|
| Timeout or server error | exponential backoff with jitter, never past the next collection slot |
| Rate limited (429) | wait as told, pause that source only |
| Daily quota spent | stop until reset, no retries, alert |
| Bad request or bad credentials | fail at once, alert |
| Payload does not match the declared schema | keep the raw payload, mark `INVALID`, alert |
| Paging stopped early | mark `PARTIAL`; a partial count is never used as a total |
| Result cap reached | mark `TRUNCATED`; usable, flagged as a lower bound |
| Sudden zero after steady activity | fetch once more before believing it |
| Worker crash | the job lease expires and the job is picked up again |
| Repeated failures | a circuit breaker opens for that source; the others carry on |

When an input is missing at publish time, the last good value is used and the tick is
flagged `CARRIED`. Past a per-source age limit the tick is `HALTED` and no value is
published. The other inputs are never reweighted: that would change the formula, and the
index would move because a job failed, not because attention changed.

### 3. How are formula changes tested and tracked?

![Two formula versions on the same inputs](docs/formulas.png)

Changing the formula is a config file. A candidate runs in shadow (computed and stored
beside the live formula, not published) on exactly the same inputs, so the two can be
compared before anything is switched.

A formula is a pure function plus a config file. It cannot fetch data, read a clock or
write to storage.

```yaml
# formulas/baseline_weights_v2.yaml (abridged)
id: baseline_weights_v2
parent: baseline_v1
function: attention_index.formulas.WEIGHTED_LOG
params:
  scale: 100
  weights: {youtube_views: 0.5, reddit_posts: 0.2, spotify_followers: 0.3}
notes: Reddit is the cheapest input to move, so it counts for less.
```

- **New weights:** add a YAML file. No code changes.
- **New maths:** add one function and one YAML file. Collection and publishing do not change.
- **Versions are immutable.** Each has a hash of its function, code version and parameters.
  Registering an existing id with different content is refused.
- **Every value is traceable.** It records its formula version, its run, and the exact
  observation rows it used, which link to the raw responses.

```bash
uv run index diff baseline_v1 baseline_ema_v1            # what changed
uv run index backtest baseline_v1 baseline_ema_v1 --from 2026-12-01T00:00:00Z --to 2026-12-08T00:00:00Z
uv run index compare 4 5 --jump-at 2026-12-04T14:00:00Z
uv run index promote baseline_ema_v1 --effective-at 2026-12-08T00:00:00Z   # dry run
```

`register` and `promote` are dry runs unless `--live` is passed. A promotion takes
effect at a set time after the latest published tick, reports the step the index would
take at the switch, and never rewrites published values. A smoothed formula starts from the current unsmoothed value at
the switch.

Comparison of the two formulas in the chart above, for the same artist and data:

| Metric | `baseline_v1` | `baseline_ema_v1` |
|---|---|---|
| Tick-to-tick volatility | 1.57 | 0.27 |
| Largest single move | 11.2 | 0.7 |
| Time to reflect half of a real jump | 1.5 hours | 8 hours |
| Time to reflect 90% of it | 2.5 hours | 11 hours |

Smoothing cuts noise by a factor of six and makes the index several times slower. The
tooling exists so that trade-off is measured, not argued.

## Running as separate processes

In operation, collectors and the publisher are separate processes that share only the
database. A slow fetch cannot delay a tick, and one crash does not stop everything.

```mermaid
flowchart LR
    UP["index up<br/>supervisor"] -. "starts, restarts" .-> C1 & C2 & PB
    C1["collector-1"] & C2["collector-2"] -- "observations,<br/>heartbeat, watermark" --> DB[("database")]
    DB -- "observations,<br/>watermarks" --> PB["publisher-1"]
    PB -- "index values" --> DB
    PB --> FEED["feeds"]
```

More than one process creates four problems. Each has one mechanism.

| Problem | Mechanism |
|---|---|
| The publisher reads tick `T` just before a collector commits a row stamped before `T`. Replay would later disagree with what was published | **Watermark.** Rows are stamped when committed, and each collector keeps stating "nothing more before `W`". The publisher waits until every live collector is past `T`, or two seconds for one that is alive but busy |
| Two collectors want the same job, rate-limit budget or stream | **Guarded claims and leases.** A job claim names the status it expects, and the loser skips. Budgets are rows in the shared database. An expiring lease gives the stream one reader |
| Two publishers | **Leader lease.** Only the holder publishes; a standby takes over when the lease lapses. The database also refuses a second value for a tick |
| A process was down | **Catch-up.** A restarted publisher computes the ticks it missed, each from what was known at that tick's time. A dead collector's jobs are taken back; slots whose time has passed are recorded as gaps |

This was checked two ways:

- **Tests** start real processes on a clock running 600 times faster than real time,
  kill a collector and then the publisher with `SIGKILL`, and check that no tick is
  missing or repeated, the feed matches the database line for line, and every value
  replays exactly.
- **One hour on real data**, two collectors and one publisher, with the stream-holding
  collector and then the publisher killed mid-run: 4 official ticks (12 values) and
  180 one-minute indicative values, all OK, zero replay mismatches. Waiting for the watermark delayed each tick
  by less than a second.

What each local piece stands for in production:

| Here | In production |
|---|---|
| SQLite file | Postgres, stamping rows with its own clock, which also removes clock differences between machines |
| `leases` table | Advisory locks or a coordination service |
| Job claim by guarded update | `SELECT ... FOR UPDATE SKIP LOCKED` |
| Heartbeat and watermark rows | The same idea; watermarks are how stream processors decide a time window is complete |
| `index up` supervisor | A container orchestrator or systemd |
| JSONL feed file | A message log or WebSocket fan-out, fed from the database in the same order |
| `index collect --source youtube` | One deployment per source, scaled to its rate limit |

## Live data

The same pipeline runs on real data from four free sources that need no key. The live
profile is a second set of config files; no pipeline code differs.

```bash
uv run index --profile live probe            # fetch every source once, write nothing
uv run index --profile live live --once      # collect once, publish one tick
uv run index --profile live live --hours 2   # collect and publish on the real clock
uv run index --profile live replay           # recompute every published value
uv run index --profile live freshness        # how old inputs were at each tick
uv run index --profile stream live --hours 1 # same, with Bluesky read from its stream
```

What is free (checked 2026-12-12):

| Wanted | Free access | Used here |
|---|---|---|
| YouTube | Channel RSS: the latest 15 uploads with view and rating counts. No keyword search | Views summed over the official channel's latest uploads |
| Reddit | None without a login (403 and 429) | Bluesky posts in the last 24 hours stand in |
| Spotify followers | Removed from the API in February 2026 | Deezer fan count stands in |
| Wikipedia | Daily article views by people, about one day behind | Views on the latest complete day |

The live metrics are not the three inputs of the baseline formula, so live runs use their
own formula version, `formulas/live/live_v1.yaml`. Its weights are starting values, and
live index levels are not comparable to the simulated ones.
[docs/data_flow.png](docs/data_flow.png) shows what is collected, what is stored and
which metrics each formula uses.

**Swapping a source** is an edit to one block of `config/live/sources.yaml`: the `adapter`
line names the class to load. A new source is one adapter file (a `fetch` method and a
pure `metrics_from_payload` parser) plus one config block.

### A 24-hour run on real data

Two collectors and one publisher ran as separate processes for 24 hours (2026-12-14
00:22 UTC onwards), with Bluesky read from its stream and `live_ema_v1` in shadow.
Nothing was injected; the shaded spans in the chart at the top of this page are real
source failures.
[docs/live.gif](docs/live.gif) replays the day as an animation.

| | Result |
|---|---|
| Official ticks | 96 per artist, none missing, each published within a second of its time |
| Official values by status | 271 OK, 17 carried, 0 halted |
| Indicative values (unofficial, every minute) | 4,320: 4,027 OK, 293 carried |
| Collection jobs | 149 done, 10 failed (all YouTube) |
| Process restarts | 0 |
| Replay mismatches | 0 of 4,896 values |
| Input age at a tick (median) | Bluesky 6 s, YouTube 30 min, Deezer 11.5 h, Wikipedia 36 h |

```bash
uv run index --profile stream --db out/real_24h.db up --fresh --hours 24 \
    --collectors 2 --shadow live_ema_v1 --feed published_real_24h
uv run python3 -m scripts.check_run --db out/real_24h.db --feed published_real_24h \
    --config config/live --sources sources_stream.yaml
uv run python3 -m scripts.make_live_chart --db out/real_24h.db    # the chart at the top
```

`scripts/check_run.py` checks a finished or running database: every tick present once,
replay, feed files equal to the database, nothing collected twice, every input available
before its tick, and every official value recomputed from the raw payloads by code that
does not use the engine. All six passed, and the check fails on a tampered copy.

- **YouTube answered 503 in two spells.** Retries ran out and the circuit breaker
  opened. Fresh view counts were missing for 45 and 59 minutes, and 14 values over six
  ticks carried the last count with a flag. The breaker closed at the next successful
  fetch.
- **The Bluesky stream dropped its connection 15 times** and resumed each time from its
  last position with no tick affected. Once it stalled for about seven minutes. At the
  one official tick in that window the count was six minutes old, and the tick was
  carried for all three artists, not computed from a short count.
- **Most movement is Bluesky.** The 24-hour post count ranged from 46 to 77 for the
  largest artist and 14 to 25 for the smallest, so one post moves the smallest artist's
  index by 1 to 2 points. The largest single move (4.9 points) was three posts.
- **Daily inputs arrive as steps.** Wikipedia views and Deezer fans updated once, late
  in the run, and moved one artist 3.8 points in a single tick.
- **Smoothing removes most of that.** Tick-to-tick volatility was 0.6 to 1.1 points for
  `live_v1` and 0.1 to 0.2 for the shadow, at the cost of lagging real moves.
- **The YouTube total is not a steady counter.** It fell 10 times with the same 15
  uploads listed, so YouTube's own counts go down as well as up. It would also fall
  when a new upload pushes an old one out of the feed, which did not happen in this run.

The one-hour run just before it (see
[Running as separate processes](#running-as-separate-processes)) had faults injected.
The collector holding the stream was killed and restarted within a second. The publisher
was paused across a tick and published it 101 seconds late, from the inputs known at
the tick time and not the newer ones that had arrived. A publisher killed four seconds
before a tick still published it on time.

### Other formulas on the same day

Eight formula versions were backtested on the stored 24 hours: the live one, the
shadow and six new ones. Each sees only what was known at each tick, and all replay with
zero mismatches. Three new functions in
`attention_index/formulas_extra.py` cover them; the pipeline did not change.

| Formula | What it changes | Tick volatility | Bluesky posts to move +10 |
|---|---|---|---|
| `live_v1` | the live formula | 0.05 to 0.14% | 8 |
| `live_ema_v1` | smoothed, 2-hour half-life | 0.01 to 0.02% | 1,090 |
| `live_twap_v1` | time-weighted average of the last hour, for settlement | 0.02 to 0.06% | not reachable |
| `live_clip_v1` | each input scored against its own baseline, score capped | 0.02 to 0.10% | not reachable |
| `live_agree_v1` | half the movement comes from the median across inputs | 0.03 to 0.08% | 18 |
| `live_fresh_v1` | the score of an input older than normal counts for less | 0.06 to 0.14% | 8 |
| `live_momentum_v1` | cap, agreement and freshness together | 0.02 to 0.06% | not reachable |
| `live_grouped_v1` | inputs grouped by platform: 30% search interest, 70% social | 0.004% | n/a: its level is about 40, not 1,000 |

Volatility is the standard deviation of tick-to-tick percentage change from 03:30 UTC
(the baselines need a few hours to settle), as a range over the three artists. The last
column is the extra Bluesky posts needed to move the smallest artist 10 points within
one tick.

- **A cap and agreement between sources are the cheap wins.** Each lowers volatility,
  and together they cut it by more than half without the lag of smoothing. With a cap,
  no single input can move the index 10 points in one tick.
- **Freshness weighting changed little.** Inputs were rarely stale, so it had almost
  nothing to act on in one day.
- **One day is too short to choose between them.** The baselines here use a 6-hour
  half-life; a real version would use weeks.
- **`live_grouped_v1` is a different design**, with inputs grouped by platform:
  `10 * [0.30 G + 0.70 (0.40 Y + 0.30 R + 0.30 X)]` over `ln(1 + x)`, where G is search
  interest and Y, R, X are YouTube, Reddit and X, smoothed with a 12-hour half-life.
  Here Wikipedia views stand in for search interest, the artist's channel for a YouTube
  search, and Bluesky for Reddit and X, so it approximates the design and reproduces
  no published index ([diagram](docs/grouped_method_live.mmd)).
- **Tried and removed: YouTube as views gained per day.** Computed inside the formula,
  it needs a warm-up before it has a rate, and the hourly gain from a feed of 15 uploads
  is noisy. A rate belongs in collection, as a metric of its own.
- **Distinct authors would have changed little.** The raw responses keep each post's
  address, so authors were recounted for this day: 0 to 10% fewer than posts, and no
  account posted more than three times. It is not a metric yet, so no formula uses it.

### Freshness

Computing the index takes well under a millisecond. How current a value is depends on
when the sources are read, and three settings control that. In earlier one-hour runs the
median age of the Bluesky input at a tick was 170 s with plain polling, 17 s with a late
second fetch and 5 s from the stream.

- **Late second fetch** (`refresh_lead_seconds`). A source is fetched early, leaving
  room for retries, and again seconds before the tick. The snapshot rule takes the
  newest value that arrived in time, so a slow late fetch falls back to the early one.
- **Stream instead of poll** (`mode: stream`). Bluesky's public stream delivers every
  post; those naming an artist are counted and written as ordinary observations every
  30 seconds. A stalled stream ages like any other input, and after a reconnect it
  resumes from its last position.
- **Indicative value** (`indicative_interval_seconds`). The live formula is also
  published every minute as its own run and feed. The official tick keeps its fixed
  schedule; the fast value is for the time in between.

`index freshness` reports how old each input was when a tick used it and how often
each source's value actually changed, which shows whether reading it more often would
gain anything.

## What the tests prove

| Claim | Test |
|---|---|
| Replay reproduces every published value exactly | `test_e2e.py::test_replay_reproduces_every_value` |
| Data arriving after `T` never changes the snapshot at `T` | `test_core_snapshot.py` |
| A backtest equals the live run, bit for bit | `test_e2e.py::test_backtest_equals_live` |
| A whole run with failures is byte-for-byte repeatable | `test_e2e.py::test_run_is_byte_for_byte_repeatable` |
| An outage gives `CARRIED`, then `HALTED`, never a zero | `test_e2e.py::test_outage_is_carried_then_halted_and_never_zero` |
| A job slot cannot run twice; a crash loses nothing | `test_ingestion_failures.py` |
| A rate limit pauses one source; the quota survives a restart | `test_ingestion_failures.py` |
| A registered formula cannot be changed | `test_formula_registry.py` |
| Promotion never touches published history | `test_e2e.py::test_promotion_switches_formula_without_touching_history` |
| Two processes cannot both run a job, read the stream or publish a tick | `test_coordination.py` |
| Killing a collector and the publisher mid-run loses and repeats nothing | `test_processes.py` |
| A crash between storing a value and writing the feed leaves no hole | `test_edge_cases.py` |

## What building it showed about the index itself

These come from running the baseline definition, and would be the first things to raise
with whoever owns the formula.

- **Reddit is cheap to move for small artists.** The index is logarithmic, so the cost of a
  10-point move depends on the starting level: about 100 extra posts for the largest artist
  here, and 2 for the smallest.
- **The 24-hour video window creates cliffs.** `Y` sums views on videos published in the
  last 24 hours. When a popular video turns 24 hours old it leaves the sum at once. In the
  simulated week the smallest artist drops 99 points in one tick this way, with no change
  in attention.
- **Followers barely move the index.** A 1% rise in followers adds 0.2 points, so the
  20% weight contributes level but almost no signal.
- **The index moves in hourly steps.** Half the weight updates once an hour, so most of
  each hour's movement lands on a single tick.

## Known limits

- **Free sources only.** Two of the three baseline inputs are stand-ins. The real ones
  need authenticated or paid access, and each platform's terms.
- **One machine, one clock.** Across machines the database must be the clock. That is
  described above, not built.
- **SQLite has one writer at a time.** Several collectors show correct coordination,
  not higher write throughput.
- **The feed is a file with no fencing.** The database refuses a second value for a
  tick, but a stalled former publisher could still append a line. A real feed is a push
  channel with a fencing token.
- **The stream's 24-hour window is in memory.** After a restart it is reloaded from the
  search API, which can differ by a few posts.
- **Corrections do not cascade.** Revising one tick of a smoothed formula does not
  recompute the later ticks that depended on it.
- **No anomaly detection.** Inputs are checked for shape and completeness, not for
  whether a value is plausible or produced by bots.
- **Lightly run.** The longest live run is 24 hours, with no halt and no publisher
  takeover on real data, and the carry-forward and halt ages are reasoned defaults.

## Layout

```text
config/              artists, sources (cadence, limits, age thresholds), demo fault plan
config/live/         the live profile: real artist ids, free sources, stream variant
formulas/            one YAML file per formula version (formulas/live/ for live data)
docs/                ARCHITECTURE.md (the pipeline in detail), diagrams, charts
attention_index/
  models.py interfaces.py config.py    records, contracts, config loading
  runtime.py         clock and event loop shared by live and simulated runs
  store.py           SQLite schema; append-only tables
  snapshot.py        the single as-of rule
  scheduler.py worker.py ratelimit.py collector.py faults.py adapters/    collection
  formulas.py formulas_extra.py registry.py runs.py metrics.py           formulas, tracking
  engine.py publisher.py destination.py replay.py freshness.py           publishing, replay
  coordination.py supervisor.py status.py   heartbeats, watermarks, leases; processes
  app.py cli.py      wiring and the `index` command
scripts/             charts, the run checker (check_run.py), the kill-test demo
tests/               379 tests, none using the network
```

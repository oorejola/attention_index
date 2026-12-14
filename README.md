# Attention Index Pipeline

A small, working data system for a tradable index built from sources that update at
different speeds. It collects three inputs per artist, computes an index, publishes a value
every 15 minutes, and can reproduce any value it has ever published.

**The default run and every test use synthetic, seeded data and call no external API.**
A separate live profile runs the same pipeline on four free real sources
(see [Live data](#live-data)).

![Reddit outage: naive pipeline against this one](docs/outage.png)

When a source goes down, a naive pipeline keeps publishing and the index falls about 150
points on a number that is simply wrong. This pipeline carries the last good value forward
with a flag, stops publishing when that value is too old to trust, and resumes when the
source returns. A failed collection is never stored as zero: the database rejects it.

![Two formula versions on the same inputs](docs/formulas.png)

Changing the formula is a config file. A candidate runs in shadow on exactly the same
inputs as the live formula, so the two can be compared before anything is switched.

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
uv run pytest                                   # 354 tests, about 90 seconds

# Seven simulated days, three artists, with injected failures. About 25 seconds.
uv run index run --fresh --days 7 --faults config/faults_demo.yaml \
    --shadow baseline_ema_v1 --shadow baseline_weights_v2

uv run index replay                             # recompute every published value
uv run index explain charli_xcx 2026-12-02T10:15:00Z   # trace one value to its inputs
uv run index runs                               # formulas, promotions and runs
uv run python3 -m scripts.make_charts           # regenerate the two charts above

# The same pipeline as separate processes: two collectors and a publisher, on a clock
# running 600 times faster than real time. Six simulated hours in about 40 seconds.
uv run index up --fresh --speed 600 --hours 6 --collectors 2
uv run index status                             # processes, leases, jobs, latest ticks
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
everything passed between them.

## Three questions the design answers

### 1. What happens when collection fails or hits a rate limit?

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

### 2. How are sources on different schedules lined up in time?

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

### 3. How are formula changes tested and tracked?

A formula is a pure function plus a config file. It cannot fetch data, read a clock or
write to storage.

```yaml
# formulas/baseline_weights_v2.yaml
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

`register` and `promote` are dry runs unless `--live` is passed. A promotion takes effect
at a set future time, reports the step the index would take at the switch, and never
rewrites published values. A smoothed formula starts from the current unsmoothed value at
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
  collector and then the publisher killed mid-run: 12 official ticks and 180 indicative
  values, all OK, zero replay mismatches. Waiting for the watermark delayed each tick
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

**Swapping a source** is an edit to one block of `config/live/sources.yaml`: the `adapter`
line names the class to load. A new source is one adapter file (a `fetch` method and a
pure `metrics_from_payload` parser) plus one config block.

### What the live runs showed

Three runs on 2026-12-12, three artists each: two hours of plain polling, then one hour
each of polling with a late second fetch and of the Bluesky stream, side by side.

| | Polling | Polling + late fetch | Stream |
|---|---|---|---|
| Official ticks published | 24, all OK | 12, all OK | 12, all OK |
| Indicative values (every minute) | none | none | 180, all OK |
| Collection jobs failed or retried | 0 of 42 | 0 of 42 | 0 of 15 |
| Rate limits hit, alerts raised | 0 | 0 | 0 |
| Replay mismatches | 0 | 0 | 0 |
| Age of the Bluesky input at a tick (median) | 170 s | 17 s | 5 s |
| Age of the YouTube input at the top of the hour | about 5 min | about 30 s | about 30 s |

- **Every fetch finished within two seconds**, so a source can be read seconds before
  a tick, not minutes.
- **The YouTube total is not a steady counter.** The feed lists the latest 15 uploads,
  so the total falls when a new upload pushes an old one out.
- **Bluesky is a weak signal for these artists.** Under 80 posts a day each, so a
  handful of posts moves the smallest artist's index, and the largest artist's count is
  no higher than the second's.
- **Stream and search counts differ by one to three posts.** The stream matches the
  artist's name in the post text; what else the search matches is not established.

### Freshness

Computing the index takes well under a millisecond. How current a value is depends on
when the sources are read, and three settings control that:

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
- **Lightly run.** Live runs lasted hours, not days, and the carry-forward and halt
  ages are reasoned defaults, not tuned.

## Layout

```text
config/              artists, sources (cadence, limits, age thresholds), demo fault plan
config/live/         the live profile: real artist ids, free sources, stream variant
formulas/            one YAML file per formula version (formulas/live/ for live data)
docs/ARCHITECTURE.md the pipeline in detail, with diagrams
attention_index/
  runtime.py         clock and event loop shared by live and simulated runs
  store.py           SQLite schema; append-only tables
  snapshot.py        the single as-of rule
  scheduler.py worker.py ratelimit.py collector.py faults.py adapters/    collection
  formulas.py registry.py runs.py metrics.py                              formulas, tracking
  engine.py publisher.py replay.py                                        publishing, replay
  coordination.py supervisor.py status.py   heartbeats, watermarks, leases; processes
  app.py cli.py      wiring and the `index` command
tests/               354 tests, none using the network
```

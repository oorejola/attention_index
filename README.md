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
uv run pytest                                   # 352 tests, about 75 seconds

# Seven simulated days, three artists, with injected failures. About 25 seconds.
uv run index run --fresh --days 7 --faults config/faults_demo.yaml \
    --shadow prompt_ema_v1 --shadow prompt_weights_v2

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

Everything runs on one event loop with an injected clock. A live run reads the wall clock;
a simulated run jumps to the next scheduled event. The code under test is the same, so a
week of operation, failures included, runs in seconds and is repeatable byte for byte.

[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) goes through each part in detail, with a
diagram per part and the format of everything passed between them.

Storage is SQLite. One process needs transactions and unique constraints more than it
needs analytical speed, and the schema moves to Postgres unchanged in shape.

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
# formulas/prompt_weights_v2.yaml
id: prompt_weights_v2
parent: prompt_v1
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
uv run index diff prompt_v1 prompt_ema_v1            # what changed
uv run index backtest prompt_v1 prompt_ema_v1 --from 2026-12-01T00:00:00Z --to 2026-12-08T00:00:00Z
uv run index compare 4 5 --jump-at 2026-12-04T14:00:00Z
uv run index promote prompt_ema_v1 --effective-at 2026-12-08T00:00:00Z   # dry run
```

`register` and `promote` are dry runs unless `--live` is passed. A promotion takes effect
at a set future time, reports the step the index would take at the switch, and never
rewrites published values. A smoothed formula starts from the current unsmoothed value at
the switch.

Comparison of the two formulas in the chart above, for the same artist and data:

| Metric | `prompt_v1` | `prompt_ema_v1` |
|---|---|---|
| Tick-to-tick volatility | 1.57 | 0.27 |
| Largest single move | 11.2 | 0.7 |
| Time to reflect half of a real jump | 1.5 hours | 8 hours |
| Time to reflect 90% of it | 2.5 hours | 11 hours |

Smoothing cuts noise by a factor of six and makes the index several times slower. The
tooling exists so that trade-off is measured, not argued.

## Running as separate processes

The simulation above runs everything on one event loop, which is what makes it exactly
repeatable. For real operation collection and publishing are separate processes that
share only the database, so a slow fetch cannot delay a tick and one crash does not stop
everything.

```mermaid
flowchart TD
    UP["index up<br/>supervisor: starts, restarts, stops"]
    UP --> C1["index collect<br/>collector-1"]
    UP --> C2["index collect<br/>collector-2"]
    UP --> PB["index publish<br/>publisher-1"]
    C1 -- "observations, heartbeat + watermark" --> DB[("database")]
    C2 -- "observations, heartbeat + watermark" --> DB
    DB -- "observations, watermarks" --> PB
    PB -- "index values" --> DB
    PB --> FEED["feeds"]
    ST["index status"] -. "reads" .-> DB
```

Splitting one process into several creates four problems. Each has one mechanism.

| Problem | Mechanism |
|---|---|
| The publisher reads at tick time T a moment before a collector commits a row stamped just before T. The published value would then differ from a later replay. | **Watermark.** Rows are stamped as available at the moment they are committed. Each collector keeps stating "I will write nothing more before W". The publisher computes tick T once every live collector is past T, or after a two-second grace period for one that is alive but busy. |
| Two collectors want the same job, the same rate-limit budget, or the same stream. | **Guarded claims and leases.** A job is claimed by an update that names the status it expects; the loser skips it. The rate-limit and quota counters are rows in the shared database. A named, expiring lease lets exactly one collector read the stream. |
| Two publishers. | **Leader lease.** Only the holder of the publisher lease publishes; another stands by and takes over when the lease lapses. The database also refuses a second value for the same tick. |
| A process was down. | **Catch-up from the record.** A restarted publisher computes the ticks it missed, each from what was known at that tick's time, so they are the values that would have been published then. A dead collector's jobs are taken back when their leases expire; collections whose time has passed are recorded as gaps. |

The cost of the watermark is that an official tick is published a moment after T, not
at T. In a one-hour run on real data it was under a second for every tick (times are
stored in whole seconds, and every tick was stamped with its own second). The value is
still "as of T".

That run used two collectors and one publisher on the live sources: 12 official ticks
and 180 indicative values, all OK, with zero replay mismatches. The collector holding
the stream lease and then the publisher were killed during it. Each was restarted
within a second and took its lease back, and no tick or stream count was missed.

`index up` is only a supervisor. It restarts a process that dies, with a growing delay,
and stops everything if one keeps failing. It holds nothing the processes need, so they
can also be started by hand with `index collect` and `index publish`.

Tests start real processes on an accelerated clock, kill a collector and then the
publisher with `SIGKILL` in the middle of a run, and check that no tick is missing or
repeated, that the feed matches the database line for line, and that every value
replays exactly.

What each local piece stands for in a production deployment:

| Here | In production |
|---|---|
| SQLite file | Postgres. Rows are stamped by the database's own clock, which also removes clock differences between machines |
| `leases` table | Advisory locks or a coordination service |
| Job claim by guarded update | A worker pool using `SELECT ... FOR UPDATE SKIP LOCKED` |
| Heartbeat and watermark rows | The same idea; watermarks are how stream processors decide a time window is complete |
| `index up` | A container orchestrator or systemd |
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

- **Every fetch finished within two seconds.** The original three- and five-minute head
  starts were far more than needed for three artists.
- **YouTube RSS counts are fresher than expected.** The view total changed at every hourly
  collection. But the feed lists the latest 15 uploads, so the total falls when a new
  upload pushes an old one out; it is not a steady counter.
- **Bluesky counts move slowly for these artists.** About 65 to 75 posts a day for the two
  larger artists and under 30 for the smallest, changing at roughly half of the
  15-minute collections. A handful of posts moves the smallest artist's index.
- **Bluesky is a weak stand-in for the largest artist.** Bad Bunny's post count is no
  higher than Charli XCX's, so the live index separates them mainly through YouTube and
  Deezer.
- **Stream and search counts differ slightly.** After an hour the stream's count was one
  to three posts below the search count taken twelve minutes earlier. The stream matches
  the artist's name in the post text; what else the search matches is not established.
- **Wikipedia is always about a day old.** Its age is measured from the day the data
  covers, so the index shows it honestly instead of treating a fetch as fresh.

## Freshness

Computing the index takes well under a millisecond. How current a published value is
depends on the sources and on when they are read, and the pipeline has three settings
for that.

- **Late second fetch.** A source can be fetched twice per tick: early, leaving room for
  retries, and again a few seconds before the tick (`refresh_lead_seconds`). The snapshot
  rule already takes the newest value that arrived in time, so no extra logic chooses
  between them, and a slow late fetch falls back to the early one.
- **Stream instead of poll.** A source with `mode: stream` is fed continuously. Bluesky's
  public stream delivers every post (about 40 a second); posts naming an artist are
  counted and written as ordinary observations every 30 seconds. A stalled stream is not
  reported as fresh: its inputs age, and the usual carried and halted rules apply. After
  a dropped connection it resumes from its last position and counts nothing twice.
- **Indicative value.** With `indicative_interval_seconds` set, the live formula is also
  published every minute as its own run and its own feed. The official tick keeps its
  fixed schedule, so every consumer sees it at the same moment and it can be recomputed
  exactly; the fast value is for the time in between.

`index freshness` reports, for any database, how old each input was when a tick used it,
how long collections took, and how often each source's value actually changed. The last
of these shows whether reading a source more often would gain anything.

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

An independent review of the finished code found seven defects in edge paths, such as a
half-written feed line blocking a restart. Each is fixed and kept fixed by a test in
`tests/test_review_findings.py`.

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

- **Free sources only.** Live collection uses stand-ins for two of the three baseline
  inputs. The real ones need authenticated or paid access, and each platform's terms.
  The live runs were short and low in volume.
- **Corrections do not cascade.** Revising one tick of a smoothed formula does not recompute
  the later ticks that depended on it.
- **One machine, one clock.** The processes are separate but share a machine and its
  clock. Across machines the database must be the clock, as the table above says; that
  is described, not built.
- **SQLite has one writer at a time.** Several collectors show correct coordination,
  not higher write throughput.
- **A stalled former publisher could still write a feed line.** The database refuses a
  second value for a tick, but the feed file has no such guard. A real feed needs a
  fencing token.
- **Real-time mode is lightly tested.** Tests drive it with a scripted clock, and it has
  run for a few hours on real data, not for days.
- **The stream keeps its 24-hour window in memory.** After a restart it is reloaded from
  the search API, which can differ slightly from what the stream had counted.
- **No anomaly detection.** Inputs are checked for shape and completeness only. Nothing
  yet judges whether a value is plausible or produced by bots.
- **The feed is a file.** A trading system would need it served over a push channel.
- **Thresholds are starting values.** The carry-forward and halt ages in
  `config/sources.yaml` are reasoned defaults, not tuned on real data.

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
tests/               352 tests, none using the network
```

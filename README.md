# Attention Index Pipeline

A small, working data system for a tradable index built from sources that update at
different speeds. It collects three inputs per artist, computes an index, publishes a value
every 15 minutes, and can reproduce any value it has ever published.

**All data in this repository is synthetic and seeded.** No external API is called.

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
uv run pytest                                   # 180 tests, about 20 seconds

# Seven simulated days, three artists, with injected failures. About 25 seconds.
uv run index run --fresh --days 7 --faults config/faults_demo.yaml \
    --shadow prompt_ema_v1 --shadow prompt_weights_v2

uv run index replay                             # recompute every published value
uv run index explain charli_xcx 2026-12-02T10:15:00Z   # trace one value to its inputs
uv run index runs                               # formulas, promotions and runs
uv run python3 -m scripts.make_charts           # regenerate the two charts above
```

`index replay` recomputes all 6,048 values from stored inputs and reports zero mismatches.

## Architecture

```text
 Job planner ──► jobs table ──► Worker ──► raw responses ──► observations
 (one slot per    (unique        (leases,    (kept for          (value, status,
  source, artist,  per slot)      retries,    investigation)     three timestamps)
  time)                           limits)                              │
                                                                       ▼
 Formula registry ──────────► Tick engine ◄──────────────── as-of snapshot at T
 (immutable versions)         (status, value, lineage)      (the only read path)
                                    │
                                    ▼
                    index_values + index_inputs  ──►  feed (ticks.jsonl, latest.json)
                    (append-only system of record)
```

Everything runs on one event loop with an injected clock. A live run reads the wall clock;
a simulated run jumps to the next scheduled event. The code under test is the same, so a
week of operation, failures included, runs in seconds and is repeatable byte for byte.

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

- **No live adapters.** The sources are synthetic. Live collection would need to settle
  each platform's terms first: for example, YouTube's default quota allows 100 searches a
  day, which covers three artists hourly but not ten.
- **Corrections do not cascade.** Revising one tick of a smoothed formula does not recompute
  the later ticks that depended on it.
- **An unexpected adapter error stops the loop.** Known failure types are handled per
  source. An exception outside them is not caught, so it halts every source.
- **Single process.** Job leases make a second worker safe in principle, but that is not
  tested.
- **Real-time mode is untested.** The loop supports wall-clock time; every test runs on
  simulated time.
- **Thresholds are starting values.** The carry-forward and halt ages in
  `config/sources.yaml` are reasoned defaults, not tuned on real data.

## Layout

```text
config/              artists, sources (cadence, limits, age thresholds), demo fault plan
formulas/            one YAML file per formula version
attention_index/
  runtime.py         clock and event loop shared by live and simulated runs
  store.py           SQLite schema; append-only tables
  snapshot.py        the single as-of rule
  scheduler.py worker.py ratelimit.py collector.py faults.py adapters/    collection
  formulas.py registry.py runs.py metrics.py                              formulas, tracking
  engine.py publisher.py replay.py                                        publishing, replay
  app.py cli.py      wiring and the `index` command
tests/               180 tests
```

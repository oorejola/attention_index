# Attention Index Pipeline

This project builds an index of how much attention a music artist is getting. It
collects counts from several websites, each on its own schedule, combines them into
one number, and publishes that number every 15 minutes. It can also recompute any
number it has ever published, from the inputs stored at the time, and get the same
result. This check is called replay.

![An animation of 24 hours of real data: the index for each artist, minute by minute](docs/live.gif)

*An animation of the 24-hour run on real data. Both lines are the same formula. The
dark blue steps are the official value, published every 15 minutes and held until the
next one. The thin light blue line is the same formula recomputed every minute, which
shows what happened between official values. Amber shading marks the times when the
value was carried, which means an input was not refreshed in time.*

## Results

- **It ran for 24 hours on real data without missing a value.** All 96 scheduled
  values per artist were published on time, and no process had to be restarted.
  YouTube failed twice and the Bluesky stream stalled once during the run.
- **Every published value can be recomputed exactly.** All 4,896 stored values were
  recomputed afterwards and matched. A second calculation, made from the raw responses
  by separate code, also matched.
- **A source failure never produced a wrong number.** During the failures, 17 of the
  288 official values reused the last good count and were flagged. Nothing was
  computed from missing data, and a failure is never stored as zero.
- **Killing processes loses nothing.** In a one-hour run on real data, a collector and
  then the publisher were killed. Every value was still published, and all of them
  recomputed exactly.
- **A formula can be tested before it is used.** Eight formula versions were compared
  on the same stored day. A cap on each input plus a rule that sources must agree cut
  the noise by more than half, without the delay that smoothing adds.
- **The index has weak points, and the run shows them.** One Bluesky post moves the
  smallest artist's index by 1 to 2 points, and the daily inputs arrive as sudden
  steps.

The numbers behind each point are under [Real data](#real-data).

## What was built

The project is a pipeline with three stages: collect the inputs, compute the index
and publish it. Two terms are used throughout. A **tick** is one scheduled publication
time. **Replay** means recomputing published values from the stored inputs to check
they match.

An attention index combines counts from several platforms, and each one arrives on its
own schedule. This project uses four sources that are free and need no key:

| Input | Metric | Collected |
|---|---|---|
| YouTube (Y) | total views on the 15 latest uploads on the artist's channel | hourly |
| Bluesky (B) | posts naming the artist in the last 24 hours | every 30 seconds from the live stream, or every 15 minutes by polling |
| Wikipedia (W) | views of the artist's article on the latest complete day | daily |
| Deezer (D) | fan count | daily |

    index = 100 * [0.30 ln(1 + Y) + 0.30 ln(1 + B) + 0.25 ln(1 + W) + 0.15 ln(1 + D)]

The weights are starting values. They have not been tuned.

The pipeline has to meet three requirements:

- Any published value can be recomputed.
- Any unexpected value can be traced back to the raw data behind it.
- A failed collection never produces a wrong number.

There is also a simulated profile, which is the default. The tests and the outage and
formula charts use it, because a simulated run gives the same result every time and
can have failures added on purpose. It has three generated inputs, updated hourly,
every 15 minutes and daily. They are named `youtube_views`, `reddit_posts` and
`spotify_followers`, and the formula is `baseline_v1`. No request is sent to those
services, and no test uses the network.

## How it works

The design answers three questions.

### 1. How are sources on different schedules lined up in time?

Sources do not have to be collected at the same moment. What matters is a fixed rule
for which data counts at tick time `T`. Every observation stores three times: when it
was due, the moment it describes, and when it arrived. The rule is:

> For each input, use the latest good observation that describes a moment at or before
> `T` and arrived before `T`.

Live publishing, replay and tests of new formulas on old data (backtests) all read
data through this one rule. This matters most for backtests. A backtest that uses data
which had not arrived yet looks better than real use ever could. Here, a backtest over
a past period gives exactly the values that were published live, and a test checks it.

The publisher never waits for a slow source. A late result is used at the next tick.
A published value is never edited. A correction is stored as a new row that points to
the original.

### 2. What happens when collection fails or hits a rate limit?

![A simulated source outage: naive pipeline against this one](docs/outage.png)

The chart is from the simulated run. When a source goes down, a simple pipeline keeps
publishing, and the index falls about 150 points because of a number that is wrong.
This pipeline reuses the last good value and flags the result. If that value gets too
old to trust, it stops publishing. It starts again when the source returns. A failed
collection is never stored as zero: the database rejects it.

Each source has its own rate limit and a daily quota. The quota is saved in the
database and checked before every call, so a restart cannot use more than allowed.
Each kind of failure has its own response:

| Failure | Response |
|---|---|
| Timeout or server error | retry with longer, randomised waits, but never past the next collection time |
| Rate limited (429) | wait as long as the source says, and pause only that source |
| Daily quota used up | stop until it resets, do not retry, raise an alert |
| Bad request or bad credentials | fail at once, raise an alert |
| Response is not in the expected format | keep the raw response, mark it `INVALID`, raise an alert |
| Some pages of results are missing | mark it `PARTIAL`; a partial count is never used as a total |
| Result limit reached | mark it `TRUNCATED`; it is used, and flagged as a lower bound |
| Sudden zero after steady activity | fetch once more before accepting it |
| Worker crash | the job's claim expires and another worker picks it up |
| Repeated failures | calls to that source stop for a while (a circuit breaker); other sources carry on |

When an input has not been refreshed in time for a tick, its last good value is used
and the tick is marked `CARRIED`. Each source has an age limit. Past that limit the
tick is marked `HALTED` and no value is published.

The weights of the other inputs are never changed to make up for a missing one. That
would change the formula, and the index would move because a job failed, not because
attention changed.

### 3. How are formula changes tested and tracked?

![Two formula versions on the same inputs](docs/formulas.png)

A formula is a small function plus a config file. The function only does maths. It
cannot fetch data, read a clock or write to storage.

A new formula can run in **shadow**: it is computed and stored next to the live
formula, on exactly the same inputs, but it is not published. The two can then be
compared before any switch.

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
- **New maths:** add one function and one YAML file. Collection and publishing do not
  change.
- **A version cannot be changed once registered.** Each version has a fingerprint of
  its function, code version and parameters. Registering the same id with different
  content is refused.
- **Every value can be traced.** It records its formula version and the exact
  observations it used, which link to the raw responses.

These commands work on the simulated run from [Run it](#run-it):

```bash
uv run index diff baseline_v1 baseline_ema_v1            # what changed
uv run index backtest baseline_v1 baseline_ema_v1 --from 2026-12-01T00:00:00Z --to 2026-12-08T00:00:00Z
uv run index compare 4 5 --jump-at 2026-12-04T14:00:00Z
uv run index promote baseline_ema_v1 --effective-at 2026-12-08T00:00:00Z   # dry run
```

`register` and `promote` only show what they would do unless `--live` is passed.
`promote` switches the live formula at a set time after the latest published tick. It
reports how far the index would jump at the switch, and it never changes values
already published. A smoothed formula starts from the current unsmoothed value.

The two formulas in the chart above, compared for the same artist and data:

| Metric | `baseline_v1` | `baseline_ema_v1` |
|---|---|---|
| Typical move between ticks | 1.57 | 0.27 |
| Largest single move | 11.2 | 0.7 |
| Time to reflect half of a real jump | 1.5 hours | 8 hours |
| Time to reflect 90% of it | 2.5 hours | 11 hours |

Smoothing makes the index about six times less noisy and several times slower to
react. These commands exist so that this trade-off can be measured.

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

*What happens to the data, step by step. The stream source and the indicative feed are
used only in the `stream` profile.*

Collection and publication are separate. Collection writes observations to the
database, and publication reads them. Nothing else passes between the two.

No code reads the system clock directly. It gets the time from a clock object that
can be real or simulated. With a simulated clock, a week of data with failures runs
in seconds and gives exactly the same output every time. In real use the same code
runs as [separate processes](#running-as-separate-processes).

The database is SQLite, chosen because it has transactions and unique constraints and
needs no setup. The same tables would work in Postgres.

[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) has a diagram for each part and the
format of everything passed between parts. [docs/system.png](docs/system.png) shows
the whole system on one page, with the file that implements each part.

### Running as separate processes

In real use, the collectors and the publisher are separate processes. They share only
the database. A slow fetch cannot delay a tick, and one crash does not stop the rest.

```mermaid
flowchart LR
    UP["index up<br/>supervisor"] -. "starts, restarts" .-> C1 & C2 & PB
    C1["collector-1"] & C2["collector-2"] -- "observations,<br/>heartbeat, watermark" --> DB[("database")]
    DB -- "observations,<br/>watermarks" --> PB["publisher-1"]
    PB -- "index values" --> DB
    PB --> FEED["feeds"]
```

*Which programs do those steps. Two collectors are shown; the default is one.*

Running several processes creates four problems. Each has one solution.

| Problem | Solution |
|---|---|
| The publisher reads the data for tick `T` just before a collector saves a row dated before `T`. A later replay would see that row and disagree with what was published | **Watermark.** Rows are dated at the moment they are saved. Each collector keeps reporting "I will save nothing more dated before `W`". The publisher waits until every running collector has passed `T`. It waits at most two seconds for a collector that is running but busy |
| Two collectors want the same job, the same rate-limit allowance or the same stream | **Claims and leases.** A collector claims a job with an update that only works if the job is still unclaimed, so one wins and the other skips it. Rate-limit allowances are rows in the shared database. The stream is held by one collector at a time through a lease, which is a claim that expires unless renewed |
| Two publishers | **Publisher lease.** Only the lease holder publishes. A standby takes over if the lease expires. The database also refuses a second value for the same tick |
| A process was down | **Catch-up.** A restarted publisher computes the ticks it missed, each from the data that was known at that tick's time. Jobs held by a dead collector are taken back. Collection times that have already passed are recorded as gaps |

This was checked in two ways:

- **Tests** start real processes on a clock that runs 600 times faster than real
  time. They kill a collector and then the publisher. Then they check that no tick is
  missing or repeated, that the feed file matches the database line for line, and that
  every value replays exactly.
- **One hour on real data**, with two collectors and one publisher. A collector and
  then the publisher were killed during the run. All 12 official values and all 180
  one-minute values were published with status OK, and replay found no differences.
  Waiting for the watermark delayed each tick by less than a second.

What each local piece would be in production:

| Here | In production |
|---|---|
| SQLite file | Postgres, dating rows with its own clock, so machines with different clocks still agree |
| `leases` table | Advisory locks or a coordination service |
| Job claim by guarded update | `SELECT ... FOR UPDATE SKIP LOCKED` |
| Heartbeat and watermark rows | The same idea. Stream-processing systems use watermarks to decide that a time window is complete |
| `index up` (starts and restarts the processes) | A container orchestrator or systemd |
| Feed file (one JSON object per line) | A message log or WebSocket service, fed from the database in the same order |
| `index collect --source youtube` | One deployment per source, scaled to its rate limit |

## Run it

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

`index replay` recomputes all 6,048 values from stored inputs and finds no differences.

## Real data

The live profile runs the same pipeline on the four real sources. It is a second set
of config files. No pipeline code is different.

```bash
uv run index --profile live probe            # fetch every source once, write nothing
uv run index --profile live live --once      # collect once, publish one tick
uv run index --profile live live --hours 2   # collect and publish on the real clock
uv run index --profile live replay           # recompute every published value
uv run index --profile live freshness        # how old inputs were at each tick
uv run index --profile stream live --hours 1 # same, with Bluesky read from its stream
```

These four were chosen because they are free without a key (checked 2026-12-12):

| Wanted | Free access | Used here |
|---|---|---|
| YouTube | A feed per channel with its 15 latest uploads and their view and rating counts. No keyword search | Total views on the official channel's latest uploads |
| Reddit | None without a login (403 and 429 errors) | Bluesky posts in the last 24 hours, as a stand-in |
| Spotify followers | Removed from the API in February 2026 | Deezer fan count, as a stand-in |
| Wikipedia | Daily article views by people, about one day behind | Views on the latest complete day |

The live formula is `formulas/live/live_v1.yaml`. The simulated profile has different
inputs and its own formula, so index levels from the two cannot be compared.
[docs/data_flow.png](docs/data_flow.png) shows what is collected, what is stored and
which metrics each formula uses.

**To swap a source**, edit one block of `config/live/sources.yaml`. Its `adapter` line
names the class to load. A new source needs one adapter file and one config block.
The adapter has a `fetch` method and a `metrics_from_payload` function that turns a
response into numbers.

### A 24-hour run on real data

Two collectors and one publisher ran as separate processes for 24 hours, starting
2026-12-14 00:22 UTC. Bluesky was read from its live stream, and `live_ema_v1` (a
smoothed version of the live formula) ran in shadow. No failures were added on
purpose. The shaded spans in the chart below are real source failures. The
animation at the top of this page shows the same day.

![24 hours of real data: official, indicative and shadow values](docs/live.png)

| | Result |
|---|---|
| Official ticks | 96 per artist, none missing, each published within a second of its scheduled time |
| Official values by status | 271 OK, 17 carried, 0 halted |
| One-minute values (unofficial, between ticks) | 4,320: 4,027 OK, 293 carried |
| Collection jobs | 149 done, 10 failed (all YouTube) |
| Process restarts | 0 |
| Replay mismatches | 0 of 4,896 values |
| Typical age of an input when used | Bluesky 6 s, YouTube 30 min, Deezer 11.5 h, Wikipedia 36 h |

```bash
uv run index --profile stream --db out/real_24h.db up --fresh --hours 24 \
    --collectors 2 --shadow live_ema_v1 --feed published_real_24h
uv run python3 -m scripts.check_run --db out/real_24h.db --feed published_real_24h \
    --config config/live --sources sources_stream.yaml
uv run python3 -m scripts.make_live_chart --db out/real_24h.db    # the chart above
uv run python3 -m scripts.make_live_gif --db out/real_24h.db      # the animation at the top
```

`scripts/check_run.py` checks a database during or after a run. It runs six checks:

1. Every tick is present exactly once.
2. Replay finds no differences.
3. The feed files match the database.
4. Nothing was collected twice.
5. Every input arrived before the tick that used it.
6. Every official value matches a second calculation, made from the raw responses by
   separate code.

All six passed. The script was also run on a copy with one value altered, and it
reported the change.

What the day showed:

- **YouTube returned errors (503) in two periods.** The retries ran out and calls to
  YouTube were paused. Fresh view counts were missing for 45 and 59 minutes. Over six
  ticks, 14 values reused the last count and were flagged. Calls resumed at the next
  successful fetch.
- **The Bluesky stream lost its connection 15 times.** Each time it continued from
  where it had stopped, and no tick was affected. Once it stalled for about seven
  minutes. At the one official tick in that period the count was six minutes old, so
  the tick was marked as carried for all three artists.
- **Most of the movement comes from Bluesky.** The 24-hour post count ranged from 46
  to 77 for the largest artist and from 14 to 25 for the smallest. One post moves the
  smallest artist's index by 1 to 2 points. The largest single move, 4.9 points, was
  three posts.
- **Daily inputs arrive as steps.** Wikipedia views and Deezer fans updated once, late
  in the run, and moved one artist 3.8 points in a single tick.
- **Smoothing removes most of that.** The typical move between ticks was 0.6 to 1.1
  points for `live_v1` and 0.1 to 0.2 for the smoothed shadow. The cost is that the
  smoothed index reacts later to real changes.
- **The YouTube total goes down as well as up.** It fell 10 times while the same 15
  uploads were listed, so YouTube's own counts are sometimes revised down. It would
  also fall when a new upload pushes an old one out of the list, but that did not
  happen in this run.

The one-hour run just before it (see
[Running as separate processes](#running-as-separate-processes)) had failures added
on purpose:

- The collector reading the stream was killed. It was restarted within a second.
- The publisher was paused across a tick. It published that tick 101 seconds late,
  using the inputs known at the tick time and not the newer ones.
- The publisher was killed four seconds before a tick. The tick was still published
  on time.

### Other formulas on the same day

Eight formula versions were run over the stored 24 hours: the live one, the shadow
and six new ones. Each run used only the data that was known at each tick, and all of
them replay with no differences. The new formulas needed three new functions in
`attention_index/formulas_extra.py`. The rest of the pipeline did not change.

| Formula | What it changes | Move between ticks | Bluesky posts to move +10 |
|---|---|---|---|
| `live_v1` | the live formula | 0.05 to 0.14% | 8 |
| `live_ema_v1` | smoothed, 2-hour half-life | 0.01 to 0.02% | 1,090 |
| `live_twap_v1` | average over the last hour, weighted by time | 0.02 to 0.06% | not reachable |
| `live_clip_v1` | each input compared with its own recent average, with a cap on how far it can move the index | 0.02 to 0.10% | not reachable |
| `live_agree_v1` | half of the movement comes from the median across inputs, so sources must agree | 0.03 to 0.08% | 18 |
| `live_fresh_v1` | an input that is older than normal counts for less | 0.06 to 0.14% | 8 |
| `live_momentum_v1` | the cap, agreement and age rules together | 0.02 to 0.06% | not reachable |
| `live_grouped_v1` | inputs grouped by platform: 30% search interest, 70% social | 0.004% | n/a: its level is about 40, not 1,000 |

"Move between ticks" is the standard deviation of the percentage change from one tick
to the next, given as a range over the three artists. It is measured from 03:30 UTC,
because the recent averages need a few hours of data first. The last column is the
number of extra Bluesky posts needed to move the smallest artist 10 points in one
tick.

- **The cap and the agreement rule help most.** Each makes the index less noisy.
  Together they cut the noise by more than half, without the delay that smoothing
  adds. With the cap, no single input can move the index 10 points in one tick.
- **The age rule changed little.** Inputs were rarely old, so it had almost nothing
  to act on in one day.
- **One day is too short to choose between them.** The recent averages here use a
  6-hour half-life. A real version would use weeks.
- **`live_grouped_v1` is a different design.** It groups inputs by platform:
  `10 * [0.30 G + 0.70 (0.40 Y + 0.30 R + 0.30 X)]` over `ln(1 + x)`, smoothed with a
  12-hour half-life. G is search interest, and Y, R and X are YouTube, Reddit and X.
  Here Wikipedia views stand in for search interest, the artist's channel for a
  YouTube search, and Bluesky for Reddit and X. So it is an approximation of the
  design, and it does not reproduce any published index
  ([diagram](docs/grouped_method_live.mmd)).
- **Tried and removed: YouTube as views gained per day.** When the formula computes
  the gain itself, it has no value until it has seen enough data, and the hourly gain
  from 15 uploads is noisy. A gain per day should be collected as its own metric.
- **Counting authors instead of posts would have changed little.** The raw responses
  keep each post's address, so the authors could be counted for this day. There were
  0 to 10% fewer authors than posts, and no account posted more than three times. No
  formula uses an author count yet.

### Freshness

Computing the index takes well under a millisecond. How current a value is depends on
when the sources are read. Three settings control that. In earlier one-hour runs, the
typical age of the Bluesky count at a tick was 170 seconds with plain polling, 17
seconds with a second fetch just before the tick, and 5 seconds from the stream.

- **A second fetch just before the tick** (`refresh_lead_seconds`). A source is
  fetched early, which leaves time for retries, and again a few seconds before the
  tick. The tick uses the newest value that arrived in time. If the late fetch is too
  slow, the early one is used.
- **A stream instead of polling** (`mode: stream`). Bluesky's public stream delivers
  every post. Posts that name an artist are counted, and the count is saved every 30
  seconds. If the stream stalls, the count gets older and the normal age limits
  apply. After a reconnect it continues from where it stopped.
- **A one-minute value** (`indicative_interval_seconds`). The live formula is also
  published every minute, as a separate unofficial feed. The code and the charts call
  it the indicative value. The official tick keeps its 15-minute schedule.

`index freshness` reports how old each input was when a tick used it, and how often
each source's value changed. This shows whether reading a source more often would
help.

## What the tests prove

| Claim | Test |
|---|---|
| Replay gives every published value exactly | `test_e2e.py::test_replay_reproduces_every_value` |
| Data arriving after `T` never changes the snapshot at `T` | `test_core_snapshot.py` |
| A backtest gives exactly the values of the live run | `test_e2e.py::test_backtest_equals_live` |
| A whole run with failures gives identical output every time | `test_e2e.py::test_run_is_byte_for_byte_repeatable` |
| An outage gives `CARRIED`, then `HALTED`, never a zero | `test_e2e.py::test_outage_is_carried_then_halted_and_never_zero` |
| A job slot cannot run twice; a crash loses nothing | `test_ingestion_failures.py` |
| A rate limit pauses one source; the quota survives a restart | `test_ingestion_failures.py` |
| A registered formula version cannot be changed | `test_formula_registry.py` |
| Switching the live formula never changes published values | `test_e2e.py::test_promotion_switches_formula_without_touching_history` |
| Two processes cannot both run a job, read the stream or publish a tick | `test_coordination.py` |
| Killing a collector and the publisher mid-run loses and repeats nothing | `test_processes.py` |
| A crash between storing a value and writing the feed loses nothing | `test_edge_cases.py` |

## What the simulated run showed about the index

These findings come from the simulated profile and its `baseline_v1` formula, which
puts weights of 0.5, 0.3 and 0.2 on the hourly, 15-minute and daily inputs. The
findings from real data are under
[A 24-hour run on real data](#a-24-hour-run-on-real-data).

- **A post count is cheap to move for small artists.** The index uses logarithms, so
  the cost of a 10-point move depends on the starting level. It takes about 100 extra
  posts for the largest artist here, and 2 for the smallest.
- **A 24-hour video window causes sudden drops.** The simulated hourly input adds up
  views on videos published in the last 24 hours. When a popular video turns 24 hours
  old, it leaves the total at once. In the simulated week the smallest artist drops
  99 points in one tick this way, with no change in attention.
- **Followers barely move the index.** A 1% rise in followers adds 0.2 points. The
  20% weight mostly sets the level and adds almost no signal.
- **The index moves in hourly steps.** Half the weight is on an input that updates
  once an hour, so most of each hour's movement lands on a single tick.

## Known limits

- **Free sources only.** A channel feed, Bluesky and Deezer stand in for YouTube
  search, Reddit and Spotify followers. Those need paid or logged-in access, and each
  platform has its own terms of use.
- **One machine, one clock.** Across several machines, the database would have to
  provide the time. That is described above but not built.
- **SQLite allows one writer at a time.** Running several collectors shows that they
  coordinate correctly. It does not make writing faster.
- **The feed is a plain file.** The database refuses a second value for a tick, but a
  former publisher that stalled could still add a line to the file. A real feed would
  reject writes from a publisher that has been replaced.
- **The stream's 24-hour post list is kept in memory.** After a restart it is loaded
  again from the search API, which can differ by a few posts.
- **A correction does not update later values.** If one tick of a smoothed formula is
  corrected, the later ticks that built on it are not recomputed.
- **No checks for unusual values.** Inputs are checked for format and completeness.
  They are not checked for whether a value is plausible or produced by bots.
- **Short running time.** The longest live run is 24 hours. A halt and a publisher
  takeover have not happened on real data. The age limits for carrying and halting are
  reasoned defaults that have not been tuned.

## Layout

```text
config/              artists, sources (schedule, limits, age limits), demo failure plan
config/live/         the live profile: real artist ids, free sources, stream variant
formulas/            one YAML file per formula version (formulas/live/ for live data)
docs/                ARCHITECTURE.md (the pipeline in detail), diagrams, charts
attention_index/
  models.py interfaces.py config.py    data records, interfaces, config loading
  runtime.py         clock and event loop shared by live and simulated runs
  store.py           SQLite schema; append-only tables
  snapshot.py        the one rule for which data counts at a tick
  scheduler.py worker.py ratelimit.py collector.py faults.py adapters/    collection
  formulas.py formulas_extra.py registry.py runs.py metrics.py           formulas, tracking
  engine.py publisher.py destination.py replay.py freshness.py           publishing, replay
  coordination.py supervisor.py status.py   heartbeats, watermarks, leases; processes
  app.py cli.py      setup and the `index` command
scripts/             charts, the run checker (check_run.py), the kill-test demo
tests/               379 tests, none using the network
```

## License

MIT. See [LICENSE](LICENSE).

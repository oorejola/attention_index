# Architecture in detail

The whole pipeline, one diagram per part, with what is passed between parts and in
which format. Sections 1 to 9 describe the pipeline as one process; section 10 splits it.
[system.png](system.png) shows all of it on one page.

## 0. Formats at a glance

There is no Parquet, no message queue and no network service. One SQLite file, plain
files at the edges, and either one process (the simulation) or several that share the
file (section 10).

| Where | Format |
|---|---|
| Settings (artists, sources, formulas, fault plans) | YAML files |
| From the outside world | HTTP responses: JSON (Bluesky, Deezer, Wikipedia), Atom XML (YouTube RSS); WebSocket messages: JSON (Bluesky stream) |
| Between parts inside the process | Python records in memory (`typing.NamedTuple`), never files |
| At rest | One SQLite database. Typed columns for facts; JSON text columns for nested things |
| Out to consumers | `ticks.jsonl` (one JSON object per line, append-only) and `latest.json` |
| Timestamps everywhere at rest | UTC text, fixed width: `2026-12-12T20:15:00Z` |

"Canonical JSON" below means JSON with sorted keys and no extra spaces, so equal content
always gives equal bytes and equal hashes.

## 1. The whole system

```mermaid
flowchart TD
    CFG["config/*.yaml<br/>artists, sources"] -- "YAML → Config record" --> APP
    FY["formulas/*.yaml"] -- "YAML → FormulaSpec record" --> REG

    subgraph PROC["One process here (section 9); separate processes in section 10"]
        APP["app.py<br/>wires everything"]

        subgraph COL["Collection (sections 2, 3)"]
            PLAN["Job planner"]
            WORK["Worker"]
            STRM["Stream source"]
        end

        subgraph PUB["Publication (sections 5, 6)"]
            SNAP["As-of snapshot"]
            ENG["Tick engine"]
            PUBL["Publisher"]
        end

        REG["Formula registry<br/>(section 7)"]
    end

    EXT["Polled sources<br/>YouTube RSS, Deezer, Wikipedia, Bluesky search"]
    WSS["Bluesky live stream"]

    PLAN -- "row in jobs" --> DB
    DB -- "due Job record" --> WORK
    WORK -- "HTTP GET" --> EXT
    EXT -- "JSON / XML body" --> WORK
    WSS -- "JSON messages, ~40 per second" --> STRM
    WORK -- "raw_responses + observations rows" --> DB
    STRM -- "raw_responses + observations rows" --> DB

    DB[("SQLite database<br/>(section 4)")]

    DB -- "observation rows" --> SNAP
    SNAP -- "Snapshot record" --> ENG
    REG -- "FormulaSpec + function" --> ENG
    ENG -- "IndexTick record" --> PUBL
    PUBL -- "index_values + index_inputs rows" --> DB
    PUBL -- "one JSON line per tick" --> FEED["ticks.jsonl + latest.json<br/>official feed"]
    PUBL -- "one JSON line per tick" --> FAST["indicative/ticks.jsonl<br/>fast feed, optional"]

    DB -. "replay re-reads everything (section 8)" .-> SNAP
```

Read it as two halves that only meet in the database:

- **Collection** writes observations. It knows nothing about formulas or ticks.
- **Publication** reads observations. It knows nothing about HTTP, retries or rate limits.

That separation is why a source can be swapped by editing one config block, and why a
formula can be tested on history without collecting anything again.

## 2. Collection by polling

### 2a. What a job is, and its life

A job is one row in the `jobs` table: "collect source S for artist A, due at time T".
The table has a unique constraint on (source, artist, scheduled time), so the same
collection cannot be created twice, whatever restarts happen.

```mermaid
stateDiagram-v2
    [*] --> PENDING: planner creates the slot
    PENDING --> LEASED: worker takes it (lease has an expiry)
    LEASED --> DONE: values stored, or stored as unusable
    LEASED --> PENDING: transient failure, retry after backoff
    LEASED --> PENDING: rate limited, whole source pauses
    LEASED --> PENDING: lease expired (worker died)
    LEASED --> FAILED: attempts used up, permanent error, or deadline passed
    PENDING --> FAILED: deadline passed before it could run
    DONE --> [*]
    FAILED --> [*]
```

A FAILED job still writes observation rows, with status FAILED and **no value**. A gap is
recorded as a gap. The database refuses a row that has a value without a usable status,
or a usable status without a value, so a failure can never become the number 0.

### 2b. One attempt, step by step

```mermaid
sequenceDiagram
    participant W as Worker
    participant G as Gate (rate limit, quota, breaker)
    participant A as Source adapter
    participant X as External API
    participant D as SQLite

    W->>D: lease the due job (PENDING → LEASED)
    W->>A: fetch(artist, now, gate)
    A->>G: acquire("search")
    Note over G: token bucket per source,<br/>daily quota per call kind,<br/>circuit breaker.<br/>All three are stored in SQLite,<br/>so they survive a restart.
    G-->>A: allowed (or raises RateLimited / QuotaExhausted)
    A->>X: HTTP GET
    X-->>A: JSON or XML body
    A-->>W: FetchResult record
    Note over W: A sudden 0 where the last value<br/>was clearly not 0 is fetched again.<br/>If the two answers disagree,<br/>the result is stored as INVALID.
    W->>D: one transaction: raw_responses row,<br/>one observations row per metric,<br/>job → DONE
```

What the adapter hands back, the `FetchResult` record (in memory):

| Field | Meaning |
|---|---|
| `status` | OK, TRUNCATED (hit a result cap, lower bound), PARTIAL (pages missing), INVALID (unexpected shape) |
| `metrics` | `{"bluesky_posts": 74, "bluesky_likes": 276, ...}` |
| `request` | What was asked (URL, parameters), stored for investigation |
| `payload` | The part of the raw answer needed to recompute the metrics |
| `latency` | How long the calls took |
| `window_end` | Optional: the moment the data describes, when that is not "now" (Wikipedia's daily figure) |

How errors map to behaviour:

| Adapter raises | Worker does |
|---|---|
| `TransientError` (timeout, 5xx) | Retry this job with growing, jittered delay. Counts toward the circuit breaker |
| `RateLimited` (429) | Pause the whole source for the stated time. Does not use up an attempt |
| `QuotaExhausted` | Pause the source until the quota day resets |
| `PermanentError` (other 4xx) | Fail the job now, alert |
| Anything else (a bug) | Treated as a failed attempt of that one job, with an alert. The loop keeps running |

### 2c. When fetches happen relative to a tick

```mermaid
flowchart LR
    S["T − lead<br/>safety fetch"] --> R["T − refresh lead<br/>late fetch (optional)"] --> T["T<br/>tick uses the newest value<br/>that was available before T"]
```

The safety fetch leaves room for retries. The late fetch makes the data fresh. No rule
chooses between them: the snapshot (section 5) takes the newest one that arrived
in time.

## 3. Collection by stream

A stream source has no jobs. A background thread reads the stream; the main loop turns
what it read into ordinary observations on a timer.

```mermaid
flowchart TD
    WS["Bluesky stream<br/>WebSocket, JSON message per post"] --> RD

    subgraph THREAD["Reader thread"]
        RD["parse message"] --> M{"text mentions<br/>an artist?"}
        M -- yes --> Q["queue of StreamPost records<br/>(artist, post address, created time)"]
        M -- no --> POS["only advance the stream position<br/>(sequence number, stream time)"]
    end

    SEED["Bluesky search API<br/>once at start: the previous 24 hours"] -- "JSON" --> WIN

    subgraph MAIN["Main loop, every 30 s, 5 s before each half minute"]
        Q -- "drain" --> WIN["per-artist window<br/>post address → created time<br/>(in memory)"]
        WIN --> CNT["drop posts older than 24 h,<br/>count the rest"]
        CNT --> OBS["write raw_responses row (the new posts)<br/>and observations row (the count)"]
    end

    OBS --> DB[("SQLite")]
    RD -. "connection lost: reconnect from the last<br/>sequence number; repeats are ignored<br/>because posts are keyed by address" .-> WS
```

Two details matter:

- The observation's `window_end` is the **stream's own time** of its last message. If the
  stream stalls, inputs get older and the normal CARRIED and HALTED rules apply.
- Because the output is ordinary observation rows, nothing downstream knows or cares
  whether a source is polled or streamed.

## 4. Storage

One SQLite file. Tables marked *append-only* have database triggers that reject UPDATE
and DELETE; a correction is always a new row. The diagram shows the main columns only.

```mermaid
erDiagram
    jobs ||--o{ raw_responses : "attempts produce"
    jobs ||--o{ observations : "produces"
    raw_responses ||--o{ observations : "parsed into"
    formulas ||--o{ runs : "is run as"
    formulas ||--o{ promotions : "becomes live at"
    runs ||--o{ index_values : "publishes"
    index_values ||--o{ index_inputs : "used"
    observations ||--o{ index_inputs : "is the input"

    jobs {
        int job_id PK
        text source
        text artist
        text scheduled_at "unique with source, artist"
        text deadline
        text status "PENDING LEASED DONE FAILED"
        int attempts
        text run_after
        text lease_until
        text last_error
    }
    raw_responses {
        int raw_id PK
        int job_id FK
        int attempt
        text fetched_at
        text request_json "canonical JSON"
        text payload_json "canonical JSON"
        text payload_hash "sha256 of payload_json"
    }
    observations {
        int obs_id PK
        int job_id FK
        int raw_id FK
        text source
        text artist
        text metric
        real value "NULL unless status is usable"
        text status "OK TRUNCATED PARTIAL INVALID FAILED"
        text scheduled_at "when collection was due"
        text window_end "the moment the value describes"
        text available_at "when the pipeline had it"
        text detail
    }
    formulas {
        text formula_id PK
        text formula_hash "sha256 of function, version, params"
        text function "dotted path to the code"
        text code_version
        text config_json "the parameters"
        text parent_id
    }
    promotions {
        int promotion_id PK
        text formula_id FK
        text effective_at "first tick that uses it"
        text level_jump_json
    }
    runs {
        int run_id PK
        text formula_id FK
        text formula_hash
        text mode "LIVE SHADOW BACKTEST INDICATIVE"
        text policy_json "age thresholds in force"
        text git_commit
        text data_fingerprint
    }
    index_values {
        int value_id PK
        int run_id FK
        text artist
        text tick_at "unique with run, artist, revision"
        int revision "0 = original, higher = correction"
        real value "NULL when HALTED or NOT_READY"
        text status "OK CARRIED HALTED NOT_READY"
        text components_json
        text state_json
        text flags_json
        text published_at
    }
    index_inputs {
        int value_id FK
        text metric
        int obs_id FK
        real value
        int age_seconds
        int carried
    }
```

Not drawn: `source_state` (pause, breaker and token-bucket state per source) and
`quota_usage` (calls spent per quota day). These two are ordinary mutable tables.

Append-only: `raw_responses`, `observations`, `formulas`, `promotions`, `index_values`,
`index_inputs`.

The chain `index_values → index_inputs → observations → raw_responses` is the lineage:
from any published number you can walk back to the exact bytes a source returned.
[data_flow.png](data_flow.png) draws that chain for the real-data profile, with the
metrics each formula uses.

## 5. Lining sources up in time: the snapshot

Sources report on different schedules, and data arrives after the moment it describes.
Every observation therefore carries three times:

| Time | Question it answers |
|---|---|
| `scheduled_at` | When was this collection due? |
| `window_end` | What moment does this value describe? |
| `available_at` | When did the pipeline actually have it? |

One rule turns these into "what did we know at tick T". It is the only way anything reads
observations: live publishing, shadow runs, backtests and replay all call it.

```mermaid
flowchart TD
    Q["snapshot(artist, T)"] --> F["For each metric, keep observations with<br/>a usable status (OK or TRUNCATED)<br/>and window_end ≤ T<br/>and available_at &lt; T (strictly before)"]
    F --> P["Per metric, pick the latest window_end<br/>(ties: latest available_at, then highest id)"]
    P --> S["Snapshot record<br/>{metric → Observation}"]
```

`available_at` is compared strictly so that a value arriving at exactly T is never used
at T. Otherwise the result would depend on whether the collector or the publisher ran
first in that instant, and a later replay could disagree with what was published.

Example at the 20:15 tick for one artist:

```mermaid
gantt
    dateFormat HH:mm
    axisFormat %H:%M
    title Which observation each input comes from at the 20:15 tick
    section Bluesky (polling, every 15 min)
    collected 20:12, used          :done, 20:12, 3m
    section YouTube (hourly)
    collected 19:55, used          :done, 19:55, 20m
    section Deezer (daily)
    collected 18:37, used          :done, 18:37, 98m
    section Tick
    20:15 tick                     :milestone, 20:15, 0m
```

Wikipedia, the fourth live input, is left out of the chart: its figure is daily and
usually more than a day old.

## 6. Computing and publishing one tick

```mermaid
flowchart TD
    T["Tick at T, for one artist"] --> SN["snapshot(artist, T)<br/>→ Snapshot record"]
    SN --> A{"Every required<br/>metric present?"}
    A -- "no" --> NR["NOT_READY<br/>no value"]
    A -- "yes" --> B{"Any input older than<br/>its halt threshold?"}
    B -- "yes" --> H["HALTED<br/>no value, alert"]
    B -- "no" --> C{"Any input older than<br/>its carried threshold?"}
    C -- "yes" --> CA["CARRIED<br/>value published, flagged"]
    C -- "no" --> OK["OK"]
    CA --> FN
    OK --> FN["formula.compute(snapshot, previous state, params)<br/>→ FormulaResult: value, components, state"]
    FN --> TK["IndexTick record"]
    NR --> TK
    H --> TK
    TK --> W1["1. one transaction: index_values row<br/>+ one index_inputs row per input<br/>(this is the commit point)"]
    W1 --> W2["2. append the same tick as one JSON line to ticks.jsonl,<br/>rewrite latest.json"]
```

Rules worth knowing:

- Age of an input = `T − window_end`. Thresholds are per source, in `sources.yaml`.
- A missing input never changes the weights of the others. The index is carried, halted
  or not ready; it is never quietly recomputed from fewer inputs.
- The database write is the commit. If the process dies between step 1 and step 2, the
  next start sends the missing lines to the feed, in order. The feed can lag the
  database; it can never contain something the database does not.
- A correction is a new `index_values` row with a higher `revision` that points at the
  row it supersedes.

One published tick, as it appears on a line of `ticks.jsonl`:

```json
{
  "artist": "cameron_winter",
  "tick_at": "2026-12-12T20:15:00Z",
  "value": 805.74,
  "status": "OK",
  "flags": [],
  "formula_id": "live_v1",
  "formula_hash": "ddd96bd9…",
  "components": {"bluesky_posts": 99.97, "deezer_fans": 131.23,
                 "wikipedia_views": 198.08, "youtube_channel_views": 376.46},
  "inputs": [
    {"metric": "bluesky_posts", "value": 27.0, "age_seconds": 160,
     "carried": false, "obs_id": 133, "obs_status": "OK"},
    {"metric": "deezer_fans", "value": 6303.0, "age_seconds": 5873, "…": "…"}
  ],
  "run_id": 1, "revision": 0, "published_at": "2026-12-12T20:15:00Z"
}
```

### Official and indicative values

```mermaid
flowchart LR
    DB[("observations")] --> O["Official tick<br/>every 15 min<br/>run mode LIVE"] --> OF["ticks.jsonl"]
    DB --> I["Indicative tick<br/>every 60 s, optional<br/>run mode INDICATIVE"] --> IF["indicative/ticks.jsonl"]
```

Same snapshot rule, same formula, same storage, different interval and a separate feed.

## 7. Formulas: versions, test runs and promotion

A formula is a pure function in code plus a YAML file of parameters.

```mermaid
flowchart TD
    Y["formulas/baseline_ema_v1.yaml<br/>id, function path, params, parent"] -- "YAML" --> L["load + validate"]
    C["formulas.py, formulas_extra.py<br/>pure function + code_version"] --> L
    PIN["formula_pins.json<br/>hash of each function's source"] -. "refuses code that changed<br/>without a new code_version" .-> L
    L --> H["formula_hash = sha256 of<br/>canonical JSON {function, code_version, params}"]
    H --> R[("formulas table<br/>immutable: same id with a<br/>different hash is refused")]

    R --> BT["backtest<br/>over stored history"]
    R --> SH["shadow<br/>beside live, on the same snapshots"]
    BT --> RUNS[("runs table<br/>mode, formula hash, thresholds,<br/>git commit, data fingerprint")]
    SH --> RUNS
    RUNS --> CMP["compare two runs<br/>volatility, largest move, response lag,<br/>cost to move the index"]
    CMP --> PR["promote (dry run by default)<br/>→ promotions row with effective_at"]
    PR --> LIVE["From effective_at on,<br/>live ticks use the new formula<br/>under a new run"]
```

Why each piece exists:

- **Hash**: every published value records the hash, so "which exact formula made this
  number" always has an answer.
- **Pins**: catch the case where someone edits the function but forgets to bump the
  version.
- **Runs**: every series of values, live or experimental, is a recorded run, so two
  experiments are never confused.
- **Promotions**: changing the live formula is a dated row, not a deploy. History before
  `effective_at` is untouched.

## 8. Replay

```mermaid
flowchart TD
    V["For every row in index_values"] --> A["Take its stored inputs (index_inputs),<br/>its formula version, and the previous state"]
    A --> B["Run the formula again"]
    B --> C{"Equal to the<br/>published value?<br/>(exact, not approximate)"}
    C -- "no" --> M1["replay mismatch"]
    V --> D["Recompute snapshot(artist, tick time)<br/>from the observations table"]
    D --> E{"Same observations<br/>as were recorded?"}
    E -- "no" --> M2["snapshot mismatch"]
```

- A **replay mismatch** means the calculation is not reproducible: code changed without
  a new version, or depends on something not stored.
- A **snapshot mismatch** means the inputs seen at the time differ from what the rule
  gives now: data was changed, or a value was used before it was available.

Both must be zero. `index explain <artist> <time>` prints the same lineage for a single
value, down to the stored raw response.

## 9. The event loop: one code path for live and simulated time

```mermaid
flowchart TD
    START["Runtime.run()"] --> CHK{"clock.now ≥ end?"}
    CHK -- "yes" --> STOP["stop"]
    CHK -- "no" --> CYC["Ask each process to do what is due now:<br/>scheduler (create jobs, fire ticks, stream emits),<br/>worker (run due jobs)"]
    CYC --> ANY{"Anything done?"}
    ANY -- "yes" --> CHK
    ANY -- "no" --> MODE{"mode"}
    MODE -- "LIVE" --> SL["sleep 0.5 s,<br/>read the wall clock"] --> CHK
    MODE -- "BACKTEST" --> JMP["jump the clock to the<br/>next scheduled event"] --> CHK
```

Everything takes the time from the injected clock, never from the system. So the
simulated week in the tests and a real run execute the same code; only the clock differs.
At equal times, collection runs before publishing (publishing has a later priority).

## 10. Separate processes

The single loop of section 9 is used for simulation, where exact repeatability matters.
In operation, collection and publishing are separate operating-system processes. They
pass nothing to each other directly: everything goes through the database.

```mermaid
flowchart TD
    UP["index up (supervisor)<br/>starts children, restarts on failure,<br/>stops all on a signal"]
    UP -- "starts" --> C1
    UP -- "starts" --> C2
    UP -- "starts" --> PB

    subgraph C1["collector-1 (index collect)"]
        direction TB
        P1["job planner"] --- W1["worker"] --- S1["stream<br/>(holds the stream lease)"] --- H1["heartbeat"]
    end
    subgraph C2["collector-2 (index collect)"]
        direction TB
        P2["job planner"] --- W2["worker"] --- S2["stream<br/>(idle, no lease)"] --- H2["heartbeat"]
    end
    subgraph PB["publisher-1 (index publish)"]
        direction TB
        L["publish loop<br/>(holds the publisher lease)"] --- H3["heartbeat"]
    end

    C1 -- "jobs, raw_responses, observations<br/>processes row: heartbeat, watermark<br/>leases row" --> DB[("SQLite, WAL mode<br/>one writer at a time,<br/>others wait up to 10 s")]
    C2 -- "same" --> DB
    DB -- "observations<br/>watermarks of live collectors" --> PB
    PB -- "index_values, index_inputs<br/>processes row, leases row" --> DB
    PB -- "JSON lines" --> F["feeds"]
```

The extra tables this needs:

| Table | Columns | Purpose |
|---|---|---|
| `processes` | name, role, pid, started_at, heartbeat_at, watermark, detail | Who is alive, and each collector's watermark |
| `leases` | name, holder, acquired_at, expires_at | Work only one process may do: `publisher`, `stream:<source>` |
| `settings` | key, value (JSON) | The shared clock, when it is accelerated |
| `alerts` | at, process, text | Alerts from every process, readable by `index status` |

`jobs` gains `lease_owner`, the collector that ran the job.

### 10a. The watermark

The snapshot rule uses rows with `available_at < T`. With two processes, this can go
wrong without care:

```mermaid
sequenceDiagram
    participant C as Collector
    participant D as Database
    participant P as Publisher
    Note over C,P: Without a watermark
    C->>D: begin write, row stamped T − 1
    P->>D: at T: read snapshot (row not visible yet)
    P->>D: publish tick T without the row
    C->>D: commit
    Note over D: A later replay of tick T sees the row.<br/>Published value and replay disagree.
```

Two rules prevent it:

1. **A row is stamped when it is committed.** In a live run `available_at` is read from
   the clock inside the write transaction (`Clock.stamp`), after the database's write
   lock is held. The clock of a process never goes backwards.
2. **Each collector states a watermark W** in its `processes` row every loop turn, in
   its own write transaction: "nothing I commit from now on is stamped before W".

```mermaid
sequenceDiagram
    participant C as Collector
    participant D as Database
    participant P as Publisher
    Note over C,P: With a watermark
    C->>D: begin write, row stamped T − 1
    P->>D: at T: collector's watermark is T − 2, so wait
    C->>D: commit
    C->>D: heartbeat: watermark = T
    P->>D: watermark ≥ T: read snapshot (row visible)
    P->>D: publish tick T, as of T
```

- A collector whose heartbeat is older than 10 seconds is treated as dead and not waited
  for. Whatever it was writing was rolled back, and if it returns its next stamp is later.
- A collector that is alive but silent, for example in a long fetch, is waited for at
  most `publish_grace_seconds` (2). That is safe because a fetch is never made inside a
  write transaction, so it cannot be holding back an old stamp.
- Times are stored in whole seconds. "Stamped before T" therefore means "committed
  before the second T began".

### 10b. Leases

```mermaid
stateDiagram-v2
    [*] --> Free
    Free --> HeldByA: A acquires (expires in 10 s)
    HeldByA --> HeldByA: A renews every 3 s
    HeldByA --> Free: A releases on a clean stop
    HeldByA --> Expired: A dies or stalls
    Expired --> HeldByB: B acquires
    HeldByB --> HeldByB: B renews
```

When a process finds its renewal refused, another has taken over, and it stops the
leased work at once: a collector stops reading the stream and forgets its window; a
publisher stands by. A new stream holder loads the last 24 hours from the search API
before it writes a value.

### 10c. Claims between collectors

| Shared thing | How two collectors stay out of each other's way |
|---|---|
| Creating a job | Unique (source, artist, scheduled time): the second insert is ignored |
| Running a job | The claim is `UPDATE … WHERE status = 'PENDING'`. One row changes for the winner, none for the loser, who skips the job. Every later write to the job names the status it expects in the same way, and a mismatch undoes that worker's whole transaction |
| A dead worker's job | Its lease on the job runs out; any worker takes it back |
| Rate limit and quota | The token bucket and the quota counter are database rows, read and written in one transaction |
| First collection at start | Skipped for a source and artist that already has a job within its last cadence |

### 10d. A publisher that was down

```mermaid
flowchart TD
    S["Publisher starts or takes over the lease"] --> F["Open the feed files, find the last line sent,<br/>send any stored values that are missing"]
    F --> L["Last official tick stored = L"]
    L --> M{"Ticks between L and now?"}
    M -- "yes (up to 96)" --> C["Compute each from the snapshot as of its own time.<br/>Same value as would have been published then.<br/>published_at records that it is late."]
    M -- "no" --> N["Continue with the next tick"]
    C --> N
```

### 10e. The accelerated clock

`index up --speed 600` stores a clock in `settings`: a real moment, the clock time at
that moment, and the speed. Every process started against the database reads the same
accelerated time, so real, concurrent processes can run a simulated day in minutes. The
tests use this to kill processes in the middle of a run. Intervals that are about
process liveness (heartbeat, lease, grace period) are scaled with the speed, so they
keep the same length in real time.

## 11. Where each part lives

| Part | File |
|---|---|
| Records passed around | `attention_index/models.py`, `interfaces.py` |
| Config loading | `config.py`, `config/` |
| Tables and append-only triggers | `store.py` |
| Event loop and clock | `runtime.py` |
| Job planning, worker, limits | `scheduler.py`, `worker.py`, `ratelimit.py`, `collector.py` |
| Source adapters | `adapters/` (`http.py` is the one place that touches the network for polling) |
| Stream source | `adapters/bluesky_stream.py` |
| Snapshot rule | `snapshot.py` |
| Tick status and computation | `engine.py` |
| Publishing, feeds, catch-up, corrections | `publisher.py`, `destination.py` |
| Formulas, registry, runs, comparison | `formulas.py`, `formulas_extra.py`, `formula_pins.json`, `registry.py`, `runs.py`, `metrics.py` |
| Replay and explain | `replay.py` |
| Freshness report | `freshness.py` |
| Heartbeats, watermarks, leases, shared clock | `coordination.py` |
| Supervisor and status report | `supervisor.py`, `status.py` |
| Wiring and commands | `app.py`, `cli.py` |

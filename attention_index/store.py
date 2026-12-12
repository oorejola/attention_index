import contextlib
import datetime
import json
import sqlite3

from attention_index.models import Observation, ObsStatus
from attention_index.util.jsonutil import canonical_json, sha256_hex
from attention_index.util.timeutil import from_iso, to_iso

# Every timestamp column holds a fixed-width UTC ISO string (see util/timeutil.py).
_BUSY_TIMEOUT_MS = 10000

# Tables used only to coordinate processes. See coordination.py.
_COORDINATION_SCHEMA = """
CREATE TABLE IF NOT EXISTS processes (
    name          TEXT PRIMARY KEY,
    role          TEXT    NOT NULL,
    pid           INTEGER NOT NULL,
    started_at    TEXT    NOT NULL,
    -- NULL once the process has stopped cleanly.
    heartbeat_at  TEXT,
    -- A collector commits no observation with available_at earlier than this.
    watermark     TEXT,
    detail        TEXT
);

CREATE TABLE IF NOT EXISTS leases (
    name         TEXT PRIMARY KEY,
    holder       TEXT NOT NULL,
    acquired_at  TEXT NOT NULL,
    expires_at   TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS settings (
    key    TEXT PRIMARY KEY,
    value  TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS alerts (
    alert_id  INTEGER PRIMARY KEY,
    at        TEXT NOT NULL,
    process   TEXT NOT NULL,
    text      TEXT NOT NULL
);
"""

_SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs (
    job_id        INTEGER PRIMARY KEY,
    source        TEXT    NOT NULL,
    artist        TEXT    NOT NULL,
    scheduled_at  TEXT    NOT NULL,
    deadline      TEXT    NOT NULL,
    status        TEXT    NOT NULL,
    attempts      INTEGER NOT NULL DEFAULT 0,
    run_after     TEXT    NOT NULL,
    lease_until   TEXT,
    lease_owner   TEXT,
    last_error    TEXT,
    created_at    TEXT    NOT NULL,
    finished_at   TEXT,
    -- A collection slot can only ever exist once, so a duplicate job is impossible.
    UNIQUE (source, artist, scheduled_at)
);
CREATE INDEX IF NOT EXISTS jobs_due ON jobs (status, run_after);

CREATE TABLE IF NOT EXISTS quota_usage (
    source        TEXT    NOT NULL,
    kind          TEXT    NOT NULL,
    window_start  TEXT    NOT NULL,
    used          INTEGER NOT NULL,
    PRIMARY KEY (source, kind, window_start)
);

-- Per-source limiter and circuit-breaker state. Persisted so it survives a restart.
CREATE TABLE IF NOT EXISTS source_state (
    source                TEXT PRIMARY KEY,
    paused_until          TEXT,
    pause_reason          TEXT,
    consecutive_failures  INTEGER NOT NULL DEFAULT 0,
    breaker_open_until    TEXT,
    tokens                REAL,
    tokens_at             TEXT
);

CREATE TABLE IF NOT EXISTS raw_responses (
    raw_id        INTEGER PRIMARY KEY,
    job_id        INTEGER,
    source        TEXT    NOT NULL,
    artist        TEXT    NOT NULL,
    attempt       INTEGER NOT NULL,
    fetched_at    TEXT    NOT NULL,
    request_json  TEXT    NOT NULL,
    payload_json  TEXT    NOT NULL,
    payload_hash  TEXT    NOT NULL
);

CREATE TABLE IF NOT EXISTS observations (
    obs_id                  INTEGER PRIMARY KEY,
    job_id                  INTEGER,
    raw_id                  INTEGER,
    source                  TEXT    NOT NULL,
    artist                  TEXT    NOT NULL,
    metric                  TEXT    NOT NULL,
    value                   REAL,
    status                  TEXT    NOT NULL,
    scheduled_at            TEXT    NOT NULL,
    window_end              TEXT    NOT NULL,
    available_at            TEXT    NOT NULL,
    estimated_availability  INTEGER NOT NULL DEFAULT 0,
    detail                  TEXT,
    -- A value exists exactly when the status is usable. A failure is never a number.
    CHECK ((status IN ('OK', 'TRUNCATED')) = (value IS NOT NULL))
);
CREATE INDEX IF NOT EXISTS observations_asof
    ON observations (artist, metric, window_end, available_at);

CREATE TABLE IF NOT EXISTS formulas (
    formula_id    TEXT PRIMARY KEY,
    formula_hash  TEXT NOT NULL,
    function      TEXT NOT NULL,
    code_version  TEXT NOT NULL,
    config_json   TEXT NOT NULL,
    parent_id     TEXT,
    author        TEXT,
    notes         TEXT,
    created_at    TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS runs (
    run_id            INTEGER PRIMARY KEY,
    formula_id        TEXT    NOT NULL,
    formula_hash      TEXT    NOT NULL,
    mode              TEXT    NOT NULL,
    start_at          TEXT,
    end_at            TEXT,
    parent_run_id     INTEGER,
    data_fingerprint  TEXT,
    policy_json       TEXT,
    git_commit        TEXT,
    created_at        TEXT    NOT NULL,
    metrics_json      TEXT
);

CREATE TABLE IF NOT EXISTS index_values (
    value_id             INTEGER PRIMARY KEY,
    run_id               INTEGER NOT NULL,
    artist               TEXT    NOT NULL,
    tick_at              TEXT    NOT NULL,
    revision             INTEGER NOT NULL DEFAULT 0,
    supersedes_value_id  INTEGER,
    formula_id           TEXT    NOT NULL,
    formula_hash         TEXT    NOT NULL,
    value                REAL,
    status               TEXT    NOT NULL,
    components_json      TEXT    NOT NULL,
    state_json           TEXT    NOT NULL,
    flags_json           TEXT    NOT NULL,
    published_at         TEXT    NOT NULL,
    -- One value per run, artist, tick and revision: a tick cannot be published twice.
    UNIQUE (run_id, artist, tick_at, revision),
    CHECK ((status IN ('OK', 'CARRIED')) = (value IS NOT NULL))
);

-- Lineage: the exact observation rows behind each published value.
CREATE TABLE IF NOT EXISTS index_inputs (
    value_id     INTEGER NOT NULL,
    metric       TEXT    NOT NULL,
    obs_id       INTEGER NOT NULL,
    value        REAL    NOT NULL,
    obs_status   TEXT    NOT NULL,
    age_seconds  INTEGER NOT NULL,
    carried      INTEGER NOT NULL,
    PRIMARY KEY (value_id, metric)
);

-- Which formula is live from when. The live formula at T is the row with the latest
-- effective_at <= T.
CREATE TABLE IF NOT EXISTS promotions (
    promotion_id     INTEGER PRIMARY KEY,
    formula_id       TEXT NOT NULL,
    effective_at     TEXT NOT NULL,
    created_at       TEXT NOT NULL,
    level_jump_json  TEXT,
    notes            TEXT
);
"""

_APPEND_ONLY_TABLES = (
    'raw_responses',
    'observations',
    'formulas',
    'index_values',
    'index_inputs',
    'promotions',
)

_OBSERVATION_COLUMNS = (
    'obs_id, job_id, raw_id, source, artist, metric, value, status, scheduled_at, '
    'window_end, available_at, estimated_availability, detail'
)


def _append_only_triggers() -> str:
    statements = []
    for table in _APPEND_ONLY_TABLES:
        for action in ('UPDATE', 'DELETE'):
            statements.append(
                f'CREATE TRIGGER IF NOT EXISTS {table}_no_{action.lower()} '
                f'BEFORE {action} ON {table} BEGIN '
                f"SELECT RAISE(ABORT, '{table} is append-only'); END;"
            )
    return '\n'.join(statements)


def observation_from_row(row) -> Observation:
    return Observation(
        row[0],
        row[1],
        row[2],
        row[3],
        row[4],
        row[5],
        row[6],
        ObsStatus(row[7]),
        from_iso(row[8]),
        from_iso(row[9]),
        from_iso(row[10]),
        bool(row[11]),
        row[12],
    )


class Store:
    # path may be ':memory:' for tests.
    def __init__(self, path: str):
        self._path = path
        # Autocommit mode: transactions are opened explicitly by transaction().
        self._conn = sqlite3.connect(path, isolation_level=None)
        # Several processes share the file. A writer that finds it locked waits for the
        # other writer instead of failing.
        self._conn.execute(f'PRAGMA busy_timeout = {_BUSY_TIMEOUT_MS}')
        self._conn.execute('PRAGMA foreign_keys = ON')
        if path != ':memory:':
            self._conn.execute('PRAGMA journal_mode = WAL')
        self._conn.executescript(_SCHEMA)
        self._conn.executescript(_COORDINATION_SCHEMA)
        self._conn.executescript(_append_only_triggers())
        self._add_missing_columns()
        self._depth = 0

    # Databases made before a column existed get it added. Two processes may try at
    # once; the loser's attempt fails harmlessly because the column is already there.
    def _add_missing_columns(self):
        columns = []
        for row in self._conn.execute('PRAGMA table_info(jobs)').fetchall():
            columns.append(row[1])
        if 'lease_owner' not in columns:
            try:
                self._conn.execute('ALTER TABLE jobs ADD COLUMN lease_owner TEXT')
            except sqlite3.OperationalError:
                return

    @property
    def conn(self) -> sqlite3.Connection:
        return self._conn

    @property
    def path(self) -> str:
        return self._path

    @property
    def observation_columns(self) -> str:
        return _OBSERVATION_COLUMNS

    def close(self):
        self._conn.close()

    # All writes that must succeed or fail together go inside one transaction block.
    # Blocks may nest; only the outermost one commits or rolls back.
    @contextlib.contextmanager
    def transaction(self):
        if self._depth == 0:
            self._conn.execute('BEGIN IMMEDIATE')
        self._depth += 1
        try:
            yield self._conn
        except BaseException:
            self._depth -= 1
            if self._depth == 0:
                self._conn.execute('ROLLBACK')
            raise
        self._depth -= 1
        if self._depth == 0:
            self._conn.execute('COMMIT')

    def insert_raw_response(
        self,
        job_id: int | None,
        source: str,
        artist: str,
        attempt: int,
        fetched_at: datetime.datetime,
        request: dict,
        payload: dict,
    ) -> int:
        payload_json = canonical_json(payload)
        cursor = self._conn.execute(
            'INSERT INTO raw_responses (job_id, source, artist, attempt, fetched_at, '
            'request_json, payload_json, payload_hash) VALUES (?, ?, ?, ?, ?, ?, ?, ?)',
            (
                job_id,
                source,
                artist,
                attempt,
                to_iso(fetched_at),
                canonical_json(request),
                payload_json,
                sha256_hex(payload_json),
            ),
        )
        return cursor.lastrowid

    def insert_observation(self, obs: Observation) -> int:
        cursor = self._conn.execute(
            'INSERT INTO observations (job_id, raw_id, source, artist, metric, value, '
            'status, scheduled_at, window_end, available_at, estimated_availability, '
            'detail) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)',
            (
                obs.job_id,
                obs.raw_id,
                obs.source,
                obs.artist,
                obs.metric,
                obs.value,
                obs.status.value,
                to_iso(obs.scheduled_at),
                to_iso(obs.window_end),
                to_iso(obs.available_at),
                int(obs.estimated_availability),
                obs.detail,
            ),
        )
        return cursor.lastrowid

    def get_observation(self, obs_id: int) -> Observation:
        row = self._conn.execute(
            f'SELECT {_OBSERVATION_COLUMNS} FROM observations WHERE obs_id = ?',
            (obs_id,),
        ).fetchone()
        if row is None:
            raise KeyError(f'observation {obs_id} not found')
        return observation_from_row(row)

    def get_raw_response(self, raw_id: int) -> dict:
        row = self._conn.execute(
            'SELECT raw_id, job_id, source, artist, attempt, fetched_at, request_json, '
            'payload_json, payload_hash FROM raw_responses WHERE raw_id = ?',
            (raw_id,),
        ).fetchone()
        if row is None:
            raise KeyError(f'raw response {raw_id} not found')
        return {
            'raw_id': row[0],
            'job_id': row[1],
            'source': row[2],
            'artist': row[3],
            'attempt': row[4],
            'fetched_at': row[5],
            'request': json.loads(row[6]),
            'payload': json.loads(row[7]),
            'payload_hash': row[8],
        }

import datetime
import json
import subprocess
import typing

from attention_index.interfaces import FormulaSpec
from attention_index.models import RunMode, TickStatus
from attention_index.snapshot import snapshot
from attention_index.store import Store
from attention_index.util.jsonutil import canonical_json, sha256_hex
from attention_index.util.timeutil import (
    from_iso,
    from_iso_or_none,
    to_iso,
    to_iso_or_none,
)

_RUN_COLUMNS = (
    'run_id, formula_id, formula_hash, mode, start_at, end_at, parent_run_id, '
    'data_fingerprint, policy_json, git_commit, created_at, metrics_json'
)

# The latest revision of each tick of one run and artist, in tick order.
_SERIES_SQL = """
SELECT tick_at, value, status, components_json, state_json FROM (
    SELECT tick_at, value, status, components_json, state_json,
           ROW_NUMBER() OVER (
               PARTITION BY tick_at ORDER BY revision DESC, value_id DESC
           ) AS rank
    FROM index_values
    WHERE run_id = ? AND artist = ?
)
WHERE rank = 1
ORDER BY tick_at
"""


class RunRecord(typing.NamedTuple):
    run_id: int
    formula_id: str
    formula_hash: str
    mode: RunMode
    start_at: datetime.datetime | None
    end_at: datetime.datetime | None
    # For example the live run a shadow run or backtest is compared against.
    parent_run_id: int | None
    data_fingerprint: str | None
    # Staleness and carry-forward settings the run was made with.
    policy: dict | None
    git_commit: str | None
    created_at: datetime.datetime
    # None until the run is finished.
    metrics: dict | None


class SeriesPoint(typing.NamedTuple):
    tick_at: datetime.datetime
    # None when status is HALTED or NOT_READY.
    value: float | None
    status: TickStatus


class TickDetail(typing.NamedTuple):
    tick_at: datetime.datetime
    value: float | None
    status: TickStatus
    components: dict[str, float]
    state: dict


class RunNotFoundError(KeyError):
    pass


def _json_or_none(value: dict | None) -> str | None:
    if value is None:
        return None
    return canonical_json(value)


def _loads_or_none(text: str | None) -> dict | None:
    if text is None:
        return None
    return json.loads(text)


def _run_from_row(row) -> RunRecord:
    return RunRecord(
        row[0],
        row[1],
        row[2],
        RunMode(row[3]),
        from_iso_or_none(row[4]),
        from_iso_or_none(row[5]),
        row[6],
        row[7],
        _loads_or_none(row[8]),
        row[9],
        from_iso(row[10]),
        _loads_or_none(row[11]),
    )


# git_commit is passed in (see the git_commit helper) so that this stays free of I/O
# other than the insert.
def create_run(
    store: Store,
    spec: FormulaSpec,
    mode: RunMode,
    now: datetime.datetime,
    start_at: datetime.datetime | None = None,
    end_at: datetime.datetime | None = None,
    parent_run_id: int | None = None,
    policy: dict | None = None,
    git_commit: str | None = None,
) -> int:
    cursor = store.conn.execute(
        'INSERT INTO runs (formula_id, formula_hash, mode, start_at, end_at, '
        'parent_run_id, policy_json, git_commit, created_at) '
        'VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)',
        (
            spec.formula_id,
            spec.formula_hash,
            mode.value,
            to_iso_or_none(start_at),
            to_iso_or_none(end_at),
            parent_run_id,
            _json_or_none(policy),
            git_commit,
            to_iso(now),
        ),
    )
    return cursor.lastrowid


def finish_run(store: Store, run_id: int, metrics: dict, data_fingerprint: str | None):
    cursor = store.conn.execute(
        'UPDATE runs SET metrics_json = ?, data_fingerprint = ? WHERE run_id = ?',
        (canonical_json(metrics), data_fingerprint, run_id),
    )
    if cursor.rowcount != 1:
        raise RunNotFoundError(f'run {run_id} not found')


def get_run(store: Store, run_id: int) -> RunRecord:
    row = store.conn.execute(
        f'SELECT {_RUN_COLUMNS} FROM runs WHERE run_id = ?', (run_id,)
    ).fetchone()
    if row is None:
        raise RunNotFoundError(f'run {run_id} not found')
    return _run_from_row(row)


def list_runs(
    store: Store, formula_id: str | None = None, mode: RunMode | None = None
) -> list[RunRecord]:
    conditions = []
    arguments = []
    if formula_id is not None:
        conditions.append('formula_id = ?')
        arguments.append(formula_id)
    if mode is not None:
        conditions.append('mode = ?')
        arguments.append(mode.value)
    sql = f'SELECT {_RUN_COLUMNS} FROM runs'
    if conditions:
        sql += ' WHERE ' + ' AND '.join(conditions)
    sql += ' ORDER BY run_id'
    runs = []
    for row in store.conn.execute(sql, arguments).fetchall():
        runs.append(_run_from_row(row))
    return runs


# A hash over every observation that a tick T with start_at <= T <= end_at could have
# been given by the as-of rule in snapshot.py (window_end <= T and available_at < T,
# usable status):
#   - rows that fall or arrive inside the range, and
#   - for each artist and metric, the row already selected at start_at, which is carried
#     into the range. Any older row can never be selected again.
# None for start_at means from the beginning, None for end_at means no upper limit.
# The hash covers the content of the rows, not their obs_id, so a store rebuilt from the
# same data gives the same fingerprint.
def data_fingerprint(
    store: Store,
    start_at: datetime.datetime | None,
    end_at: datetime.datetime | None,
) -> str:
    conditions = ["status IN ('OK', 'TRUNCATED')"]
    arguments = []
    if start_at is not None:
        conditions.append('(window_end >= ? OR available_at >= ?)')
        arguments.append(to_iso(start_at))
        arguments.append(to_iso(start_at))
    if end_at is not None:
        conditions.append('window_end <= ? AND available_at < ?')
        arguments.append(to_iso(end_at))
        arguments.append(to_iso(end_at))
    sql = f'SELECT {store.observation_columns} FROM observations WHERE ' + ' AND '.join(
        conditions
    )
    selected = {}
    for row in store.conn.execute(sql, arguments).fetchall():
        selected[row[0]] = row
    if start_at is not None:
        artists = store.conn.execute(
            'SELECT DISTINCT artist FROM observations ORDER BY artist'
        ).fetchall()
        columns = store.observation_columns
        for (artist,) in artists:
            carried = snapshot(store, artist, start_at)
            for metric in sorted(carried.observations):
                obs_id = carried.observations[metric].obs_id
                selected[obs_id] = store.conn.execute(
                    f'SELECT {columns} FROM observations WHERE obs_id = ?', (obs_id,)
                ).fetchone()
    rows = []
    for obs_id in sorted(selected):
        row = selected[obs_id]
        # artist, metric, window_end, available_at, source, status, value
        rows.append([row[4], row[5], row[9], row[10], row[3], row[7], row[6]])
    rows.sort(key=canonical_json)
    return sha256_hex(canonical_json(rows))


# The current commit, or None outside a git repository or without git. Read-only.
def git_commit(directory: str | None = None) -> str | None:
    try:
        completed = subprocess.run(
            ['git', 'rev-parse', 'HEAD'],
            cwd=directory,
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    if completed.returncode != 0:
        return None
    commit = completed.stdout.strip()
    if not commit:
        return None
    return commit


def read_details(store: Store, run_id: int, artist: str) -> list[TickDetail]:
    details = []
    for row in store.conn.execute(_SERIES_SQL, (run_id, artist)).fetchall():
        details.append(
            TickDetail(
                from_iso(row[0]),
                row[1],
                TickStatus(row[2]),
                json.loads(row[3]),
                json.loads(row[4]),
            )
        )
    return details


# (tick_at, value, status) for the latest revision of each tick, ordered by tick.
def read_series(store: Store, run_id: int, artist: str) -> list[SeriesPoint]:
    series = []
    for detail in read_details(store, run_id, artist):
        series.append(SeriesPoint(detail.tick_at, detail.value, detail.status))
    return series

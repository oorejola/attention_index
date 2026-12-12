import math
import typing

from attention_index.store import Store
from attention_index.util.timeutil import from_iso


class Spread(typing.NamedTuple):
    count: int
    median: float
    high: float
    maximum: float


class ChangeRate(typing.NamedTuple):
    source: str
    metric: str
    pairs: int
    changed: int


class FreshnessReport(typing.NamedTuple):
    run_id: int | None
    # Seconds between the moment an input describes and the tick that used it.
    input_age: dict[str, Spread]
    # Seconds from a job's scheduled time until its values were available, retries
    # included. This is what lead_seconds has to cover.
    collection_seconds: dict[str, Spread]
    retried_jobs: dict[str, int]
    changes: list[ChangeRate]


# Nearest-rank percentile of a sorted list.
def percentile(ordered: list[float], fraction: float) -> float:
    rank = math.ceil(fraction * len(ordered))
    rank = max(rank, 1)
    return ordered[rank - 1]


def spread(values: list[float], high_fraction: float) -> Spread:
    ordered = sorted(values)
    return Spread(
        len(ordered),
        percentile(ordered, 0.5),
        percentile(ordered, high_fraction),
        ordered[-1],
    )


def _spreads(grouped: dict[str, list[float]], high_fraction: float) -> dict[str, Spread]:
    result = {}
    for key in sorted(grouped):
        result[key] = spread(grouped[key], high_fraction)
    return result


def _input_age(store: Store, run_id: int) -> dict[str, Spread]:
    rows = store.conn.execute(
        'SELECT o.source, i.age_seconds FROM index_inputs i '
        'JOIN index_values v ON v.value_id = i.value_id '
        'JOIN observations o ON o.obs_id = i.obs_id '
        'WHERE v.run_id = ? AND v.revision = 0 ORDER BY i.value_id, i.metric',
        (run_id,),
    ).fetchall()
    grouped = {}
    for source, age in rows:
        grouped.setdefault(source, []).append(float(age))
    return _spreads(grouped, 0.95)


def _collection_seconds(store: Store) -> dict[str, Spread]:
    rows = store.conn.execute(
        'SELECT j.source, j.scheduled_at, MAX(o.available_at) FROM jobs j '
        'JOIN observations o ON o.job_id = j.job_id '
        "WHERE o.status IN ('OK', 'TRUNCATED') "
        'GROUP BY j.job_id ORDER BY j.job_id'
    ).fetchall()
    grouped = {}
    for source, scheduled_at, available_at in rows:
        seconds = (from_iso(available_at) - from_iso(scheduled_at)).total_seconds()
        grouped.setdefault(source, []).append(seconds)
    return _spreads(grouped, 0.99)


def _retried_jobs(store: Store) -> dict[str, int]:
    rows = store.conn.execute(
        'SELECT source, SUM(attempts > 1) FROM jobs GROUP BY source ORDER BY source'
    ).fetchall()
    result = {}
    for source, retried in rows:
        result[source] = int(retried or 0)
    return result


# How often a source's value differed from its previous collection. A source that
# rarely changes gains nothing from being polled faster.
def _changes(store: Store) -> list[ChangeRate]:
    rows = store.conn.execute(
        'SELECT source, metric, artist, value FROM observations '
        "WHERE status IN ('OK', 'TRUNCATED') "
        'ORDER BY source, metric, artist, window_end, available_at, obs_id'
    ).fetchall()
    counts = {}
    previous_key = None
    previous_value = None
    for source, metric, artist, value in rows:
        key = (source, metric, artist)
        pair = counts.setdefault((source, metric), [0, 0])
        if key == previous_key:
            pair[0] += 1
            if value != previous_value:
                pair[1] += 1
        previous_key = key
        previous_value = value
    result = []
    for source, metric in sorted(counts):
        pairs, changed = counts[(source, metric)]
        result.append(ChangeRate(source, metric, pairs, changed))
    return result


def _live_run_id(store: Store) -> int | None:
    row = store.conn.execute(
        "SELECT run_id FROM runs WHERE mode = 'LIVE' ORDER BY run_id DESC LIMIT 1"
    ).fetchone()
    if row is None:
        row = store.conn.execute(
            'SELECT run_id FROM runs ORDER BY run_id DESC LIMIT 1'
        ).fetchone()
    if row is None:
        return None
    return row[0]


def freshness(store: Store, run_id: int | None = None) -> FreshnessReport:
    if run_id is None:
        run_id = _live_run_id(store)
    input_age = {}
    if run_id is not None:
        input_age = _input_age(store, run_id)
    return FreshnessReport(
        run_id,
        input_age,
        _collection_seconds(store),
        _retried_jobs(store),
        _changes(store),
    )


def _seconds(value: float) -> str:
    if value >= 7200:
        return f'{value / 3600:.1f}h'
    if value >= 100:
        return f'{value:.0f}s'
    return f'{value:.1f}s'


def format_freshness(report: FreshnessReport) -> str:
    lines = []
    lines.append(f'Age of each input when a tick used it (run {report.run_id})')
    lines.append(f'  {"source":<10} {"inputs":>6} {"median":>8} {"p95":>8} {"max":>8}')
    for source, item in report.input_age.items():
        lines.append(
            f'  {source:<10} {item.count:>6} {_seconds(item.median):>8} '
            f'{_seconds(item.high):>8} {_seconds(item.maximum):>8}'
        )
    lines.append('')
    lines.append('Time from scheduled start until values were available (with retries)')
    lines.append(
        f'  {"source":<10} {"jobs":>6} {"median":>8} {"p99":>8} {"max":>8} {"retried":>8}'
    )
    for source, item in report.collection_seconds.items():
        lines.append(
            f'  {source:<10} {item.count:>6} {_seconds(item.median):>8} '
            f'{_seconds(item.high):>8} {_seconds(item.maximum):>8} '
            f'{report.retried_jobs.get(source, 0):>8}'
        )
    lines.append('')
    lines.append('How often a value differed from the previous collection')
    lines.append(f'  {"source":<10} {"metric":<26} {"changed":>12}')
    for item in report.changes:
        shown = 'one sample'
        if item.pairs > 0:
            percent = 100.0 * item.changed / item.pairs
            shown = f'{item.changed}/{item.pairs} {percent:.0f}%'
        lines.append(f'  {item.source:<10} {item.metric:<26} {shown:>12}')
    return '\n'.join(lines)

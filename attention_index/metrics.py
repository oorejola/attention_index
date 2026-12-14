import datetime
import math
import typing

from attention_index import registry, runs
from attention_index.formulas import MissingMetricError
from attention_index.interfaces import FormulaFunction
from attention_index.models import Snapshot, TickStatus
from attention_index.snapshot import snapshot as snapshot_as_of
from attention_index.store import Store
from attention_index.util.timeutil import to_iso, to_iso_or_none

# A series is a sequence of (tick_at, value, status) in tick order, as returned by
# runs.read_series. value is None for ticks that were not published. The functions over
# series are pure. Changes are measured between consecutive published ticks, so a halted
# tick in between does not count as a move to or from zero.

# Below 2**53, so value + extra is still exact in a float.
_MAX_EXTRA = 10**15


class LargestMove(typing.NamedTuple):
    abs_change: float
    change: float
    # The tick at which the move landed.
    tick_at: datetime.datetime


class TickCounts(typing.NamedTuple):
    ticks: int
    published: int
    halted: int
    not_ready: int


class ResponseLag(typing.NamedTuple):
    # Last published value before the jump, and the level the series settled at.
    pre_level: float
    post_level: float
    # Seconds from the jump until the series first covered 50% and 90% of the move.
    # None if it never did.
    lag_50_seconds: float | None
    lag_90_seconds: float | None


class ManipulationCost(typing.NamedTuple):
    metric: str
    points: float
    # Smallest whole number added to the metric that moves the value by at least
    # `points`. None if the metric cannot move the value that far.
    extra: int | None
    base_value: float
    moved_value: float | None
    # True if the formula has memory. Then `extra` is the cost of moving the value at
    # this one tick, given the previous state, not the cost of a lasting move.
    stateful: bool
    note: str


def _published(series) -> list[tuple[datetime.datetime, float]]:
    points = []
    for point in series:
        if point[1] is not None:
            points.append((point[0], point[1]))
    return points


def _changes(series) -> list[tuple[datetime.datetime, float]]:
    points = _published(series)
    changes = []
    for index in range(1, len(points)):
        changes.append((points[index][0], points[index][1] - points[index - 1][1]))
    return changes


# Population standard deviation of tick-to-tick changes. None with no changes.
def tick_volatility(series) -> float | None:
    changes = _changes(series)
    if not changes:
        return None
    total = 0.0
    for _, change in changes:
        total += change
    mean = total / len(changes)
    squares = 0.0
    for _, change in changes:
        squares += (change - mean) ** 2
    return math.sqrt(squares / len(changes))


# The first one wins if two moves are equally large.
def largest_move(series) -> LargestMove | None:
    best = None
    for tick_at, change in _changes(series):
        if best is None or abs(change) > best.abs_change:
            best = LargestMove(abs(change), change, tick_at)
    return best


def tick_counts(series) -> TickCounts:
    published = 0
    halted = 0
    not_ready = 0
    for point in series:
        if point[1] is not None:
            published += 1
        elif point[2] == TickStatus.HALTED:
            halted += 1
        elif point[2] == TickStatus.NOT_READY:
            not_ready += 1
    return TickCounts(len(series), published, halted, not_ready)


def mean_level(series) -> float | None:
    points = _published(series)
    if not points:
        return None
    total = 0.0
    for _, value in points:
        total += value
    return total / len(points)


def _lag_seconds(points, jump_at, pre_level, post_level, fraction) -> float | None:
    move = post_level - pre_level
    for tick_at, value in points:
        if tick_at < jump_at:
            continue
        # Dividing by the move makes this work for jumps up and down.
        if (value - pre_level) / move >= fraction:
            return (tick_at - jump_at).total_seconds()
    return None


# jump_at is the time of a real jump in the inputs. The pre-jump level is the last
# published value before jump_at. The post-jump level is the last published value of the
# series, or the last one at or before settle_at if given. None if either level is
# missing or there was no move.
def response_lag(
    series,
    jump_at: datetime.datetime,
    settle_at: datetime.datetime | None = None,
) -> ResponseLag | None:
    points = _published(series)
    pre_level = None
    post_level = None
    for tick_at, value in points:
        if tick_at < jump_at:
            pre_level = value
        elif settle_at is None or tick_at <= settle_at:
            post_level = value
    if pre_level is None or post_level is None or post_level == pre_level:
        return None
    return ResponseLag(
        pre_level,
        post_level,
        _lag_seconds(points, jump_at, pre_level, post_level, 0.5),
        _lag_seconds(points, jump_at, pre_level, post_level, 0.9),
    )


# components_list holds one components dict per tick (components_json). The result is
# metric -> the share of that metric's component in the sum of components, averaged over
# the ticks that have components.
def contribution_shares(components_list) -> dict[str, float]:
    sums = {}
    counted = 0
    for components in components_list:
        total = 0.0
        for metric in sorted(components):
            total += components[metric]
        if not components or total == 0:
            continue
        counted += 1
        for metric in sorted(components):
            sums[metric] = sums.get(metric, 0.0) + components[metric] / total
    shares = {}
    for metric in sorted(sums):
        shares[metric] = sums[metric] / counted
    return shares


def _with_extra(snapshot: Snapshot, metric: str, extra: int) -> Snapshot:
    observations = dict(snapshot.observations)
    obs = observations[metric]
    observations[metric] = obs._replace(value=obs.value + extra)
    return snapshot._replace(observations=observations)


# How much of `metric` must be added to move the value by `points`. Found by calling the
# formula on modified snapshots, so it works for any formula that rises with the metric.
def manipulation_cost(
    function: FormulaFunction,
    params: dict,
    snapshot: Snapshot,
    prev_state: dict | None = None,
    points: float = 10.0,
    metric: str = 'reddit_posts',
) -> ManipulationCost:
    if points <= 0:
        raise ValueError('points must be positive')
    if prev_state is None:
        prev_state = {}
    base = function.compute(snapshot, prev_state, params)
    stateful = base.state != prev_state
    if not stateful:
        note = 'stateless formula: the move is immediate and lasts while the input does'
    elif prev_state:
        note = (
            'stateful formula: this is the cost of moving the value by that much at the '
            'next tick alone, given the previous state'
        )
    else:
        note = (
            'stateful formula with no previous state: this is the first tick, where the '
            'value has no memory yet'
        )
    if metric not in snapshot.observations or snapshot.observations[metric].value is None:
        return ManipulationCost(
            metric, points, None, base.value, None, stateful, f'{metric} is not an input'
        )

    def moved(extra: int) -> float:
        return function.compute(
            _with_extra(snapshot, metric, extra), prev_state, params
        ).value

    high = 1
    while moved(high) - base.value < points:
        high *= 2
        if high > _MAX_EXTRA:
            return ManipulationCost(
                metric,
                points,
                None,
                base.value,
                None,
                stateful,
                f'{metric} cannot move the value by {points:g} points; ' + note,
            )
    low = high // 2
    # moved(low) is below the target (or low is 0), moved(high) reaches it.
    while high - low > 1:
        middle = (low + high) // 2
        if moved(middle) - base.value >= points:
            high = middle
        else:
            low = middle
    return ManipulationCost(metric, points, high, base.value, moved(high), stateful, note)


# ---- Comparing two runs ----------------------------------------------------------------


def _run_summary(run: runs.RunRecord) -> dict:
    return {
        'run_id': run.run_id,
        'formula_id': run.formula_id,
        'formula_hash': run.formula_hash,
        'mode': run.mode.value,
        'start_at': to_iso_or_none(run.start_at),
        'end_at': to_iso_or_none(run.end_at),
        'data_fingerprint': run.data_fingerprint,
    }


# The cost at the last published tick of the run, with the inputs that tick had and the
# state left by the published tick before it.
def _cost_at_last_tick(store, run, artist, details, points) -> dict | None:
    last = None
    prev_state = {}
    for detail in details:
        if detail.value is None:
            continue
        if last is not None:
            prev_state = last.state
        last = detail
    if last is None:
        return None
    try:
        spec = registry.get_spec(store, run.formula_id)
        function = registry.resolve_function(spec.function)
        snapshot = snapshot_as_of(store, artist, last.tick_at)
        # Reported for the input with the smallest count: in a logarithmic index that
        # is where one extra unit moves the value most.
        smallest = None
        for metric in sorted(function.required_metrics(spec.params)):
            obs = snapshot.observations.get(metric)
            if obs is None or obs.value is None:
                continue
            if smallest is None or obs.value < snapshot.observations[smallest].value:
                smallest = metric
        if smallest is None:
            return None
        cost = manipulation_cost(
            function, spec.params, snapshot, prev_state, points, smallest
        )
    except (registry.FormulaError, MissingMetricError) as error:
        return {'at': to_iso(last.tick_at), 'extra': None, 'note': str(error)}
    return {
        'at': to_iso(last.tick_at),
        'metric': cost.metric,
        'points': cost.points,
        'extra': cost.extra,
        'stateful': cost.stateful,
        'note': cost.note,
    }


def _run_metrics(store, run, artist, jump_at, points) -> dict:
    details = runs.read_details(store, run.run_id, artist)
    series = []
    components_list = []
    for detail in details:
        series.append((detail.tick_at, detail.value, detail.status))
        if detail.value is not None:
            components_list.append(detail.components)
    counts = tick_counts(series)
    move = largest_move(series)
    move_dict = None
    if move is not None:
        move_dict = {
            'abs_change': move.abs_change,
            'change': move.change,
            'tick_at': to_iso(move.tick_at),
        }
    lag_dict = None
    if jump_at is not None:
        lag = response_lag(series, jump_at)
        if lag is not None:
            lag_dict = lag._asdict()
    return {
        'ticks': counts.ticks,
        'published': counts.published,
        'halted': counts.halted,
        'not_ready': counts.not_ready,
        'mean_level': mean_level(series),
        'tick_volatility': tick_volatility(series),
        'largest_move': move_dict,
        'response_lag': lag_dict,
        'contribution': contribution_shares(components_list),
        'manipulation_cost': _cost_at_last_tick(store, run, artist, details, points),
    }


# jump_at: the time of a known real jump in the inputs. Without it no response lag is
# reported. The result holds only JSON values, so it can be stored with finish_run.
def compare_runs(
    store: Store,
    run_a: int,
    run_b: int,
    artists: list[str],
    jump_at: datetime.datetime | None = None,
    points: float = 10.0,
) -> dict:
    record_a = runs.get_run(store, run_a)
    record_b = runs.get_run(store, run_b)
    same_data = None
    if record_a.data_fingerprint is not None and record_b.data_fingerprint is not None:
        same_data = record_a.data_fingerprint == record_b.data_fingerprint
    formula_diff = None
    try:
        formula_diff = registry.diff_specs(
            registry.get_spec(store, record_a.formula_id),
            registry.get_spec(store, record_b.formula_id),
        )
    except registry.FormulaNotFoundError:
        pass
    per_artist = {}
    for artist in artists:
        per_artist[artist] = {
            'a': _run_metrics(store, record_a, artist, jump_at, points),
            'b': _run_metrics(store, record_b, artist, jump_at, points),
        }
    return {
        'run_a': _run_summary(record_a),
        'run_b': _run_summary(record_b),
        # None when a run has no fingerprint, so it is unknown.
        'same_data': same_data,
        'formula_diff': formula_diff,
        'jump_at': to_iso_or_none(jump_at),
        'points': points,
        'artists': per_artist,
    }


def _text(value) -> str:
    if value is None:
        return '-'
    if isinstance(value, float):
        return f'{value:.3f}'
    return str(value)


def _nested(metrics: dict, key: str, field: str):
    if metrics[key] is None:
        return None
    return metrics[key].get(field)


def _artist_rows(a: dict, b: dict, points: float) -> list[tuple[str, str, str]]:
    rows = []
    for key in ('ticks', 'published', 'halted', 'not_ready', 'mean_level'):
        rows.append((key, _text(a[key]), _text(b[key])))
    rows.append(
        ('tick_volatility', _text(a['tick_volatility']), _text(b['tick_volatility']))
    )
    for label, key, field in (
        ('largest_move', 'largest_move', 'abs_change'),
        ('largest_move_at', 'largest_move', 'tick_at'),
        ('lag_50_seconds', 'response_lag', 'lag_50_seconds'),
        ('lag_90_seconds', 'response_lag', 'lag_90_seconds'),
    ):
        rows.append((label, _text(_nested(a, key, field)), _text(_nested(b, key, field))))
    for metric in sorted(set(a['contribution']) | set(b['contribution'])):
        rows.append(
            (
                f'share {metric}',
                _text(a['contribution'].get(metric)),
                _text(b['contribution'].get(metric)),
            )
        )
    rows.append((f'smallest input for +{points:g}', _cost_text(a), _cost_text(b)))
    return rows


def _cost_text(run: dict) -> str:
    extra = _nested(run, 'manipulation_cost', 'extra')
    if extra is None:
        return '-'
    text = f'{extra} {_nested(run, "manipulation_cost", "metric")}'
    if _nested(run, 'manipulation_cost', 'stateful'):
        text += ' (next tick)'
    return text


def _run_line(label: str, run: dict) -> str:
    return (
        f'{label}: run {run["run_id"]}  {run["formula_id"]}  {run["mode"]}  '
        f'hash {run["formula_hash"][:12]}'
    )


def format_comparison(result: dict) -> str:
    run_a = result['run_a']
    run_b = result['run_b']
    header = (
        'metric',
        f'A: run {run_a["run_id"]} {run_a["formula_id"]}',
        f'B: run {run_b["run_id"]} {run_b["formula_id"]}',
    )
    sections = []
    widths = [len(header[0]), len(header[1]), len(header[2])]
    for artist in result['artists']:
        metrics = result['artists'][artist]
        rows = _artist_rows(metrics['a'], metrics['b'], result['points'])
        sections.append((artist, rows))
        for row in rows:
            for index in range(3):
                widths[index] = max(widths[index], len(row[index]))

    def line(cells) -> str:
        text = (
            f'{cells[0]:<{widths[0]}}  {cells[1]:>{widths[1]}}  {cells[2]:>{widths[2]}}'
        )
        return text.rstrip()

    same_data = 'unknown'
    if result['same_data'] is True:
        same_data = 'yes'
    elif result['same_data'] is False:
        same_data = 'NO'
    lines = [
        _run_line('A', run_a),
        _run_line('B', run_b),
        f'same data: {same_data}',
    ]
    if result['jump_at'] is not None:
        lines.append(f'jump at: {result["jump_at"]}')
    if result['formula_diff'] is not None:
        lines.append('formula change: ' + registry.format_diff(result['formula_diff']))
    rule = '-' * (widths[0] + widths[1] + widths[2] + 4)
    for artist, rows in sections:
        lines.append('')
        lines.append(f'artist: {artist}')
        lines.append(line(header))
        lines.append(rule)
        for row in rows:
            lines.append(line(row))
    notes = []
    for artist, _ in sections:
        for side in ('a', 'b'):
            cost = result['artists'][artist][side]['manipulation_cost']
            if cost is not None and cost.get('note') and cost['note'] not in notes:
                notes.append(cost['note'])
    if notes:
        lines.append('')
        for note in notes:
            lines.append(f'note: {note}')
    return '\n'.join(lines)

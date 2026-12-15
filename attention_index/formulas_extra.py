import math

from attention_index.formulas import MissingMetricError
from attention_index.interfaces import FormulaFunction
from attention_index.models import FormulaResult, Snapshot
from attention_index.util.timeutil import from_iso, to_iso

# Formula shapes beyond the weighted log. Like attention_index/formulas.py, every
# function is pure in (snapshot, prev_state, params) and is pinned in formula_pins.json.


def _weight_metrics(params: dict) -> frozenset:
    return frozenset(params['weights'])


def _observation(formula: str, snapshot: Snapshot, metric: str):
    obs = snapshot.observations.get(metric)
    if obs is None or obs.value is None:
        raise MissingMetricError(formula, metric)
    return obs


def _total(components: dict[str, float]) -> float:
    total = 0.0
    for name in sorted(components):
        total += components[name]
    return total


def _hours_since(snapshot: Snapshot, prev_state: dict, formula: str) -> float:
    elapsed = snapshot.as_of - from_iso(prev_state['last_tick'])
    hours = elapsed.total_seconds() / 3600.0
    if hours < 0:
        raise ValueError(
            f'{formula}: tick {to_iso(snapshot.as_of)} is before the previous tick '
            f'{prev_state["last_tick"]}; ticks must be processed in order'
        )
    return hours


def _decay(hours: float, half_life_hours: float) -> float:
    return 1.0 - 2.0 ** (-hours / half_life_hours)


# components[m] = scale * weight_m * ln(1 + x_m / divisor_m). A metric without a divisor
# is used as it is.
def _normalized_log_components(formula: str, snapshot: Snapshot, params: dict) -> dict:
    scale = params['scale']
    weights = params['weights']
    divisors = params.get('divisors', {})
    components = {}
    for metric in sorted(weights):
        x = _observation(formula, snapshot, metric).value / divisors.get(metric, 1.0)
        components[metric] = scale * weights[metric] * math.log1p(x)
    return components


# The shape of Forum's published method: each input is divided by a constant, logged and
# weighted, and the sum is smoothed with a half-life in hours.
def _normalized_log_ema(
    snapshot: Snapshot, prev_state: dict, params: dict
) -> FormulaResult:
    components = _normalized_log_components('normalized_log_ema', snapshot, params)
    raw = _total(components)
    if not prev_state:
        ema = raw
    else:
        hours = _hours_since(snapshot, prev_state, 'normalized_log_ema')
        alpha = _decay(hours, params['half_life_hours'])
        ema = prev_state['ema'] + alpha * (raw - prev_state['ema'])
    state = {'ema': ema, 'last_tick': to_iso(snapshot.as_of), 'raw': raw}
    return FormulaResult(ema, components, state)


# Time-weighted average of the published raw value over the last window_hours. A raw
# value counts from its own tick until the next one, so after a gap the old value is
# weighted for the whole gap and the newest value has no weight yet. components are
# those of the raw value.
def _weighted_log_twap(
    snapshot: Snapshot, prev_state: dict, params: dict
) -> FormulaResult:
    components = _normalized_log_components('weighted_log_twap', snapshot, params)
    raw = _total(components)
    now = snapshot.as_of
    window_seconds = params['window_hours'] * 3600.0
    if prev_state:
        _hours_since(snapshot, prev_state, 'weighted_log_twap')
    # Keep the points inside the window and the newest one before it, whose value was
    # still in force when the window opened.
    points = []
    for tick_iso, value in prev_state.get('points', []):
        if (now - from_iso(tick_iso)).total_seconds() >= window_seconds:
            points = []
        points.append([tick_iso, value])
    points.append([to_iso(now), raw])
    weighted = 0.0
    seconds = 0.0
    for index in range(len(points) - 1):
        until_now = (now - from_iso(points[index][0])).total_seconds()
        until_next = (now - from_iso(points[index + 1][0])).total_seconds()
        held = min(until_now, window_seconds) - until_next
        weighted += points[index][1] * held
        seconds += held
    if seconds > 0:
        average = weighted / seconds
    else:
        average = raw
    state = {'points': points, 'last_tick': to_iso(now), 'raw': raw}
    return FormulaResult(average, components, state)


def _median(values: list[float]) -> float:
    ordered = sorted(values)
    middle = len(ordered) // 2
    if len(ordered) % 2 == 1:
        return ordered[middle]
    return (ordered[middle - 1] + ordered[middle]) / 2.0


# Full weight up to stale_after hours old, then halved for every further stale_after.
def _freshness(snapshot: Snapshot, obs, stale_after_hours: float | None) -> float:
    if stale_after_hours is None:
        return 1.0
    age_hours = (snapshot.as_of - obs.window_end).total_seconds() / 3600.0
    if age_hours <= stale_after_hours:
        return 1.0
    return 2.0 ** (-(age_hours - stale_after_hours) / stale_after_hours)


# value = scale * (level + momentum).
#   level    = sum of weight_m * baseline_m, where baseline_m is a slow average of
#              ln(1 + x_m): what is normal for this artist.
#   score_m  = ln(1 + x_m) - baseline_m, optionally clipped to +/- clip.
#   momentum = (1 - median_share) * sum of weight_m * score_m
#              + median_share * total weight * median of the scores.
# Optional params: clip, median_share, and stale_after_hours (the score of an old input
# counts for less). With none of them the value equals the plain weighted log, to
# rounding. components[m] is metric m's part of the level and of both momentum terms.
def _baseline_momentum(
    snapshot: Snapshot, prev_state: dict, params: dict
) -> FormulaResult:
    formula = 'baseline_momentum'
    scale = params['scale']
    weights = params['weights']
    stale_after = params.get('stale_after_hours', {})
    clip = params.get('clip')
    median_share = params.get('median_share', 0.0)
    if prev_state:
        alpha = _decay(
            _hours_since(snapshot, prev_state, formula),
            params['baseline_half_life_hours'],
        )
    else:
        alpha = 0.0
    old_baselines = prev_state.get('baseline', {})
    baselines = {}
    scores = []
    components = {}
    for metric in sorted(weights):
        obs = _observation(formula, snapshot, metric)
        logged = math.log1p(obs.value)
        baseline = old_baselines.get(metric, logged)
        score = logged - baseline
        if clip is not None:
            score = max(-clip, min(clip, score))
        scores.append(score)
        fresh = _freshness(snapshot, obs, stale_after.get(metric))
        baselines[metric] = baseline + alpha * (logged - baseline)
        own = baseline + (1.0 - median_share) * fresh * score
        components[metric] = scale * weights[metric] * own
    if median_share > 0:
        agreed = median_share * _median(scores)
        for metric in sorted(weights):
            components[metric] += scale * weights[metric] * agreed
    state = {'baseline': baselines, 'last_tick': to_iso(snapshot.as_of)}
    return FormulaResult(_total(components), components, state)


NORMALIZED_LOG_EMA = FormulaFunction(
    'normalized_log_ema', '1', _normalized_log_ema, _weight_metrics
)

WEIGHTED_LOG_TWAP = FormulaFunction(
    'weighted_log_twap', '1', _weighted_log_twap, _weight_metrics
)

BASELINE_MOMENTUM = FormulaFunction(
    'baseline_momentum', '1', _baseline_momentum, _weight_metrics
)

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


# Time-weighted average of the raw value over the last window_hours. Each raw value
# counts for the time since the tick before it. components are those of the raw value.
def _weighted_log_twap(
    snapshot: Snapshot, prev_state: dict, params: dict
) -> FormulaResult:
    components = _normalized_log_components('weighted_log_twap', snapshot, params)
    raw = _total(components)
    now = snapshot.as_of
    window_seconds = params['window_hours'] * 3600.0
    if prev_state:
        _hours_since(snapshot, prev_state, 'weighted_log_twap')
    # The point exactly one window old is kept: it marks where the oldest value began.
    points = []
    for tick_iso, value in prev_state.get('points', []):
        if (now - from_iso(tick_iso)).total_seconds() <= window_seconds:
            points.append([tick_iso, value])
    points.append([to_iso(now), raw])
    weighted = 0.0
    seconds = 0.0
    for index in range(1, len(points)):
        began = from_iso(points[index - 1][0])
        held = (from_iso(points[index][0]) - began).total_seconds()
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


# Turns a running total into a gain per day. The rate is measured between successive
# observations (a fall counts as no gain) and smoothed with its own half-life. Returns
# (rate or None, new state); the rate is None until two observations have been seen.
def _gain_per_day(obs, previous: dict | None, half_life_hours: float):
    at = to_iso(obs.window_end)
    if previous is None:
        return None, {'value': obs.value, 'at': at, 'per_day': None}
    elapsed = (obs.window_end - from_iso(previous['at'])).total_seconds()
    if elapsed <= 0:
        return previous['per_day'], previous
    measured = max(0.0, obs.value - previous['value']) * 86400.0 / elapsed
    per_day = previous['per_day']
    if per_day is None:
        per_day = measured
    else:
        per_day += _decay(elapsed / 3600.0, half_life_hours) * (measured - per_day)
    return per_day, {'value': obs.value, 'at': at, 'per_day': per_day}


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
#   momentum = total weight * [(1 - median_share) * weighted mean of the scores
#              + median_share * median of the scores].
# Optional params: rate_metrics (running totals used as a gain per day), clip,
# median_share, stale_after_hours (an old input counts for less in the mean).
# With none of the options the value equals the plain weighted log.
def _baseline_momentum(
    snapshot: Snapshot, prev_state: dict, params: dict
) -> FormulaResult:
    formula = 'baseline_momentum'
    scale = params['scale']
    weights = params['weights']
    rate_metrics = params.get('rate_metrics', {})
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
    old_rates = prev_state.get('rate', {})
    baselines = {}
    rates = {}
    scores = {}
    fresh = {}
    components = {}
    for metric in sorted(weights):
        obs = _observation(formula, snapshot, metric)
        x = obs.value
        if metric in rate_metrics:
            x, rates[metric] = _gain_per_day(
                obs, old_rates.get(metric), rate_metrics[metric]
            )
            if x is None:
                continue
        logged = math.log1p(x)
        baseline = old_baselines.get(metric, logged)
        score = logged - baseline
        if clip is not None:
            score = max(-clip, min(clip, score))
        scores[metric] = score
        fresh[metric] = weights[metric] * _freshness(
            snapshot, obs, stale_after.get(metric)
        )
        baselines[metric] = baseline + alpha * (logged - baseline)
        components[metric] = scale * weights[metric] * baseline
    total_weight = 0.0
    fresh_weight = 0.0
    for metric in sorted(scores):
        total_weight += weights[metric]
        fresh_weight += fresh[metric]
    if fresh_weight > 0:
        for metric in sorted(scores):
            share = fresh[metric] * scores[metric] / fresh_weight
            components[metric] += scale * total_weight * (1.0 - median_share) * share
    if scores and median_share > 0:
        agreed = _median(list(scores.values()))
        components['agreement'] = scale * total_weight * median_share * agreed
    state = {'baseline': baselines, 'rate': rates, 'last_tick': to_iso(snapshot.as_of)}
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

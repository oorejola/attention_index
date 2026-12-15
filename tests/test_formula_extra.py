import copy
import datetime
import math

import pytest

from attention_index import registry
from attention_index.config import load_config
from attention_index.formulas import WEIGHTED_LOG, MissingMetricError
from attention_index.formulas_extra import (
    BASELINE_MOMENTUM,
    NORMALIZED_LOG_EMA,
    WEIGHTED_LOG_TWAP,
)
from attention_index.models import Observation, ObsStatus, Snapshot
from attention_index.util.timeutil import utc

T0 = utc(2026, 12, 1, 12, 0)
QUARTER = datetime.timedelta(minutes=15)
HOUR = datetime.timedelta(hours=1)
WEIGHTS = {'a': 0.4, 'b': 0.3, 'c': 0.3}


# ages: metric -> how long before as_of the value was measured.
def make_snapshot(as_of, values: dict, ages: dict | None = None) -> Snapshot:
    observations = {}
    for metric in sorted(values):
        measured = as_of
        if ages is not None and metric in ages:
            measured = as_of - ages[metric]
        observations[metric] = Observation(
            None, None, None, 'test', 'x', metric, values[metric], ObsStatus.OK,
            measured, measured, as_of, False, None,
        )  # fmt: skip
    return Snapshot('x', as_of, observations)


# Runs a formula over a list of value dicts, one tick apart, and returns the values.
def run_series(function, params, series, step=QUARTER, ages=None) -> list[float]:
    state = {}
    values = []
    for index, tick_values in enumerate(series):
        snapshot = make_snapshot(T0 + index * step, tick_values, ages)
        result = function.compute(snapshot, state, params)
        state = result.state
        values.append(result.value)
    return values


def momentum_params(**options) -> dict:
    params = {'scale': 100, 'weights': WEIGHTS, 'baseline_half_life_hours': 6}
    params.update(options)
    return params


@pytest.mark.parametrize('sources', ['sources.yaml', 'sources_stream.yaml'])
def test_every_live_formula_file_validates_against_the_live_sources(sources):
    config = load_config('config/live', sources)
    specs = registry.load_all('formulas/live')
    assert len(specs) == 8
    for spec in specs:
        registry.validate_spec(spec, config)


# ---- Forum's method -----------------------------------------------------


# The worked example in docs.forum.market/guide/mechanics: platform scores Y 6.26,
# R 5.52, X 5.27 and G 7.47 give a raw index of 62.6, and a previous value of 45.2
# becomes 45.69 half an hour later.
def test_normalized_log_ema_reproduces_the_worked_example_in_forums_docs():
    scores = {'g': 7.47, 'y': 6.26, 'r': 5.52, 'x': 5.27}
    values = {}
    for metric in sorted(scores):
        values[metric] = math.expm1(scores[metric])
    params = {
        'scale': 10,
        'weights': {'g': 0.30, 'y': 0.70 * 0.40, 'r': 0.70 * 0.30, 'x': 0.70 * 0.30},
        'half_life_hours': 12,
    }
    first = NORMALIZED_LOG_EMA.compute(make_snapshot(T0, values), {}, params)
    assert first.value == pytest.approx(62.6, abs=0.05)
    previous = {'ema': 45.2, 'last_tick': '2026-12-01T12:00:00Z', 'raw': 45.2}
    later = make_snapshot(T0 + datetime.timedelta(minutes=30), values)
    second = NORMALIZED_LOG_EMA.compute(later, previous, params)
    assert second.value == pytest.approx(45.69, abs=0.01)


def test_normalized_log_divides_a_metric_before_the_log():
    params = {
        'scale': 10,
        'weights': {'a': 1.0},
        'divisors': {'a': 96},
        'half_life_hours': 12,
    }
    result = NORMALIZED_LOG_EMA.compute(make_snapshot(T0, {'a': 480}), {}, params)
    assert result.value == pytest.approx(10 * math.log(1 + 480 / 96))


# ---- Time-weighted average -----------------------------------------------------


# A value counts from its own tick until the next, so a new level takes a full window
# to come through and has no weight at the tick it first appears.
def test_twap_is_the_average_of_the_last_hour():
    params = {'scale': 100, 'weights': {'a': 1.0}, 'window_hours': 1}
    low = 100 * math.log(1 + 10)
    high = 100 * math.log(1 + 50)
    series = [{'a': 10}] * 5 + [{'a': 50}] * 5
    values = run_series(WEIGHTED_LOG_TWAP, params, series)
    assert values[0] == pytest.approx(low)
    assert values[5] == pytest.approx(low)
    assert values[6] == pytest.approx(low + (high - low) / 4)
    assert values[7] == pytest.approx(low + (high - low) / 2)
    assert values[9] == pytest.approx(high)


def test_twap_after_a_skipped_tick_still_covers_the_whole_window():
    params = {'scale': 100, 'weights': {'a': 1.0}, 'window_hours': 1}
    state = {}
    # Minutes before the last tick. The tick at 60 is skipped, so the value from 75
    # was in force when the window opened.
    for minutes, value in ((90, 10), (75, 20), (45, 1000), (30, 10), (15, 10), (0, 10)):
        snapshot = make_snapshot(T0 - datetime.timedelta(minutes=minutes), {'a': value})
        result = WEIGHTED_LOG_TWAP.compute(snapshot, state, params)
        state = result.state
    expected = (15 * math.log(21) + 15 * math.log(1001) + 30 * math.log(11)) / 60
    assert result.value == pytest.approx(100 * expected)
    assert len(state['points']) == 5


# ---- Baseline and momentum -----------------------------------------------------


def test_momentum_with_no_options_equals_the_plain_weighted_log():
    series = [
        {'a': 1000, 'b': 50, 'c': 7},
        {'a': 1200, 'b': 20, 'c': 7},
        {'a': 900, 'b': 80, 'c': 9},
    ]
    values = run_series(BASELINE_MOMENTUM, momentum_params(), series)
    plain = run_series(WEIGHTED_LOG, {'scale': 100, 'weights': WEIGHTS}, series)
    assert values == pytest.approx(plain, rel=1e-12)


def test_clip_caps_what_one_input_can_add():
    series = [{'a': 100, 'b': 100, 'c': 100}, {'a': 100, 'b': 100_000, 'c': 100}]
    values = run_series(BASELINE_MOMENTUM, momentum_params(clip=0.2), series)
    assert values[1] - values[0] == pytest.approx(100 * 0.3 * 0.2)


def test_a_move_in_one_source_counts_half_and_a_move_in_all_counts_in_full():
    params = momentum_params(median_share=0.5)
    plain = {'scale': 100, 'weights': WEIGHTS}
    start = {'a': 100, 'b': 100, 'c': 100}
    alone = [start, {'a': 100, 'b': 200, 'c': 100}]
    together = [start, {'a': 200, 'b': 200, 'c': 200}]
    alone_move = run_series(BASELINE_MOMENTUM, params, alone)
    alone_plain = run_series(WEIGHTED_LOG, plain, alone)
    assert alone_move[1] - alone_move[0] == pytest.approx(
        0.5 * (alone_plain[1] - alone_plain[0])
    )
    assert run_series(BASELINE_MOMENTUM, params, together) == pytest.approx(
        run_series(WEIGHTED_LOG, plain, together)
    )


def test_a_sustained_move_passes_from_momentum_into_the_level():
    params = momentum_params(clip=0.2)
    series = [{'a': 100, 'b': 100, 'c': 100}] + [{'a': 100, 'b': 400, 'c': 100}] * 200
    values = run_series(BASELINE_MOMENTUM, params, series, step=HOUR)
    full = 100 * 0.3 * (math.log(401) - math.log(101))
    assert values[1] - values[0] == pytest.approx(100 * 0.3 * 0.2)
    assert values[-1] - values[0] == pytest.approx(full, rel=1e-6)


def test_components_are_per_metric_and_sum_to_the_value():
    params = momentum_params(clip=0.2, median_share=0.5, stale_after_hours={'b': 1})
    series = [{'a': 100, 'b': 100, 'c': 100}, {'a': 150, 'b': 400, 'c': 90}]
    state = {}
    for index, values in enumerate(series):
        snapshot = make_snapshot(T0 + index * QUARTER, values)
        result = BASELINE_MOMENTUM.compute(snapshot, state, params)
        state = result.state
    assert sorted(result.components) == ['a', 'b', 'c']
    assert sum(result.components.values()) == pytest.approx(result.value, rel=1e-13)


# Only the old input's own score is reduced: the other inputs count as before.
def test_an_old_input_counts_for_less_and_the_others_are_unchanged():
    start = {'a': 100, 'b': 100, 'c': 100}
    ages = {'b': datetime.timedelta(hours=3)}
    stale = momentum_params(stale_after_hours={'b': 1})
    b_moves = [start, {'a': 100, 'b': 400, 'c': 100}]
    fresh = run_series(BASELINE_MOMENTUM, momentum_params(), b_moves, ages=ages)
    aged = run_series(BASELINE_MOMENTUM, stale, b_moves, ages=ages)
    assert aged[1] - aged[0] == pytest.approx(0.25 * (fresh[1] - fresh[0]))
    a_moves = [start, {'a': 400, 'b': 100, 'c': 100}]
    assert run_series(BASELINE_MOMENTUM, stale, a_moves, ages=ages) == pytest.approx(
        run_series(BASELINE_MOMENTUM, momentum_params(), a_moves, ages=ages)
    )


@pytest.mark.parametrize(
    'function, change',
    [
        ('BASELINE_MOMENTUM', {'baseline_half_life_hours': None}),
        ('BASELINE_MOMENTUM', {'baseline_half_life_hours': 0}),
        ('BASELINE_MOMENTUM', {'clip': -0.1}),
        ('BASELINE_MOMENTUM', {'median_share': 7}),
        ('BASELINE_MOMENTUM', {'stale_after_hours': {'a': 0}}),
        ('BASELINE_MOMENTUM', {'stale_after_hours': {'typo': 1}}),
        ('WEIGHTED_LOG_TWAP', {'window_hours': None}),
        ('WEIGHTED_LOG_TWAP', {'window_hours': -1}),
        ('NORMALIZED_LOG_EMA', {'divisors': {'a': 0}}),
        ('NORMALIZED_LOG_EMA', {'half_life_hours': None}),
    ],
)
def test_unusable_params_are_rejected_at_registration(function, change):
    params = {
        'scale': 100,
        'weights': WEIGHTS,
        'baseline_half_life_hours': 6,
        'window_hours': 1,
        'half_life_hours': 12,
    }
    for key in sorted(change):
        if change[key] is None:
            del params[key]
        else:
            params[key] = change[key]
    spec = registry.make_spec(
        'candidate',
        'attention_index.formulas_extra.' + function,
        params,
        None,
        None,
        None,
    )
    with pytest.raises(registry.FormulaValidationError):
        registry.validate_spec(spec)


@pytest.mark.parametrize(
    'function, params',
    [
        (NORMALIZED_LOG_EMA, {'scale': 10, 'weights': WEIGHTS, 'half_life_hours': 12}),
        (WEIGHTED_LOG_TWAP, {'scale': 100, 'weights': WEIGHTS, 'window_hours': 1}),
        (
            BASELINE_MOMENTUM,
            momentum_params(clip=0.2, median_share=0.5, stale_after_hours={'a': 1}),
        ),
    ],
)
def test_extra_formulas_are_pure_and_refuse_a_missing_input(function, params):
    first = function.compute(make_snapshot(T0, {'a': 5, 'b': 6, 'c': 7}), {}, params)
    state = copy.deepcopy(first.state)
    snapshot = make_snapshot(T0 + QUARTER, {'a': 8, 'b': 9, 'c': 10})
    one = function.compute(snapshot, state, params)
    two = function.compute(snapshot, state, params)
    assert one == two
    assert state == first.state
    with pytest.raises(MissingMetricError):
        function.compute(make_snapshot(T0, {'a': 5, 'b': 6}), {}, params)

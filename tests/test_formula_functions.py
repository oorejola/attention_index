import copy
import datetime
import math

import pytest

from attention_index.formulas import WEIGHTED_LOG, WEIGHTED_LOG_EMA, MissingMetricError
from attention_index.models import Observation, ObsStatus, Snapshot
from attention_index.registry import load_spec
from attention_index.util.timeutil import to_iso, utc

T0 = utc(2026, 12, 1, 12, 0)
QUARTER = datetime.timedelta(minutes=15)


def make_snapshot(as_of, youtube=None, reddit=None, spotify=None) -> Snapshot:
    values = {
        'youtube_views': youtube,
        'reddit_posts': reddit,
        'spotify_followers': spotify,
    }
    observations = {}
    for metric in sorted(values):
        if values[metric] is None:
            continue
        observations[metric] = Observation(
            None, None, None, 'test', 'a', metric, values[metric], ObsStatus.OK,
            as_of, as_of, as_of, False, None,
        )  # fmt: skip
    return Snapshot('a', as_of, observations)


def v1_value(youtube, reddit, spotify) -> float:
    params = load_spec('formulas/baseline_v1.yaml').params
    snapshot = make_snapshot(T0, youtube, reddit, spotify)
    return WEIGHTED_LOG.compute(snapshot, {}, params).value


def test_baseline_v1_reproduces_the_definition():
    spec = load_spec('formulas/baseline_v1.yaml')
    assert spec.function == 'attention_index.formulas.WEIGHTED_LOG'
    result = WEIGHTED_LOG.compute(make_snapshot(T0, 1000, 50, 1_000_000), {}, spec.params)
    expected = 100 * (0.5 * math.log(1001) + 0.3 * math.log(51) + 0.2 * math.log(1000001))
    assert result.value == pytest.approx(expected, rel=1e-13, abs=0)
    assert result.components == pytest.approx(
        {
            'youtube_views': 100 * 0.5 * math.log(1001),
            'reddit_posts': 100 * 0.3 * math.log(51),
            'spotify_followers': 100 * 0.2 * math.log(1000001),
        },
        rel=1e-13,
    )
    assert sum(result.components.values()) == pytest.approx(result.value, rel=1e-13)
    assert result.state == {}
    assert WEIGHTED_LOG.required_metrics(spec.params) == frozenset(
        {'youtube_views', 'reddit_posts', 'spotify_followers'}
    )


def test_baseline_v1_documented_sensitivities():
    base = v1_value(1000, 5, 1_000_000)
    assert v1_value(1000, 50, 1_000_000) - base == pytest.approx(64.2, abs=0.05)
    assert v1_value(2000, 5, 1_000_000) - base == pytest.approx(34.7, abs=0.1)
    assert v1_value(1000, 5, 1_010_000) - base == pytest.approx(0.2, abs=0.005)


def test_stateless_formula_returns_the_state_it_was_given():
    params = load_spec('formulas/baseline_v1.yaml').params
    state = {'anything': 1}
    result = WEIGHTED_LOG.compute(make_snapshot(T0, 1000, 50, 1_000_000), state, params)
    assert result.state == {'anything': 1}


@pytest.mark.parametrize(
    'spec_file, function, state',
    [
        ('formulas/baseline_v1.yaml', WEIGHTED_LOG, {}),
        ('formulas/baseline_weights_v2.yaml', WEIGHTED_LOG, {}),
        ('formulas/baseline_ema_v1.yaml', WEIGHTED_LOG_EMA, {}),
        (
            'formulas/baseline_ema_v1.yaml',
            WEIGHTED_LOG_EMA,
            {'ema': 700.0, 'last_tick': to_iso(T0 - QUARTER), 'raw': 690.0},
        ),
    ],
)
def test_compute_is_pure(spec_file, function, state):
    params = load_spec(spec_file).params
    snapshot = make_snapshot(T0, 1000, 50, 1_000_000)
    params_before = copy.deepcopy(params)
    state_before = copy.deepcopy(state)
    observations_before = dict(snapshot.observations)

    first = function.compute(snapshot, state, params)
    second = function.compute(snapshot, state, params)

    assert first == second
    assert first.value.hex() == second.value.hex()
    assert params == params_before
    assert state == state_before
    assert snapshot.observations == observations_before


def test_weight_order_in_the_config_does_not_change_the_value():
    params = load_spec('formulas/baseline_v1.yaml').params
    reordered = {'scale': params['scale'], 'weights': {}}
    for metric in reversed(list(params['weights'])):
        reordered['weights'][metric] = params['weights'][metric]
    snapshot = make_snapshot(T0, 1234, 56, 789_012)
    first = WEIGHTED_LOG.compute(snapshot, {}, params).value
    second = WEIGHTED_LOG.compute(snapshot, {}, reordered).value
    assert first.hex() == second.hex()


@pytest.mark.parametrize('function', [WEIGHTED_LOG, WEIGHTED_LOG_EMA])
def test_missing_metric_raises_with_formula_and_metric_name(function):
    params = load_spec('formulas/baseline_ema_v1.yaml').params
    snapshot = make_snapshot(T0, youtube=1000, reddit=None, spotify=1_000_000)
    with pytest.raises(MissingMetricError, match='reddit_posts') as raised:
        function.compute(snapshot, {}, params)
    assert raised.value.metric == 'reddit_posts'
    assert raised.value.formula == function.name
    assert function.name in str(raised.value)


def test_ema_first_tick_equals_raw():
    ema_params = load_spec('formulas/baseline_ema_v1.yaml').params
    v1_params = load_spec('formulas/baseline_v1.yaml').params
    snapshot = make_snapshot(T0, 1000, 50, 1_000_000)
    raw = WEIGHTED_LOG.compute(snapshot, {}, v1_params)
    result = WEIGHTED_LOG_EMA.compute(snapshot, {}, ema_params)
    assert result.value == raw.value
    assert result.components == raw.components
    assert result.state == {'ema': raw.value, 'last_tick': to_iso(T0), 'raw': raw.value}


def _ema_after_jump(step: datetime.timedelta, steps: int):
    params = load_spec('formulas/baseline_ema_v1.yaml').params
    before = WEIGHTED_LOG_EMA.compute(make_snapshot(T0, 1000, 5, 1_000_000), {}, params)
    result = before
    for index in range(1, steps + 1):
        snapshot = make_snapshot(T0 + index * step, 1000, 50, 1_000_000)
        result = WEIGHTED_LOG_EMA.compute(snapshot, result.state, params)
    return before, result


def test_ema_absorbs_half_of_a_jump_after_one_half_life():
    before, after = _ema_after_jump(QUARTER, 48)
    raw_before = before.state['raw']
    raw_after = after.state['raw']
    assert raw_after - raw_before == pytest.approx(64.2, abs=0.05)
    assert after.value == pytest.approx(raw_before + 0.5 * (raw_after - raw_before))
    assert after.state['last_tick'] == to_iso(T0 + datetime.timedelta(hours=12))


def test_ema_skipped_ticks_land_on_the_same_value():
    _, stepped = _ema_after_jump(QUARTER, 48)
    _, skipped = _ema_after_jump(datetime.timedelta(hours=12), 1)
    assert skipped.value == pytest.approx(stepped.value, rel=1e-12)
    # An irregular path (one missed hour in the middle) also ends at the same value.
    params = load_spec('formulas/baseline_ema_v1.yaml').params
    result = WEIGHTED_LOG_EMA.compute(make_snapshot(T0, 1000, 5, 1_000_000), {}, params)
    for minutes in (15, 30, 45, 105, 120, 720):
        snapshot = make_snapshot(
            T0 + datetime.timedelta(minutes=minutes), 1000, 50, 1_000_000
        )
        result = WEIGHTED_LOG_EMA.compute(snapshot, result.state, params)
    assert result.value == pytest.approx(stepped.value, rel=1e-12)


def test_ema_rejects_ticks_out_of_order():
    params = load_spec('formulas/baseline_ema_v1.yaml').params
    first = WEIGHTED_LOG_EMA.compute(make_snapshot(T0, 1000, 5, 1_000_000), {}, params)
    with pytest.raises(ValueError, match='in order'):
        WEIGHTED_LOG_EMA.compute(
            make_snapshot(T0 - QUARTER, 1000, 5, 1_000_000), first.state, params
        )

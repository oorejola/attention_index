import datetime
import math

import pytest

from attention_index import metrics, runs
from attention_index.formulas import WEIGHTED_LOG, WEIGHTED_LOG_EMA
from attention_index.models import RunMode, TickStatus
from attention_index.registry import load_spec, register
from attention_index.snapshot import snapshot
from attention_index.util.jsonutil import canonical_json
from attention_index.util.timeutil import to_iso, utc
from tests.helpers import add_observation
from tests.test_formula_functions import make_snapshot

T0 = utc(2026, 12, 1, 12, 0)
QUARTER = datetime.timedelta(minutes=15)
OK = TickStatus.OK


def make_series(values):
    series = []
    for index, value in enumerate(values):
        status = OK
        if value is None:
            status = TickStatus.HALTED
        series.append((T0 + index * QUARTER, value, status))
    return series


def test_tick_volatility_is_the_std_of_tick_changes():
    # Changes: +2, -1, +4. Mean 5/3.
    series = make_series([10.0, 12.0, 11.0, 15.0])
    mean = 5 / 3
    expected = math.sqrt(((2 - mean) ** 2 + (-1 - mean) ** 2 + (4 - mean) ** 2) / 3)
    assert metrics.tick_volatility(series) == pytest.approx(expected)
    assert metrics.tick_volatility(make_series([10.0, 11.0, 12.0, 13.0])) == 0.0
    assert metrics.tick_volatility(make_series([10.0])) is None
    assert metrics.tick_volatility([]) is None


def test_largest_move_reports_size_direction_and_time():
    series = make_series([10.0, 12.0, 5.0, 9.0])
    move = metrics.largest_move(series)
    assert move == (7.0, -7.0, T0 + 2 * QUARTER)
    assert move.tick_at == T0 + 2 * QUARTER
    assert metrics.largest_move(make_series([10.0])) is None


def test_halted_ticks_are_counted_but_are_not_moves():
    series = make_series([10.0, None, None, 13.0, 14.0])
    series.append((T0 + 5 * QUARTER, None, TickStatus.NOT_READY))
    assert metrics.tick_counts(series) == (6, 3, 2, 1)
    assert metrics.mean_level(series) == pytest.approx(37.0 / 3)
    # The change across the halt is 10 -> 13, landing on the first tick after it.
    assert metrics.largest_move(series) == (3.0, 3.0, T0 + 3 * QUARTER)
    assert metrics.mean_level([]) is None


def test_response_lag_of_an_immediate_step_is_zero():
    series = make_series([100.0, 100.0, 164.0, 164.0, 164.0])
    lag = metrics.response_lag(series, T0 + 2 * QUARTER)
    assert lag == (100.0, 164.0, 0.0, 0.0)


def test_response_lag_of_a_gradual_series():
    # Jump at tick 2. Pre-level 100, settles at 200.
    series = make_series([100.0, 100.0, 120.0, 150.0, 180.0, 190.0, 200.0, 200.0])
    lag = metrics.response_lag(series, T0 + 2 * QUARTER)
    assert lag.pre_level == 100.0
    assert lag.post_level == 200.0
    assert lag.lag_50_seconds == 900.0
    assert lag.lag_90_seconds == 2700.0

    # A jump between two ticks is measured from the jump itself.
    between = T0 + 2 * QUARTER - datetime.timedelta(minutes=5)
    assert metrics.response_lag(series, between).lag_50_seconds == 1200.0

    # Downward moves work the same way.
    down = make_series([200.0, 200.0, 180.0, 150.0, 120.0, 110.0, 100.0])
    lag = metrics.response_lag(down, T0 + 2 * QUARTER)
    assert (lag.lag_50_seconds, lag.lag_90_seconds) == (900.0, 2700.0)

    # settle_at cuts the series off: the move is then 100 -> 150.
    lag = metrics.response_lag(series, T0 + 2 * QUARTER, settle_at=T0 + 3 * QUARTER)
    assert lag == (100.0, 150.0, 900.0, 900.0)


def test_response_lag_is_none_without_a_move():
    assert metrics.response_lag(make_series([100.0, 100.0, 100.0]), T0 + QUARTER) is None
    assert metrics.response_lag(make_series([100.0, 120.0]), T0) is None
    assert metrics.response_lag(make_series([100.0, 120.0]), T0 + 5 * QUARTER) is None


def test_response_lag_of_the_ema_formula_is_about_one_half_life():
    params = load_spec('formulas/baseline_ema_v1.yaml').params
    series = []
    state = {}
    # The jump happens at tick 4. 1200 ticks (25 half-lives) lets the EMA settle.
    for index in range(1200):
        reddit = 5
        if index >= 4:
            reddit = 50
        tick = T0 + index * QUARTER
        result = WEIGHTED_LOG_EMA.compute(
            make_snapshot(tick, 1000, reddit, 1_000_000), state, params
        )
        state = result.state
        series.append((tick, result.value, OK))
    lag = metrics.response_lag(series, T0 + 4 * QUARTER)
    # The EMA still holds the pre-jump level at the jump tick itself (alpha applies to
    # the time since the previous tick), so the move starts one tick late.
    assert lag.lag_50_seconds == pytest.approx(12 * 3600, abs=900)
    assert lag.lag_90_seconds == pytest.approx(12 * 3600 * math.log2(10), abs=1800)


def test_contribution_shares_average_the_per_tick_shares():
    shares = metrics.contribution_shares(
        [
            {'youtube_views': 50.0, 'reddit_posts': 50.0},
            {'youtube_views': 75.0, 'reddit_posts': 25.0},
            {},
        ]
    )
    assert shares == {'reddit_posts': 0.375, 'youtube_views': 0.625}
    assert metrics.contribution_shares([]) == {}


def test_manipulation_cost_matches_the_closed_form_for_baseline_v1():
    v1 = load_spec('formulas/baseline_v1.yaml').params
    snap = make_snapshot(T0, 1000, 5, 1_000_000)
    cost = metrics.manipulation_cost(WEIGHTED_LOG, v1, snap)
    # 30 * ln((1 + R') / (1 + R)) = 10 with R = 5.
    closed_form = 6 * (math.exp(10 / 30) - 1)
    assert closed_form == pytest.approx(2.374, abs=0.001)
    assert abs(cost.extra - closed_form) < 1
    assert cost.extra == math.ceil(closed_form) == 3
    assert cost.metric == 'reddit_posts'
    assert cost.points == 10.0
    assert cost.stateful is False
    assert cost.moved_value - cost.base_value >= 10
    # One post fewer is not enough.
    fewer = make_snapshot(T0, 1000, 5 + cost.extra - 1, 1_000_000)
    assert WEIGHTED_LOG.compute(fewer, {}, v1).value - cost.base_value < 10
    # The snapshot passed in is not modified.
    assert snap.observations['reddit_posts'].value == 5


def test_manipulation_cost_is_larger_for_baseline_weights_v2():
    v1 = load_spec('formulas/baseline_v1.yaml').params
    v2 = load_spec('formulas/baseline_weights_v2.yaml').params
    for reddit, points in ((5, 10.0), (50, 10.0), (500, 25.0)):
        snap = make_snapshot(T0, 1000, reddit, 1_000_000)
        cost_v1 = metrics.manipulation_cost(WEIGHTED_LOG, v1, snap, points=points)
        cost_v2 = metrics.manipulation_cost(WEIGHTED_LOG, v2, snap, points=points)
        assert cost_v2.extra > cost_v1.extra
        closed_v1 = (1 + reddit) * (math.exp(points / 30) - 1)
        closed_v2 = (1 + reddit) * (math.exp(points / 20) - 1)
        assert cost_v1.extra == math.ceil(closed_v1)
        assert cost_v2.extra == math.ceil(closed_v2)
    snap = make_snapshot(T0, 1000, 5, 1_000_000)
    assert metrics.manipulation_cost(WEIGHTED_LOG, v2, snap).extra == 4


def test_manipulation_cost_of_a_stateful_formula_is_for_the_next_tick():
    params = load_spec('formulas/baseline_ema_v1.yaml').params
    first = WEIGHTED_LOG_EMA.compute(make_snapshot(T0, 1000, 5, 1_000_000), {}, params)
    snap = make_snapshot(T0 + QUARTER, 1000, 5, 1_000_000)
    cost = metrics.manipulation_cost(WEIGHTED_LOG_EMA, params, snap, first.state)
    assert cost.stateful is True
    assert 'next tick' in cost.note
    # One 15-minute tick lets through alpha = 1 - 2 ** (-0.25 / 12) of a raw move.
    alpha = 1 - 2 ** (-0.25 / 12)
    closed_form = 6 * (math.exp(10 / (30 * alpha)) - 1)
    assert cost.extra == math.ceil(closed_form)
    assert cost.extra > 1_000_000

    # Without a previous state the EMA has no memory yet and behaves like baseline_v1.
    fresh = metrics.manipulation_cost(WEIGHTED_LOG_EMA, params, snap)
    assert fresh.stateful is True
    assert fresh.extra == 3
    assert 'first tick' in fresh.note


def test_manipulation_cost_reports_when_the_metric_cannot_move_the_value():
    params = {'scale': 100, 'weights': {'youtube_views': 1.0}}
    snap = make_snapshot(T0, 1000, 5, 1_000_000)
    cost = metrics.manipulation_cost(WEIGHTED_LOG, params, snap)
    assert cost.extra is None
    assert 'cannot move' in cost.note

    absent = make_snapshot(T0, 1000, None, 1_000_000)
    cost = metrics.manipulation_cost(WEIGHTED_LOG, params, absent)
    assert cost.extra is None
    assert 'not an input' in cost.note

    with pytest.raises(ValueError):
        metrics.manipulation_cost(WEIGHTED_LOG, params, snap, points=0)


# ---- compare_runs ----------------------------------------------------------------------


def _backtest(store, spec, function, ticks, halted=()) -> int:
    run_id = runs.create_run(store, spec, RunMode.BACKTEST, T0, ticks[0], ticks[-1])
    state = {}
    for tick in ticks:
        if tick in halted:
            row = (None, 'HALTED', '{}', canonical_json(state))
        else:
            result = function.compute(snapshot(store, 'a', tick), state, spec.params)
            state = result.state
            row = (
                result.value,
                'OK',
                canonical_json(result.components),
                canonical_json(state),
            )
        store.conn.execute(
            'INSERT INTO index_values (run_id, artist, tick_at, formula_id, '
            'formula_hash, '
            'value, status, components_json, state_json, flags_json, published_at) '
            "VALUES (?, 'a', ?, ?, ?, ?, ?, ?, ?, '[]', ?)",
            (
                run_id,
                to_iso(tick),
                spec.formula_id,
                spec.formula_hash,
                *row,
                to_iso(tick),
            ),
        )
    fingerprint = runs.data_fingerprint(store, ticks[0], ticks[-1])
    runs.finish_run(store, run_id, {}, fingerprint)
    return run_id


def _compare_fixture(store):
    v1 = load_spec('formulas/baseline_v1.yaml')
    v2 = load_spec('formulas/baseline_weights_v2.yaml')
    ema = load_spec('formulas/baseline_ema_v1.yaml')
    for spec in (v1, v2, ema):
        register(store, spec, T0, live=True)
    ticks = []
    for index in range(1, 9):
        ticks.append(T0 + index * QUARTER)
    add_observation(store, 'a', 'youtube_views', 1000, T0)
    add_observation(store, 'a', 'spotify_followers', 1_000_000, T0)
    # Reddit jumps from 5 to 50 with the observation used from tick 5 on.
    for index in range(8):
        posts = 5
        if index >= 4:
            posts = 50
        add_observation(store, 'a', 'reddit_posts', posts, T0 + index * QUARTER)
    run_v1 = _backtest(store, v1, WEIGHTED_LOG, ticks, halted=(ticks[1],))
    run_v2 = _backtest(store, v2, WEIGHTED_LOG, ticks)
    run_ema = _backtest(store, ema, WEIGHTED_LOG_EMA, ticks)
    return run_v1, run_v2, run_ema, ticks


def test_compare_runs_assembles_the_metrics(store):
    run_v1, run_v2, _, ticks = _compare_fixture(store)
    jump_at = ticks[4]
    result = metrics.compare_runs(store, run_v1, run_v2, ['a'], jump_at=jump_at)

    assert result['run_a']['formula_id'] == 'baseline_v1'
    assert result['run_b']['formula_id'] == 'baseline_weights_v2'
    assert result['same_data'] is True
    assert sorted(result['formula_diff']['params']) == [
        'weights.reddit_posts',
        'weights.spotify_followers',
    ]
    a = result['artists']['a']['a']
    b = result['artists']['a']['b']
    assert (a['ticks'], a['published'], a['halted']) == (8, 7, 1)
    assert (b['ticks'], b['published'], b['halted']) == (8, 8, 0)

    # The only move is the Reddit jump: 30 * ln(51/6) for v1, 20 * ln(51/6) for v2.
    assert a['largest_move']['abs_change'] == pytest.approx(30 * math.log(51 / 6))
    assert b['largest_move']['abs_change'] == pytest.approx(20 * math.log(51 / 6))
    assert a['largest_move']['tick_at'] == to_iso(jump_at)
    assert b['tick_volatility'] < a['tick_volatility']
    assert a['response_lag']['lag_50_seconds'] == 0.0
    assert a['response_lag']['lag_90_seconds'] == 0.0
    assert b['mean_level'] > a['mean_level']

    assert sum(a['contribution'].values()) == pytest.approx(1.0)
    assert b['contribution']['reddit_posts'] < a['contribution']['reddit_posts']
    assert b['contribution']['spotify_followers'] > a['contribution']['spotify_followers']

    # At the last tick R = 50: 51 * (e^(10/30) - 1) and 51 * (e^(10/20) - 1).
    assert a['manipulation_cost']['extra'] == math.ceil(51 * (math.exp(1 / 3) - 1))
    assert b['manipulation_cost']['extra'] == math.ceil(51 * (math.exp(1 / 2) - 1))
    assert a['manipulation_cost']['at'] == to_iso(ticks[-1])
    assert a['manipulation_cost']['stateful'] is False

    # Only JSON values, so the comparison can be stored with finish_run.
    runs.finish_run(store, run_v2, result, result['run_b']['data_fingerprint'])
    assert runs.get_run(store, run_v2).metrics == result


def test_compare_runs_with_a_stateful_formula(store):
    run_v1, _, run_ema, ticks = _compare_fixture(store)
    result = metrics.compare_runs(store, run_v1, run_ema, ['a'], jump_at=ticks[4])
    a = result['artists']['a']['a']
    b = result['artists']['a']['b']
    assert result['formula_diff']['function'] is not None
    assert b['largest_move']['abs_change'] < a['largest_move']['abs_change'] / 10
    assert b['manipulation_cost']['stateful'] is True
    assert b['manipulation_cost']['extra'] > a['manipulation_cost']['extra']
    assert 'next tick' in b['manipulation_cost']['note']
    # Shares come from the raw components, so smoothing does not change them much.
    assert b['contribution'] == pytest.approx(a['contribution'], abs=0.01)


def test_compare_runs_flags_different_data(store):
    run_v1, run_v2, _, ticks = _compare_fixture(store)
    add_observation(store, 'a', 'reddit_posts', 60, ticks[-2])
    changed = runs.data_fingerprint(store, ticks[0], ticks[-1])
    runs.finish_run(store, run_v2, {}, changed)
    result = metrics.compare_runs(store, run_v1, run_v2, ['a'])
    assert result['same_data'] is False
    assert result['artists']['a']['a']['response_lag'] is None
    assert 'same data: NO' in metrics.format_comparison(result)


def test_format_comparison_is_an_aligned_table(store):
    run_v1, run_v2, _, ticks = _compare_fixture(store)
    result = metrics.compare_runs(store, run_v1, run_v2, ['a'], jump_at=ticks[4])
    text = metrics.format_comparison(result)
    print(text)
    lines = text.split('\n')
    assert lines[0].startswith(f'A: run {run_v1}  baseline_v1  BACKTEST  hash ')
    assert 'same data: yes' in lines
    assert '  weights.reddit_posts: 0.3 -> 0.2' in lines
    assert 'artist: a' in lines

    start = lines.index('artist: a') + 1
    table = []
    for line in lines[start:]:
        if line == '':
            break
        table.append(line)
    header = table[0]
    assert header.split()[0] == 'metric'
    assert set(table[1]) == {'-'}
    labels = []
    for line in table[2:]:
        # Every row ends at the same column as the header: the value columns are
        # right-aligned.
        assert len(line) == len(header)
        labels.append(line.split('  ')[0])
    assert labels == [
        'ticks',
        'published',
        'halted',
        'not_ready',
        'mean_level',
        'tick_volatility',
        'largest_move',
        'largest_move_at',
        'lag_50_seconds',
        'lag_90_seconds',
        'share reddit_posts',
        'share spotify_followers',
        'share youtube_views',
        'smallest input for +10',
    ]
    published = table[2 + labels.index('published')].split()
    assert published == ['published', '7', '8']
    assert text == metrics.format_comparison(result)

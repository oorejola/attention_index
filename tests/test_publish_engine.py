import math

import pytest

from attention_index.destination import SqliteDestination
from attention_index.engine import compute_tick, previous_state
from attention_index.interfaces import FormulaFunction
from attention_index.models import FormulaResult, ObsStatus, TickInput, TickStatus
from attention_index.util.timeutil import utc
from tests.helpers import add_observation
from tests.test_publish_support import (
    ARTIST,
    LOG_SPEC,
    WEIGHTED_LOG,
    add_fresh_inputs,
    expected_log_value,
    make_spec,
    minutes,
)

T = utc(2026, 12, 1, 12, 0)


def _compute(store, config, tick_at=T, prev_state=None, function=WEIGHTED_LOG):
    if prev_state is None:
        prev_state = {}
    return compute_tick(
        store, config, LOG_SPEC, function, 7, ARTIST, tick_at, prev_state, tick_at
    )


# A formula that records every call, to prove when the engine does not call it.
def _counting_function(calls: list) -> FormulaFunction:
    def compute(snapshot, prev_state, params):
        calls.append(snapshot.as_of)
        return FormulaResult(1.0, {}, {'called': True})

    return FormulaFunction('counting', '1', compute, WEIGHTED_LOG.required_metrics)


def test_fresh_inputs_give_ok_and_the_hand_computed_value(store, config):
    observations = add_fresh_inputs(
        store, ARTIST, T, youtube=5000, reddit=40, spotify=10**6
    )

    tick = _compute(store, config)

    by_hand = 100 * (
        0.3 * math.log(1 + 40) + 0.2 * math.log(1 + 10**6) + 0.5 * math.log(1 + 5000)
    )
    assert tick.status == TickStatus.OK
    assert tick.value == by_hand
    assert tick.value == expected_log_value(5000, 40, 10**6)
    assert tick.flags == ()
    assert tick.revision == 0
    assert tick.formula_id == LOG_SPEC.formula_id
    assert tick.formula_hash == LOG_SPEC.formula_hash
    assert tick.inputs == (
        TickInput(
            'reddit_posts',
            observations['reddit_posts'].obs_id,
            40.0,
            ObsStatus.OK,
            180,
            False,
        ),
        TickInput(
            'spotify_followers',
            observations['spotify_followers'].obs_id,
            1000000.0,
            ObsStatus.OK,
            600,
            False,
        ),
        TickInput(
            'youtube_views',
            observations['youtube_views'].obs_id,
            5000.0,
            ObsStatus.OK,
            300,
            False,
        ),
    )


def test_one_missed_reddit_collection_is_carried_without_reweighting(store, config):
    add_fresh_inputs(store, ARTIST, T, youtube=5000, reddit=40, spotify=10**6)
    fresh = _compute(store, config)

    # The collection due before T + 15m never arrives: reddit is now 18 minutes old.
    next_tick = T + minutes(15)
    carried = _compute(store, config, tick_at=next_tick)

    assert carried.status == TickStatus.CARRIED
    assert carried.flags == ('CARRIED:reddit_posts',)
    assert carried.value == expected_log_value(5000, 40, 10**6)
    # Same inputs, same weights: every component is what it was when all were fresh.
    assert carried.components == fresh.components
    flags_by_metric = {}
    for item in carried.inputs:
        flags_by_metric[item.metric] = (item.carried, item.age_seconds)
    assert flags_by_metric == {
        'reddit_posts': (True, 1080),
        'spotify_followers': (False, 1500),
        'youtube_views': (False, 1200),
    }


def test_age_exactly_at_the_threshold_is_not_carried(store, config):
    add_fresh_inputs(store, ARTIST, T)
    # carried_after_seconds for reddit is 960: the input must be older than that.
    tick = _compute(store, config, tick_at=T + minutes(13))
    assert tick.inputs[0].age_seconds == 960
    assert tick.status == TickStatus.OK


def test_reddit_older_than_halt_threshold_halts_without_calling_formula(store, config):
    add_fresh_inputs(store, ARTIST, T)
    add_observation(store, ARTIST, 'youtube_views', 5100, T + minutes(55))
    calls = []
    prev_state = {'ema': 12.5}

    tick = _compute(
        store,
        config,
        tick_at=T + minutes(60),
        prev_state=prev_state,
        function=_counting_function(calls),
    )

    assert tick.status == TickStatus.HALTED
    assert tick.value is None
    assert tick.components == {}
    assert tick.state == prev_state
    assert calls == []
    assert tick.flags == ('HALTED:reddit_posts',)
    # The inputs that exist are still recorded, including the one that caused the halt.
    assert len(tick.inputs) == 3
    assert tick.inputs[0].metric == 'reddit_posts'
    assert tick.inputs[0].age_seconds == 3780
    assert tick.inputs[0].carried


def test_metric_that_never_arrived_is_not_ready_and_never_zero(store, config):
    add_observation(store, ARTIST, 'youtube_views', 5000, T - minutes(5))
    # Reddit is also far too old, but a missing input takes precedence over a stale one.
    add_observation(store, ARTIST, 'reddit_posts', 40, T - minutes(300))
    calls = []

    tick = _compute(store, config, function=_counting_function(calls))

    assert tick.status == TickStatus.NOT_READY
    assert tick.value is None
    assert tick.components == {}
    assert tick.state == {}
    assert calls == []
    assert tick.flags == ('HALTED:reddit_posts', 'MISSING:spotify_followers')
    assert len(tick.inputs) == 2

    stored = SqliteDestination(store).write(tick)
    row = store.conn.execute(
        'SELECT value, status FROM index_values WHERE value_id = ?', (stored.value_id,)
    ).fetchone()
    assert row == (None, 'NOT_READY')


def test_truncated_and_estimated_inputs_are_flagged_but_stay_ok(store, config):
    add_fresh_inputs(store, ARTIST, T, reddit=40)
    capped = add_observation(
        store, ARTIST, 'reddit_posts', 1000, T - minutes(2), status=ObsStatus.TRUNCATED
    )
    backfilled = capped._replace(
        obs_id=None,
        metric='youtube_views',
        value=7000.0,
        status=ObsStatus.OK,
        estimated_availability=True,
    )
    store.insert_observation(backfilled)

    tick = _compute(store, config)

    assert tick.status == TickStatus.OK
    assert tick.flags == ('ESTIMATED_AVAILABILITY', 'TRUNCATED:reddit_posts')
    assert tick.value == expected_log_value(7000, 1000, 10**6)
    assert tick.inputs[0].obs_status == ObsStatus.TRUNCATED


def test_formula_sees_only_the_metrics_it_requires(store, config):
    add_fresh_inputs(store, ARTIST, T)
    add_observation(store, ARTIST, 'reddit_upvotes', 99, T - minutes(3))
    seen = []

    def compute(snapshot, prev_state, params):
        seen.extend(sorted(snapshot.observations))
        return FormulaResult(1.0, {}, {})

    function = FormulaFunction('spy', '1', compute, WEIGHTED_LOG.required_metrics)
    _compute(store, config, function=function)
    assert seen == ['reddit_posts', 'spotify_followers', 'youtube_views']


def test_metric_without_a_configured_source_is_an_error(store, config):
    spec = make_spec('bad', WEIGHTED_LOG, {'weights': {'tiktok_views': 1.0}})
    with pytest.raises(KeyError, match='tiktok_views'):
        compute_tick(store, config, spec, WEIGHTED_LOG, 7, ARTIST, T, {}, T)


def test_previous_state_is_the_latest_earlier_row_at_its_highest_revision(store, config):
    add_fresh_inputs(store, ARTIST, T)
    destination = SqliteDestination(store)
    assert previous_state(store, 7, ARTIST, T) == {}

    first = _compute(store, config, tick_at=T)._replace(state={'n': 1})
    first = destination.write(first)
    second = _compute(store, config, tick_at=T + minutes(15))._replace(state={'n': 2})
    destination.write(second)
    revised = first._replace(
        value_id=None, revision=1, supersedes_value_id=first.value_id, state={'n': 10}
    )
    revised = destination.write(revised)
    other_run = _compute(store, config, tick_at=T)._replace(run_id=8, state={'n': 99})
    destination.write(other_run)

    assert previous_state(store, 7, ARTIST, T) == {}
    assert previous_state(store, 7, ARTIST, T + minutes(15)) == {'n': 10}
    assert previous_state(store, 7, ARTIST, T + minutes(30)) == {'n': 2}
    assert previous_state(store, 7, 'charli_xcx', T + minutes(30)) == {}
    # Limited to rows that existed before the revision was written.
    assert previous_state(store, 7, ARTIST, T + minutes(15), revised.value_id) == {'n': 1}

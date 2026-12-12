import datetime
import json

import pytest

from attention_index.models import Observation, ObsStatus, TickStatus
from attention_index.replay import check_snapshot, explain, replay_value, verify_run
from attention_index.util.timeutil import to_iso, utc
from tests.helpers import add_observation
from tests.test_publish_support import (
    ARTIST,
    EMA,
    EMA_SPEC,
    LOG_SPEC,
    OTHER_ARTIST,
    WEIGHTED_LOG,
    WEIGHTS,
    add_fresh_inputs,
    make_publisher,
    make_spec,
    minutes,
    seed_two_days,
)

T = utc(2026, 12, 1, 12, 0)
FORMULAS = [(LOG_SPEC, WEIGHTED_LOG), (EMA_SPEC, EMA)]
FORMULA_IDS = ['stateless', 'stateful']


def _publish_two_days(store, config, spec, function, run_id=1):
    ticks = seed_two_days(store, ARTIST)
    seed_two_days(store, OTHER_ARTIST, scale=3)
    publisher, _ = make_publisher(store, config)
    return publisher.run_ticks(run_id, spec, function, ticks, write_feeds=False)


@pytest.mark.parametrize(('spec', 'function'), FORMULAS, ids=FORMULA_IDS)
def test_every_tick_of_a_two_day_series_replays_exactly(store, config, spec, function):
    published = _publish_two_days(store, config, spec, function)
    assert len(published) == 2 * 96 * 3

    counts = {}
    for tick in published:
        counts[tick.status] = counts.get(tick.status, 0) + 1
        # Once from lineage alone, once re-deriving carried and halted from the config.
        for result in (
            replay_value(store, tick.value_id, function, spec),
            replay_value(store, tick.value_id, function, spec, config),
        ):
            assert result.match, result
            assert result.problems == ()
            assert result.stored_value == tick.value
            assert result.replayed_value == tick.value
            assert result.replayed_status == tick.status
            assert result.replayed_flags == tick.flags
        assert check_snapshot(store, config, tick.value_id)
    # The series exercises every status, so the halted and not-ready paths are covered.
    for status in TickStatus:
        assert counts[status] > 0

    verified = verify_run(store, config, 1, function, spec)
    assert verified.values_checked == len(published)
    assert verified.replay_mismatches == 0
    assert verified.snapshot_mismatches == 0
    assert verified.mismatches == ()


@pytest.mark.parametrize(('spec', 'function'), FORMULAS, ids=FORMULA_IDS)
def test_replay_with_different_weights_reports_a_mismatch(store, config, spec, function):
    published = _publish_two_days(store, config, spec, function)
    params = dict(spec.params)
    weights = dict(WEIGHTS)
    weights['reddit_posts'] = 0.31
    params['weights'] = weights
    # Same id and hash on purpose: the value comparison alone must catch the change.
    changed = spec._replace(params=params)

    computed = 0
    for tick in published:
        result = replay_value(store, tick.value_id, function, changed)
        if tick.value is None:
            # Nothing was computed, so there is nothing for the weights to change.
            assert result.match
            continue
        computed += 1
        assert not result.match
        assert not result.value_match
        assert 'value' in result.problems
        assert result.stored_value == tick.value
        assert result.replayed_value != tick.value
    assert computed > 0

    verified = verify_run(store, config, 1, function, changed)
    assert verified.replay_mismatches == computed
    assert verified.snapshot_mismatches == 0
    assert len(verified.mismatches) == computed
    assert verified.mismatches[0].kind == 'replay'
    assert 'value' in verified.mismatches[0].detail


def test_replay_reports_a_formula_hash_that_is_not_the_published_one(store, config):
    add_fresh_inputs(store, ARTIST, T)
    publisher, _ = make_publisher(store, config)
    tick = publisher.publish_tick(1, LOG_SPEC, WEIGHTED_LOG, T)[0]

    other = make_spec('log_v2', WEIGHTED_LOG, {'weights': WEIGHTS, 'note': 'renamed'})
    result = replay_value(store, tick.value_id, WEIGHTED_LOG, other)
    assert result.value_match
    assert not result.formula_match
    assert not result.match
    assert result.problems == ('formula_hash',)


def test_replay_reproduces_halted_and_not_ready_status_and_flags(store, config):
    add_fresh_inputs(store, ARTIST, T)
    publisher, _ = make_publisher(store, config)
    ticks = publisher.run_ticks(1, EMA_SPEC, EMA, [T, T + minutes(60)])

    halted = replay_value(store, ticks[3].value_id, EMA, EMA_SPEC, config)
    assert halted.stored_status == TickStatus.HALTED
    assert halted.replayed_status == TickStatus.HALTED
    assert halted.replayed_flags == ('CARRIED:youtube_views', 'HALTED:reddit_posts')
    assert halted.stored_value is None
    assert halted.replayed_value is None
    assert halted.match

    not_ready = replay_value(store, ticks[4].value_id, EMA, EMA_SPEC)
    assert not_ready.stored_status == TickStatus.NOT_READY
    assert not_ready.replayed_status == TickStatus.NOT_READY
    assert not_ready.replayed_flags == (
        'MISSING:reddit_posts',
        'MISSING:spotify_followers',
        'MISSING:youtube_views',
    )
    assert not_ready.match

    # With thresholds that would not have halted, the stored status is not reproduced.
    sources = []
    for source in config.sources:
        if source.source_id == 'reddit':
            source = source._replace(halt_after_seconds=7200)
        sources.append(source)
    relaxed = config._replace(sources=tuple(sources))
    result = replay_value(store, ticks[3].value_id, EMA, EMA_SPEC, relaxed)
    assert not result.match
    assert not result.status_match
    assert result.replayed_status == TickStatus.CARRIED


def test_replay_still_matches_after_an_earlier_tick_is_revised(store, config):
    add_fresh_inputs(store, ARTIST, T - minutes(15), reddit=40)
    add_observation(store, ARTIST, 'reddit_posts', 60, T + minutes(12))
    publisher, _ = make_publisher(store, config)
    ticks = publisher.run_ticks(1, EMA_SPEC, EMA, [T - minutes(15), T, T + minutes(15)])
    middle = ticks[3]
    last = ticks[6]

    backfill = add_observation(store, ARTIST, 'reddit_posts', 500, T - minutes(3))
    assert backfill.available_at < T
    revised = publisher.revise(middle.value_id, 'backfill', T + minutes(600))
    assert revised.value != middle.value

    # The last tick was computed from the state of the original middle tick, and its
    # replay must keep using that state, not the revised one.
    assert replay_value(store, last.value_id, EMA, EMA_SPEC, config).match
    assert replay_value(store, middle.value_id, EMA, EMA_SPEC, config).match
    replayed_revision = replay_value(store, revised.value_id, EMA, EMA_SPEC, config)
    assert replayed_revision.match
    assert replayed_revision.replayed_value == revised.value

    # The superseded original no longer matches today's snapshot. That is expected and
    # is not counted: the current revision is the one that must match.
    assert not check_snapshot(store, config, middle.value_id)
    verified = verify_run(store, config, 1, EMA, EMA_SPEC)
    assert verified.values_checked == 10
    assert verified.mismatches == ()


def test_check_snapshot_detects_data_backdated_into_a_published_tick(store, config):
    add_fresh_inputs(store, ARTIST, T - minutes(15))
    publisher, _ = make_publisher(store, config)
    ticks = publisher.publish_tick(1, LOG_SPEC, WEIGHTED_LOG, T)
    assert check_snapshot(store, config, ticks[0].value_id)
    assert check_snapshot(store, config, ticks[1].value_id)

    # Rows written later that claim to have been available before T.
    add_observation(store, ARTIST, 'reddit_posts', 77, T - minutes(3))
    add_observation(store, OTHER_ARTIST, 'spotify_followers', 5, T - minutes(10))

    assert not check_snapshot(store, config, ticks[0].value_id)
    # A metric recorded as MISSING must still be missing.
    assert not check_snapshot(store, config, ticks[1].value_id)
    assert check_snapshot(store, config, ticks[2].value_id)
    # The values themselves still replay: lineage is unaffected by the new rows.
    verified = verify_run(store, config, 1, WEIGHTED_LOG, LOG_SPEC)
    assert verified.values_checked == 3
    assert verified.replay_mismatches == 0
    assert verified.snapshot_mismatches == 2
    kinds = []
    for mismatch in verified.mismatches:
        kinds.append((mismatch.artist, mismatch.kind))
    assert kinds == [(ARTIST, 'snapshot'), (OTHER_ARTIST, 'snapshot')]


def test_explain_returns_inputs_with_their_raw_response(store, config):
    observations = add_fresh_inputs(store, ARTIST, T - minutes(15))
    request = {'endpoint': 'search', 'q': 'bad bunny'}
    payload = {'data': {'dist': 40, 'children': ['t3_a', 't3_b']}}
    raw_id = store.insert_raw_response(
        None, 'reddit', ARTIST, 1, T - minutes(17), request, payload
    )
    linked = Observation(
        None,
        None,
        raw_id,
        'reddit',
        ARTIST,
        'reddit_posts',
        40.0,
        ObsStatus.TRUNCATED,
        T - minutes(18),
        T - minutes(18),
        T - minutes(17),
        False,
        'result cap reached',
    )
    linked_id = store.insert_observation(linked)
    publisher, _ = make_publisher(store, config, now=T + datetime.timedelta(seconds=1))
    first = publisher.publish_tick(1, EMA_SPEC, EMA, T - minutes(15))[0]
    tick = publisher.publish_tick(1, EMA_SPEC, EMA, T)[0]

    trace = explain(store, tick.value_id)

    # The whole trace survives a JSON round trip unchanged.
    assert json.loads(json.dumps(trace)) == trace
    assert trace['value_id'] == tick.value_id
    assert trace['formula_id'] == EMA_SPEC.formula_id
    assert trace['formula_hash'] == EMA_SPEC.formula_hash
    assert trace['status'] == 'CARRIED'
    assert trace['flags'] == ['CARRIED:reddit_posts', 'TRUNCATED:reddit_posts']
    assert trace['value'] == tick.value
    assert trace['components'] == tick.components
    assert trace['state'] == tick.state
    assert trace['state_from_value_id'] == first.value_id
    assert trace['tick_at'] == to_iso(T)

    metrics = []
    for item in trace['inputs']:
        metrics.append(item['metric'])
    assert metrics == ['reddit_posts', 'spotify_followers', 'youtube_views']

    reddit = trace['inputs'][0]
    assert reddit['obs_id'] == linked_id
    assert reddit['age_seconds'] == 1080
    assert reddit['carried'] is True
    assert reddit['observation']['obs_id'] == linked_id
    assert reddit['observation']['status'] == 'TRUNCATED'
    assert reddit['observation']['window_end'] == to_iso(T - minutes(18))
    assert reddit['observation']['detail'] == 'result cap reached'
    assert reddit['raw_response']['raw_id'] == raw_id
    assert reddit['raw_response']['request'] == request
    assert reddit['raw_response']['payload'] == payload

    # An input with no linked raw response says so instead of failing.
    youtube = trace['inputs'][2]
    assert youtube['obs_id'] == observations['youtube_views'].obs_id
    assert youtube['carried'] is False
    assert youtube['raw_response'] is None

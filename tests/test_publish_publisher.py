import datetime
import json
import math
import posixpath

import pytest

from attention_index.destination import Destination, JsonlDestination, read_tick
from attention_index.models import ObsStatus, TickStatus
from attention_index.publisher import tick_times
from attention_index.replay import check_snapshot
from attention_index.util.timeutil import to_iso, utc
from tests.helpers import add_observation
from tests.test_publish_support import (
    ARTIST,
    EMA,
    EMA_SPEC,
    LOG_SPEC,
    OTHER_ARTIST,
    WEIGHTED_LOG,
    add_fresh_inputs,
    expected_log_value,
    make_publisher,
    minutes,
    seed_two_days,
)

T = utc(2026, 12, 1, 12, 0)
RUN = 1


def _for_artist(ticks, artist=ARTIST):
    result = []
    for tick in ticks:
        if tick.artist == artist:
            result.append(tick)
    return result


def _feed_records(feed) -> list[dict]:
    records = []
    if not posixpath.exists(feed.ticks_path):
        return records
    with open(feed.ticks_path) as handle:
        for line in handle:
            records.append(json.loads(line))
    return records


def _value_row_count(store) -> int:
    return store.conn.execute('SELECT COUNT(*) FROM index_values').fetchone()[0]


# What matters when comparing two runs: everything except the ids and the write time.
def _comparable(tick):
    return tick._replace(value_id=None, run_id=0, published_at=T)


# Passes writes through to a real feed, except that chosen calls fail the way a process
# dying at that moment would.
class _FlakyFeed(Destination):
    def __init__(self, feed: JsonlDestination, fail_on_call: int):
        self._feed = feed
        self._fail_on_call = fail_on_call
        self._calls = 0

    @property
    def last_value_id(self) -> int:
        return self._feed.last_value_id

    def write(self, tick):
        self._calls += 1
        if self._calls == self._fail_on_call:
            raise OSError('disk full')
        return self._feed.write(tick)


def test_publish_tick_writes_one_tick_per_artist_in_config_order(store, config, tmp_path):
    add_fresh_inputs(store, ARTIST, T)
    feed = JsonlDestination(str(tmp_path))
    publisher, alerts = make_publisher(store, config, [feed], now=T)

    ticks = publisher.publish_tick(RUN, LOG_SPEC, WEIGHTED_LOG, T)

    artists = []
    statuses = []
    for tick in ticks:
        artists.append(tick.artist)
        statuses.append(tick.status)
        assert tick.value_id is not None
        assert tick.published_at == T
        assert read_tick(store, tick.value_id) == tick
    assert artists == ['bad_bunny', 'charli_xcx', 'cameron_winter']
    assert statuses == [TickStatus.OK, TickStatus.NOT_READY, TickStatus.NOT_READY]
    assert ticks[0].value == expected_log_value(5000, 40, 10**6)
    assert len(_feed_records(feed)) == 3
    assert alerts.sent == []


def test_not_ready_is_never_published_as_zero(store, config, tmp_path):
    add_observation(store, ARTIST, 'youtube_views', 5000, T - minutes(5))
    add_observation(store, ARTIST, 'reddit_posts', 40, T - minutes(3))
    feed = JsonlDestination(str(tmp_path))
    publisher, _ = make_publisher(store, config, [feed])

    ticks = publisher.run_ticks(
        RUN, LOG_SPEC, WEIGHTED_LOG, [T, T + minutes(15), T + minutes(30)]
    )

    for tick in ticks:
        assert tick.status == TickStatus.NOT_READY
        assert tick.value is None
    assert _for_artist(ticks)[0].flags == ('MISSING:spotify_followers',)
    numbers = store.conn.execute(
        'SELECT COUNT(*) FROM index_values WHERE value IS NOT NULL'
    ).fetchone()[0]
    assert numbers == 0
    for record in _feed_records(feed):
        assert record['value'] is None
        assert record['status'] == 'NOT_READY'


def test_late_arrival_is_used_at_the_next_tick_and_never_leaks_back(store, config):
    add_fresh_inputs(store, ARTIST, T - minutes(15), reddit=40)
    publisher, _ = make_publisher(store, config)
    at_t = _for_artist(publisher.publish_tick(RUN, LOG_SPEC, WEIGHTED_LOG, T))[0]

    # Measured before T, but stored 7 minutes after T.
    late = add_observation(
        store, ARTIST, 'reddit_posts', 55, T - minutes(3), available_in_seconds=600
    )
    at_next = _for_artist(
        publisher.publish_tick(RUN, LOG_SPEC, WEIGHTED_LOG, T + minutes(15))
    )[0]

    assert at_t.status == TickStatus.CARRIED
    assert at_t.value == expected_log_value(5000, 40, 10**6)
    assert at_t.inputs[0].obs_id != late.obs_id
    assert at_next.inputs[0].obs_id == late.obs_id
    assert at_next.value == expected_log_value(5000, 55, 10**6)
    # The tick already published at T still selects exactly what it recorded.
    assert check_snapshot(store, config, at_t.value_id)
    assert check_snapshot(store, config, at_next.value_id)


def test_publishing_the_same_tick_twice_writes_one_row_per_artist(
    store, config, tmp_path
):
    add_fresh_inputs(store, ARTIST, T)
    feed = JsonlDestination(str(tmp_path))
    publisher, _ = make_publisher(store, config, [feed])

    first = publisher.publish_tick(RUN, LOG_SPEC, WEIGHTED_LOG, T)
    # New data between the two calls must not change what was already published.
    add_observation(store, ARTIST, 'reddit_posts', 999, T - minutes(1))
    second = publisher.publish_tick(RUN, LOG_SPEC, WEIGHTED_LOG, T)

    assert second == first
    assert _value_row_count(store) == 3
    assert store.conn.execute('SELECT COUNT(*) FROM index_inputs').fetchone()[0] == 3
    assert len(_feed_records(feed)) == 3


@pytest.mark.parametrize('fail_on_call', [1, 2, 3])
def test_crash_between_database_commit_and_feed_write_is_repaired(
    store, config, tmp_path, fail_on_call
):
    add_fresh_inputs(store, ARTIST, T)
    add_fresh_inputs(store, ARTIST, T + minutes(15))
    directory = str(tmp_path)
    healthy, _ = make_publisher(store, config, [JsonlDestination(directory)])
    healthy.publish_tick(RUN, LOG_SPEC, WEIGHTED_LOG, T)

    flaky = _FlakyFeed(JsonlDestination(directory), fail_on_call)
    crashing, _ = make_publisher(store, config, [flaky])
    with pytest.raises(OSError):
        crashing.publish_tick(RUN, LOG_SPEC, WEIGHTED_LOG, T + minutes(15))
    # The database commit happened: all three artists have their row.
    assert _value_row_count(store) == 6
    assert len(_feed_records(JsonlDestination(directory))) == 3 + fail_on_call - 1

    # The process restarts with a working feed.
    feed = JsonlDestination(directory)
    restarted, _ = make_publisher(store, config, [feed])
    sent = restarted.catch_up()
    assert sent == 3 - (fail_on_call - 1)
    assert restarted.catch_up() == 0
    # Publishing the same tick again adds nothing either.
    restarted.publish_tick(RUN, LOG_SPEC, WEIGHTED_LOG, T + minutes(15))

    value_ids = []
    for record in _feed_records(feed):
        value_ids.append(record['value_id'])
    assert value_ids == [1, 2, 3, 4, 5, 6]
    with open(feed.latest_path) as handle:
        latest = json.load(handle)
    assert latest[ARTIST]['value_id'] == 4
    assert latest[ARTIST]['tick_at'] == to_iso(T + minutes(15))


def test_feed_write_that_fails_without_a_crash_leaves_no_gap(store, config, tmp_path):
    add_fresh_inputs(store, ARTIST, T)
    feed = JsonlDestination(str(tmp_path))
    publisher, _ = make_publisher(store, config, [_FlakyFeed(feed, 2)])

    with pytest.raises(OSError):
        publisher.publish_tick(RUN, LOG_SPEC, WEIGHTED_LOG, T)
    # The same process carries on with the next tick: the missed rows go out first.
    publisher.publish_tick(RUN, LOG_SPEC, WEIGHTED_LOG, T + minutes(15))

    value_ids = []
    for record in _feed_records(feed):
        value_ids.append(record['value_id'])
    assert value_ids == [1, 2, 3, 4, 5, 6]


def test_catch_up_skips_runs_recorded_as_shadow_or_backtest(store, config, tmp_path):
    add_fresh_inputs(store, ARTIST, T)
    store.conn.execute(
        'INSERT INTO runs (run_id, formula_id, formula_hash, mode, created_at) '
        "VALUES (2, 'log_v1', 'h', 'BACKTEST', ?)",
        (to_iso(T),),
    )
    feed = JsonlDestination(str(tmp_path))
    publisher, _ = make_publisher(store, config, [feed])
    publisher.run_ticks(2, LOG_SPEC, WEIGHTED_LOG, [T], write_feeds=False)
    publisher.run_ticks(RUN, LOG_SPEC, WEIGHTED_LOG, [T], write_feeds=False)

    assert publisher.catch_up() == 3
    for record in _feed_records(feed):
        assert record['run_id'] == RUN


def test_halt_alerts_once_and_recovery_alerts_once(store, config):
    add_fresh_inputs(store, ARTIST, T)
    publisher, alerts = make_publisher(store, config)

    statuses = []
    for step in range(6):
        tick_at = T + minutes(15 * step)
        ticks = publisher.publish_tick(RUN, LOG_SPEC, WEIGHTED_LOG, tick_at)
        statuses.append(_for_artist(ticks)[0].status)

    # Reddit was last measured at 11:57. It is carried, then halted from 13:00.
    assert statuses == [
        TickStatus.OK,
        TickStatus.CARRIED,
        TickStatus.CARRIED,
        TickStatus.CARRIED,
        TickStatus.HALTED,
        TickStatus.HALTED,
    ]
    halted = _for_artist(
        publisher.publish_tick(RUN, LOG_SPEC, WEIGHTED_LOG, T + minutes(60))
    )
    assert halted[0].value is None
    assert halted[0].flags == ('CARRIED:youtube_views', 'HALTED:reddit_posts')
    assert len(alerts.sent) == 1
    assert 'HALTED' in alerts.sent[0]
    assert ARTIST in alerts.sent[0]
    assert 'HALTED:reddit_posts' in alerts.sent[0]

    add_observation(store, ARTIST, 'reddit_posts', 44, T + minutes(87))
    add_observation(store, ARTIST, 'youtube_views', 5200, T + minutes(85))
    recovered = _for_artist(
        publisher.publish_tick(RUN, LOG_SPEC, WEIGHTED_LOG, T + minutes(90))
    )[0]
    publisher.publish_tick(RUN, LOG_SPEC, WEIGHTED_LOG, T + minutes(105))

    assert recovered.status == TickStatus.OK
    assert recovered.value == expected_log_value(5200, 44, 10**6)
    assert len(alerts.sent) == 2
    assert 'RECOVERED' in alerts.sent[1]
    assert ARTIST in alerts.sent[1]


def test_halted_stretch_leaves_state_untouched_and_recovery_uses_real_elapsed_time(
    store, config
):
    add_fresh_inputs(store, ARTIST, T, reddit=40)
    publisher, _ = make_publisher(store, config)
    ticks = []
    for step in range(6):
        ticks.append(T + minutes(15 * step))
    before = _for_artist(publisher.run_ticks(RUN, EMA_SPEC, EMA, ticks))

    last_computed = before[3]
    assert last_computed.status == TickStatus.CARRIED
    assert last_computed.state['last_tick'] == to_iso(T + minutes(45))
    assert last_computed.state['ticks'] == 4
    for halted in before[4:]:
        assert halted.status == TickStatus.HALTED
        assert halted.value is None
        assert halted.state == last_computed.state

    add_observation(store, ARTIST, 'reddit_posts', 400, T + minutes(87))
    add_observation(store, ARTIST, 'youtube_views', 5000, T + minutes(85))
    recovered = _for_artist(publisher.publish_tick(RUN, EMA_SPEC, EMA, T + minutes(90)))[
        0
    ]

    # 45 minutes since the last computed tick, not 15 minutes since the last halted one.
    assert recovered.status == TickStatus.OK
    assert recovered.state['elapsed_seconds'] == 2700
    assert recovered.state['last_tick'] == to_iso(T + minutes(90))
    assert recovered.state['ticks'] == 5
    raw = expected_log_value(5000, 400, 10**6)
    previous = last_computed.state['ema']
    alpha = 1 - math.exp(-2700 * math.log(2) / 3600)
    assert recovered.value == previous + alpha * (raw - previous)


def test_revise_writes_a_new_revision_and_leaves_the_original_untouched(
    store, config, tmp_path
):
    add_fresh_inputs(store, ARTIST, T - minutes(15), reddit=40)
    feed = JsonlDestination(str(tmp_path))
    publisher, _ = make_publisher(store, config, [feed])
    original = _for_artist(publisher.publish_tick(RUN, LOG_SPEC, WEIGHTED_LOG, T))[0]
    assert original.status == TickStatus.CARRIED
    original_row = store.conn.execute(
        'SELECT * FROM index_values WHERE value_id = ?', (original.value_id,)
    ).fetchone()

    # A backfill of the missed collection, declared available before T.
    backfill = add_observation(store, ARTIST, 'reddit_posts', 70, T - minutes(3))
    backfill = backfill._replace(obs_id=None, value=75.0, estimated_availability=True)
    backfill_id = store.insert_observation(backfill)
    assert not check_snapshot(store, config, original.value_id)

    revised_at = T + datetime.timedelta(days=3)
    revised = publisher.revise(original.value_id, 'reddit backfill', revised_at)

    assert revised.value_id != original.value_id
    assert revised.revision == 1
    assert revised.supersedes_value_id == original.value_id
    assert revised.tick_at == original.tick_at
    assert revised.run_id == original.run_id
    assert revised.published_at == revised_at
    assert revised.status == TickStatus.OK
    assert revised.value == expected_log_value(5000, 75, 10**6)
    assert revised.flags == ('ESTIMATED_AVAILABILITY', 'REVISION:reddit backfill')
    assert revised.inputs[0].obs_id == backfill_id
    assert check_snapshot(store, config, revised.value_id)

    assert read_tick(store, original.value_id) == original
    unchanged = store.conn.execute(
        'SELECT * FROM index_values WHERE value_id = ?', (original.value_id,)
    ).fetchone()
    assert unchanged == original_row
    assert _feed_records(feed)[-1]['value_id'] == revised.value_id
    assert _feed_records(feed)[-1]['revision'] == 1

    # Only the latest revision can be revised, so revisions form a single chain.
    with pytest.raises(ValueError, match='latest revision'):
        publisher.revise(original.value_id, 'again', revised_at)
    second = publisher.revise(revised.value_id, 'again', revised_at)
    assert second.revision == 2
    assert second.supersedes_value_id == revised.value_id
    # Publishing the original tick again is still a no-op that returns revision 0.
    again = _for_artist(publisher.publish_tick(RUN, LOG_SPEC, WEIGHTED_LOG, T))[0]
    assert again == original


def test_revise_after_restart_needs_the_formula(store, config):
    add_fresh_inputs(store, ARTIST, T)
    publisher, _ = make_publisher(store, config)
    original = publisher.publish_tick(RUN, LOG_SPEC, WEIGHTED_LOG, T)[0]

    restarted, _ = make_publisher(store, config)
    with pytest.raises(ValueError, match='pass spec and function'):
        restarted.revise(original.value_id, 'fix', T + minutes(60))
    revised = restarted.revise(
        original.value_id, 'fix', T + minutes(60), LOG_SPEC, WEIGHTED_LOG
    )
    assert revised.revision == 1
    assert revised.value == original.value


def test_same_ticks_under_two_run_ids_give_identical_values(store, config, tmp_path):
    ticks = seed_two_days(store, ARTIST)
    seed_two_days(store, OTHER_ARTIST, scale=3)
    feed = JsonlDestination(str(tmp_path))
    publisher, alerts = make_publisher(store, config, [feed])
    # The runs table is what tells the feed which runs are not live, so the backtest and
    # the shadow run are recorded there, as the app always does.
    for run_id, mode in ((10, 'BACKTEST'), (11, 'SHADOW')):
        store.conn.execute(
            'INSERT INTO runs (run_id, formula_id, formula_hash, mode, created_at) '
            "VALUES (?, 'ema_v1', 'h', ?, ?)",
            (run_id, mode, to_iso(ticks[0])),
        )

    # A backtest: every tick in one call, nothing sent to the feed.
    backtest = publisher.run_ticks(10, EMA_SPEC, EMA, ticks, write_feeds=False)
    assert _feed_records(feed) == []
    assert alerts.sent == []
    # A shadow run under another id.
    shadow = publisher.run_ticks(11, EMA_SPEC, EMA, ticks, write_feeds=False)
    # Live publishing: one tick per call, as the scheduler does it.
    live = []
    for tick_at in ticks:
        live.extend(publisher.publish_tick(12, EMA_SPEC, EMA, tick_at))

    assert len(backtest) == len(ticks) * 3
    seen_statuses = set()
    for index in range(len(backtest)):
        assert _comparable(backtest[index]) == _comparable(shadow[index])
        assert _comparable(backtest[index]) == _comparable(live[index])
        seen_statuses.add(backtest[index].status)
    # The series is not trivially all OK.
    assert seen_statuses == set(TickStatus)
    # Only the live run reached the feed, and it raised alerts for the halted stretch.
    for record in _feed_records(feed):
        assert record['run_id'] == 12
    assert len(_feed_records(feed)) == len(live)
    assert len(alerts.sent) == 4


def test_ticks_out_of_order_are_rejected(store, config):
    publisher, _ = make_publisher(store, config)
    with pytest.raises(ValueError, match='increasing'):
        publisher.run_ticks(RUN, LOG_SPEC, WEIGHTED_LOG, [T + minutes(15), T])


def test_truncated_input_keeps_the_tick_ok_through_the_publisher(store, config):
    add_fresh_inputs(store, ARTIST, T)
    add_observation(
        store, ARTIST, 'reddit_posts', 1000, T - minutes(2), status=ObsStatus.TRUNCATED
    )
    publisher, _ = make_publisher(store, config)
    tick = publisher.publish_tick(RUN, LOG_SPEC, WEIGHTED_LOG, T)[0]
    assert tick.status == TickStatus.OK
    assert tick.flags == ('TRUNCATED:reddit_posts',)


def test_tick_times_are_aligned_to_the_epoch_and_exclude_the_end():
    assert tick_times(utc(2026, 12, 1, 12, 0), utc(2026, 12, 1, 13, 0), 900) == [
        utc(2026, 12, 1, 12, 0),
        utc(2026, 12, 1, 12, 15),
        utc(2026, 12, 1, 12, 30),
        utc(2026, 12, 1, 12, 45),
    ]
    assert tick_times(utc(2026, 12, 1, 12, 0, 1), utc(2026, 12, 1, 12, 31), 900) == [
        utc(2026, 12, 1, 12, 15),
        utc(2026, 12, 1, 12, 30),
    ]
    just_after = utc(2026, 12, 1, 12, 0) + datetime.timedelta(microseconds=1)
    assert tick_times(just_after, utc(2026, 12, 1, 12, 15), 900) == []
    assert tick_times(utc(2026, 12, 1, 12, 7), utc(2026, 12, 1, 12, 7), 900) == []
    assert tick_times(utc(2026, 12, 1, 23, 50), utc(2026, 12, 2, 2, 0), 3600) == [
        utc(2026, 12, 2, 0, 0),
        utc(2026, 12, 2, 1, 0),
    ]

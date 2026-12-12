import datetime

from attention_index.models import ObsStatus
from attention_index.snapshot import snapshot
from attention_index.util.timeutil import utc
from tests.helpers import add_observation

T = utc(2026, 12, 1, 12, 0)


def _minutes(count: int) -> datetime.timedelta:
    return datetime.timedelta(minutes=count)


def test_picks_latest_usable_observation_per_metric(store):
    add_observation(store, 'a', 'reddit_posts', 10, T - _minutes(33))
    newest = add_observation(store, 'a', 'reddit_posts', 12, T - _minutes(3))
    views = add_observation(store, 'a', 'youtube_views', 500, T - _minutes(5))
    add_observation(store, 'b', 'reddit_posts', 99, T - _minutes(3))

    result = snapshot(store, 'a', T)

    assert result.as_of == T
    assert sorted(result.observations) == ['reddit_posts', 'youtube_views']
    assert result.observations['reddit_posts'].obs_id == newest.obs_id
    assert result.observations['youtube_views'].obs_id == views.obs_id


# Proof test 2: data that arrives later never changes the snapshot at T.
def test_later_data_never_changes_an_earlier_snapshot(store):
    add_observation(store, 'a', 'reddit_posts', 10, T - _minutes(18))
    before = snapshot(store, 'a', T)

    # Measured before T but only available after T: a late arrival.
    add_observation(
        store, 'a', 'reddit_posts', 11, T - _minutes(3), available_in_seconds=600
    )
    # Measured after T.
    add_observation(store, 'a', 'reddit_posts', 12, T + _minutes(12))
    # A different metric that did not exist before.
    add_observation(store, 'a', 'youtube_views', 5, T + _minutes(1))

    assert snapshot(store, 'a', T) == before


def test_late_arrival_is_used_at_the_next_tick(store):
    add_observation(store, 'a', 'reddit_posts', 10, T - _minutes(18))
    late = add_observation(
        store, 'a', 'reddit_posts', 11, T - _minutes(3), available_in_seconds=600
    )

    assert snapshot(store, 'a', T).observations['reddit_posts'].value == 10
    next_tick = snapshot(store, 'a', T + _minutes(15))
    assert next_tick.observations['reddit_posts'].obs_id == late.obs_id


# An observation available at exactly T is excluded, so the result does not depend on
# whether the collector or the publisher happened to run first at T.
def test_available_exactly_at_tick_is_excluded(store):
    add_observation(store, 'a', 'reddit_posts', 10, T - _minutes(18))
    add_observation(store, 'a', 'reddit_posts', 11, T, available_in_seconds=0)

    assert snapshot(store, 'a', T).observations['reddit_posts'].value == 10
    assert snapshot(store, 'a', T + _minutes(15)).observations['reddit_posts'].value == 11


def test_unusable_observations_are_never_chosen(store):
    good = add_observation(store, 'a', 'reddit_posts', 10, T - _minutes(33))
    add_observation(
        store, 'a', 'reddit_posts', None, T - _minutes(18), status=ObsStatus.PARTIAL
    )
    add_observation(
        store, 'a', 'reddit_posts', None, T - _minutes(3), status=ObsStatus.FAILED
    )

    assert snapshot(store, 'a', T).observations['reddit_posts'].obs_id == good.obs_id


def test_truncated_is_usable(store):
    capped = add_observation(
        store, 'a', 'reddit_posts', 1000, T - _minutes(3), status=ObsStatus.TRUNCATED
    )
    assert snapshot(store, 'a', T).observations['reddit_posts'].obs_id == capped.obs_id


def test_metric_with_no_data_is_absent(store):
    assert snapshot(store, 'a', T).observations == {}


def test_tie_on_window_end_takes_latest_arrival(store):
    add_observation(
        store, 'a', 'reddit_posts', 10, T - _minutes(3), available_in_seconds=5
    )
    retry = add_observation(
        store, 'a', 'reddit_posts', 11, T - _minutes(3), available_in_seconds=40
    )
    assert snapshot(store, 'a', T).observations['reddit_posts'].obs_id == retry.obs_id

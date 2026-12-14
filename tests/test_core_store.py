import sqlite3

import pytest

from attention_index.destination import JsonlDestination, SqliteDestination, read_tick
from attention_index.models import IndexTick, ObsStatus, TickInput, TickStatus
from attention_index.util.timeutil import utc
from tests.helpers import add_observation

T = utc(2026, 12, 1, 12, 0)


def _tick(obs_id: int, value: float | None = 123.5, status=TickStatus.OK) -> IndexTick:
    inputs = (TickInput('reddit_posts', obs_id, 10.0, ObsStatus.OK, 180, False),)
    return IndexTick(
        None, 1, 'a', T, 0, None, 'baseline_v1', 'hash', value, status,
        {'reddit_posts': 71.9}, {}, inputs, (), T,
    )  # fmt: skip


def test_append_only_tables_reject_update_and_delete(store):
    obs = add_observation(store, 'a', 'reddit_posts', 10, T)
    with pytest.raises(sqlite3.IntegrityError, match='append-only'):
        store.conn.execute(
            'UPDATE observations SET value = 0 WHERE obs_id = ?', (obs.obs_id,)
        )
    with pytest.raises(sqlite3.IntegrityError, match='append-only'):
        store.conn.execute('DELETE FROM observations')


def test_failure_cannot_be_stored_as_a_number(store):
    with pytest.raises(sqlite3.IntegrityError):
        add_observation(store, 'a', 'reddit_posts', 0, T, status=ObsStatus.FAILED)
    with pytest.raises(sqlite3.IntegrityError):
        add_observation(store, 'a', 'reddit_posts', None, T, status=ObsStatus.OK)


def test_duplicate_job_slot_is_rejected(store):
    sql = (
        'INSERT INTO jobs (source, artist, scheduled_at, deadline, status, run_after, '
        "created_at) VALUES ('reddit', 'a', 't', 'd', 'PENDING', 't', 't')"
    )
    store.conn.execute(sql)
    with pytest.raises(sqlite3.IntegrityError):
        store.conn.execute(sql)


def test_transaction_rolls_back_everything_on_error(store):
    with pytest.raises(RuntimeError), store.transaction():
        add_observation(store, 'a', 'reddit_posts', 10, T)
        raise RuntimeError('crash mid-write')
    assert store.conn.execute('SELECT COUNT(*) FROM observations').fetchone()[0] == 0


def test_tick_round_trips_with_lineage(store):
    obs = add_observation(store, 'a', 'reddit_posts', 10, T)
    written = SqliteDestination(store).write(_tick(obs.obs_id))
    assert written.value_id is not None
    assert read_tick(store, written.value_id) == written


def test_same_tick_cannot_be_published_twice(store):
    obs = add_observation(store, 'a', 'reddit_posts', 10, T)
    destination = SqliteDestination(store)
    destination.write(_tick(obs.obs_id))
    with pytest.raises(sqlite3.IntegrityError):
        destination.write(_tick(obs.obs_id))
    assert store.conn.execute('SELECT COUNT(*) FROM index_inputs').fetchone()[0] == 1


def test_halted_tick_has_no_value(store):
    obs = add_observation(store, 'a', 'reddit_posts', 10, T)
    destination = SqliteDestination(store)
    with pytest.raises(sqlite3.IntegrityError):
        destination.write(_tick(obs.obs_id, value=55.0, status=TickStatus.HALTED))
    destination.write(_tick(obs.obs_id, value=None, status=TickStatus.HALTED))


def test_jsonl_feed_skips_values_it_already_has(store, tmp_path):
    obs = add_observation(store, 'a', 'reddit_posts', 10, T)
    written = SqliteDestination(store).write(_tick(obs.obs_id))

    feed = JsonlDestination(str(tmp_path))
    feed.write(written)
    feed.write(written)

    reopened = JsonlDestination(str(tmp_path))
    reopened.write(written)
    assert reopened.last_value_id == written.value_id
    with open(reopened.ticks_path) as handle:
        assert len(handle.readlines()) == 1

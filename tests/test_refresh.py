import posixpath

import pytest

from attention_index import app
from attention_index.alerts import LogAlerts
from attention_index.config import Config, load_config
from attention_index.faults import load_fault_plan
from attention_index.scheduler import first_refresh_at_or_after, refresh_deadline
from attention_index.store import Store
from attention_index.util.timeutil import utc

START = utc(2026, 12, 3, 9, 0, 0)
END = utc(2026, 12, 3, 12, 0, 0)
START_ISO = '2026-12-03T09:00:00Z'


def _with_refresh(config: Config, source_id: str, lead: int, stagger: int) -> Config:
    sources = []
    for source in config.sources:
        if source.source_id == source_id:
            source = source._replace(
                refresh_lead_seconds=lead, refresh_stagger_seconds=stagger
            )
        sources.append(source)
    return config._replace(sources=tuple(sources))


def _ages(store: Store, metric: str) -> list[int]:
    rows = store.conn.execute(
        'SELECT i.age_seconds FROM index_inputs i JOIN index_values v '
        'ON v.value_id = i.value_id WHERE i.metric = ? AND v.tick_at >= ? '
        'ORDER BY v.tick_at, v.artist',
        (metric, START_ISO),
    ).fetchall()
    ages = []
    for row in rows:
        ages.append(row[0])
    return ages


def _run(tmp_path, config: Config, fault_plan=None) -> Store:
    store = Store(posixpath.join(str(tmp_path), 'index.db'))
    app.simulate(
        store, config, START, END, 'baseline_v1', LogAlerts(), fault_plan=fault_plan
    )
    return store


def test_refresh_slot_times():
    source = (
        load_config('config')
        .source('reddit')
        ._replace(refresh_lead_seconds=30, refresh_stagger_seconds=5)
    )
    at = utc(2026, 12, 3, 9, 1, 0)
    assert first_refresh_at_or_after(source, 0, at) == utc(2026, 12, 3, 9, 14, 30)
    assert first_refresh_at_or_after(source, 2, at) == utc(2026, 12, 3, 9, 14, 40)
    late = utc(2026, 12, 3, 9, 14, 40)
    assert refresh_deadline(source, late) == utc(2026, 12, 3, 9, 15)


def test_without_refresh_inputs_are_as_old_as_the_lead(tmp_path):
    store = _run(tmp_path, load_config('config'))
    ages = _ages(store, 'reddit_posts')
    assert min(ages) >= 150
    store.close()


def test_late_fetch_makes_inputs_fresher_and_replay_still_exact(tmp_path):
    config = _with_refresh(load_config('config'), 'reddit', 30, 5)
    store = _run(tmp_path, config)
    ages = sorted(_ages(store, 'reddit_posts'))
    # Most ticks used the late fetch. A late fetch that was too slow for the tick falls
    # back to the early one, which is the point of keeping both.
    assert ages[len(ages) // 2] <= 30
    assert max(ages) <= 200
    jobs = store.conn.execute(
        "SELECT COUNT(*) FROM jobs WHERE source = 'reddit' AND scheduled_at >= ? "
        'AND scheduled_at < ?',
        (START_ISO, '2026-12-03T10:00:00Z'),
    ).fetchone()[0]
    assert jobs == 2 * 4 * 3
    for result in app.verify(store, config):
        assert result.replay_mismatches == 0
        assert result.snapshot_mismatches == 0
    store.close()


def test_faults_with_a_late_fetch_lose_no_tick(tmp_path):
    config = _with_refresh(load_config('config'), 'reddit', 30, 5)
    plan = load_fault_plan('config/faults_demo.yaml')
    store = _run(tmp_path, config, plan)
    rows = store.conn.execute(
        'SELECT status, COUNT(*) FROM index_values WHERE tick_at >= ? GROUP BY status',
        (START_ISO,),
    ).fetchall()
    total = 0
    for _, count in rows:
        total += count
    assert total == 12 * 3
    for row in store.conn.execute('SELECT value FROM index_values').fetchall():
        assert row[0] is None or row[0] > 0
    store.close()


def test_refresh_lead_must_leave_room_for_every_artist(tmp_path):
    config = _with_refresh(load_config('config'), 'reddit', 10, 5)
    with pytest.raises(ValueError, match='too short'):
        _run(tmp_path, config)

import datetime

from attention_index.collector import backfill
from attention_index.faults import FAULT_KINDS, load_fault_plan, parse_fault_plan
from attention_index.store import Store
from attention_index.util.timeutil import from_iso, utc
from tests.test_ingestion_common import (
    START,
    assert_one_observation_set_per_job,
    at,
    query,
    run_until,
    scalar,
    start_harness,
)

# The kinds of config/faults_demo.yaml, packed into two days.
_TWO_DAY_FAULTS = {
    'faults': [
        {
            'source': 'reddit',
            'kind': 'server_error',
            'start': '2026-12-01T09:50:00Z',
            'end': '2026-12-01T12:20:00Z',
        },
        {
            'source': 'youtube',
            'kind': 'rate_limit',
            'retry_after': 90,
            'start': '2026-12-01T15:55:00Z',
            'end': '2026-12-01T15:56:00Z',
        },
        {
            'source': 'youtube',
            'kind': 'quota_exhausted',
            'start': '2026-12-02T04:50:00Z',
            'end': '2026-12-02T05:30:00Z',
        },
        {
            'source': 'reddit',
            'kind': 'partial_page',
            'start': '2026-12-01T20:10:00Z',
            'end': '2026-12-01T20:14:00Z',
        },
        {
            'source': 'spotify',
            'kind': 'schema_change',
            'start': '2026-12-01T23:00:00Z',
            'end': '2026-12-02T23:00:00Z',
        },
        {
            'source': 'reddit',
            'kind': 'late',
            'latency_seconds': 400,
            'start': '2026-12-02T13:25:00Z',
            'end': '2026-12-02T13:29:00Z',
        },
        {
            'source': 'youtube',
            'artist': 'bad_bunny',
            'kind': 'crash',
            'start': '2026-12-01T20:54:00Z',
            'end': '2026-12-01T20:56:00Z',
        },
        {
            'source': 'reddit',
            'artist': 'charli_xcx',
            'kind': 'zero',
            'confirm': False,
            'start': '2026-12-02T16:40:00Z',
            'end': '2026-12-02T16:44:00Z',
        },
        {
            'source': 'reddit',
            'kind': 'timeout',
            'start': '2026-12-01T06:27:00Z',
            'end': '2026-12-01T06:27:15Z',
        },
        {
            'source': 'youtube',
            'artist': 'cameron_winter',
            'kind': 'timeout',
            'start': '2026-12-02T17:55:00Z',
            'end': '2026-12-02T17:55:55Z',
        },
        {
            'source': 'spotify',
            'artist': 'cameron_winter',
            'kind': 'permanent',
            'start': '2026-12-02T23:50:00Z',
            'end': '2026-12-02T23:51:00Z',
        },
    ]
}

_TABLES = {
    'jobs': 'job_id',
    'raw_responses': 'raw_id',
    'observations': 'obs_id',
    'quota_usage': 'source, kind, window_start',
    'source_state': 'source',
}


def _dump(store: Store) -> dict:
    tables = {}
    for table in sorted(_TABLES):
        tables[table] = query(store, f'SELECT * FROM {table} ORDER BY {_TABLES[table]}')
    return tables


def _two_day_run(config) -> tuple[dict, list[str]]:
    store = Store(':memory:')
    harness = start_harness(store, config, parse_fault_plan(_TWO_DAY_FAULTS))
    run_until(harness, START + datetime.timedelta(days=2))
    assert_one_observation_set_per_job(store, config)
    result = (_dump(store), harness.alerts.sent)
    store.close()
    return result


def test_two_day_run_with_faults_is_repeatable_row_for_row(config):
    first, first_alerts = _two_day_run(config)
    second, second_alerts = _two_day_run(config)

    for table in sorted(_TABLES):
        assert len(first[table]) == len(second[table])
        for row_a, row_b in zip(first[table], second[table], strict=True):
            assert row_a == row_b
    assert first_alerts == second_alerts

    # The run was not trivially empty: every kind of outcome is in it.
    assert len(first['jobs']) == 2 * (96 + 24 + 1) * 3
    statuses = set()
    for row in first['observations']:
        statuses.add(row[7])
    assert statuses == {'OK', 'TRUNCATED', 'PARTIAL', 'INVALID', 'FAILED'}
    job_statuses = set()
    for row in first['jobs']:
        job_statuses.add(row[5])
    assert job_statuses == {'DONE', 'FAILED'}
    assert len(first_alerts) >= 6


def test_demo_fault_plan_loads_and_covers_the_demo_story(config):
    plan = load_fault_plan('config/faults_demo.yaml')
    start = utc(2026, 12, 1)
    end = utc(2026, 12, 8)
    kinds = set()
    for fault in plan.faults:
        kinds.add(fault.kind)
        assert fault.kind in FAULT_KINDS
        assert start <= fault.start < fault.end <= end
        config.source(fault.source)
        if fault.artist is not None:
            config.artist(fault.artist)
    assert kinds >= {
        'server_error',
        'rate_limit',
        'quota_exhausted',
        'partial_page',
        'schema_change',
        'late',
        'crash',
        'timeout',
    }

    # The Reddit outage is long enough for Reddit input to pass halt_after_seconds.
    outage = plan.for_source('reddit')[0]
    assert outage.kind == 'server_error'
    length = (outage.end - outage.start).total_seconds()
    assert length == 9000
    assert length > config.source('reddit').halt_after_seconds + 3600

    # A plan with no fault for a source leaves its adapter alone.
    marker = object()
    assert (
        load_fault_plan('config/faults_demo.yaml').wrap(
            config.source('spotify')._replace(source_id='other'), marker
        )
        is marker
    )


def test_demo_fault_plan_outage_leaves_a_gap_longer_than_halt_after(store, config):
    harness = start_harness(
        store, config, load_fault_plan('config/faults_demo.yaml'), start=at(9, day=2)
    )
    run_until(harness, at(13, day=2))
    usable = query(
        store,
        "SELECT window_end FROM observations WHERE source = 'reddit' "
        "AND artist = 'bad_bunny' AND metric = 'reddit_posts' AND value IS NOT NULL "
        'ORDER BY window_end',
    )
    longest = datetime.timedelta(0)
    for position in range(1, len(usable)):
        gap = from_iso(usable[position][0]) - from_iso(usable[position - 1][0])
        longest = max(longest, gap)
    assert longest > datetime.timedelta(
        seconds=config.source('reddit').halt_after_seconds
    )
    assert longest < datetime.timedelta(hours=3)
    # Collection is back on schedule at the end.
    assert from_iso(usable[-1][0]) == at(12, 57, day=2)
    assert_one_observation_set_per_job(store, config)


def test_clean_day_stays_inside_the_youtube_search_budget(store, config):
    harness = start_harness(store, config)
    run_until(harness, START + datetime.timedelta(days=1))
    searches = scalar(
        store,
        "SELECT SUM(used) FROM quota_usage WHERE source = 'youtube' AND kind = 'search'",
    )
    assert searches == 72
    assert searches <= config.source('youtube').quotas['search']
    # No quota day holds more than the daily limit either.
    for (used,) in query(store, "SELECT used FROM quota_usage WHERE kind = 'search'"):
        assert used <= 72

    assert harness.alerts.sent == []
    assert scalar(store, "SELECT COUNT(*) FROM jobs WHERE status != 'DONE'") == 0
    assert scalar(store, 'SELECT COUNT(*) FROM jobs') == (96 + 24 + 1) * 3
    assert scalar(store, 'SELECT COUNT(*) FROM jobs WHERE attempts != 1') == 0
    assert (
        scalar(
            store,
            "SELECT COUNT(*) FROM observations WHERE status NOT IN ('OK', 'TRUNCATED')",
        )
        == 0
    )
    assert_one_observation_set_per_job(store, config)


def test_backfill_writes_estimated_observations_once(store, config):
    start = at(0)
    end = at(6)
    written = backfill(store, config, start, end, 120)
    # 24 Reddit slots and 6 YouTube slots for three artists. Spotify has none before
    # 06:00.
    assert written == (24 + 6) * 3
    rows = query(
        store,
        'SELECT o.scheduled_at, o.window_end, o.available_at, o.estimated_availability, '
        'o.status, o.value, o.raw_id, j.status, r.fetched_at, o.detail '
        'FROM observations o JOIN jobs j ON j.job_id = o.job_id '
        'JOIN raw_responses r ON r.raw_id = o.raw_id',
    )
    assert len(rows) == 24 * 3 * 3 + 6 * 3 * 4
    for row in rows:
        assert row[0] == row[1]
        assert from_iso(row[2]) == from_iso(row[1]) + datetime.timedelta(seconds=120)
        assert row[3] == 1
        assert row[4] in ('OK', 'TRUNCATED')
        assert row[5] is not None
        assert row[7] == 'DONE'
        assert row[8] == row[1]
        assert 'backfilled' in row[9]

    # A second pass over the same or an overlapping range adds nothing.
    assert backfill(store, config, start, end, 120) == 0
    assert backfill(store, config, at(3), at(7), 120) == (4 + 1) * 3
    assert_one_observation_set_per_job(store, config)


def test_backfill_gives_the_values_a_live_run_collects_and_skips_live_slots(config):
    live_store = Store(':memory:')
    harness = start_harness(live_store, config)
    run_until(harness, at(3))
    live = query(
        live_store,
        'SELECT source, artist, metric, scheduled_at, window_end, value, status '
        'FROM observations ORDER BY source, artist, metric, scheduled_at',
    )

    filled_store = Store(':memory:')
    backfill(filled_store, config, at(0), at(3), 60)
    filled = query(
        filled_store,
        'SELECT source, artist, metric, scheduled_at, window_end, value, status '
        'FROM observations ORDER BY source, artist, metric, scheduled_at',
    )
    assert filled == live

    # Slots already collected live are left alone; only the new hour is added.
    before = scalar(live_store, 'SELECT COUNT(*) FROM observations')
    assert backfill(live_store, config, at(0), at(4), 60) == (4 + 1) * 3
    after = scalar(live_store, 'SELECT COUNT(*) FROM observations')
    assert after - before == 4 * 3 * 3 + 3 * 4
    assert (
        scalar(
            live_store,
            'SELECT COUNT(*) FROM observations WHERE estimated_availability = 1',
        )
        == after - before
    )
    assert_one_observation_set_per_job(live_store, config)
    live_store.close()
    filled_store.close()

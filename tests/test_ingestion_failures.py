import datetime
import json
import posixpath
import sqlite3

import pytest

from attention_index.interfaces import QuotaExhausted, WorkerCrash
from attention_index.models import ObsStatus
from attention_index.store import Store
from attention_index.util.timeutil import from_iso, to_iso
from tests.helpers import add_observation
from tests.test_ingestion_common import (
    assert_one_observation_set_per_job,
    at,
    make_fault,
    plan_of,
    query,
    run_until,
    scalar,
    start_harness,
    with_source,
)

_JOB_SQL = (
    'SELECT job_id, status, attempts, last_error, finished_at, lease_until FROM jobs '
    'WHERE source = ? AND artist = ? AND scheduled_at = ?'
)


def _job(store, source: str, artist: str, scheduled_at: datetime.datetime):
    rows = query(store, _JOB_SQL, (source, artist, to_iso(scheduled_at)))
    assert len(rows) == 1
    return rows[0]


def _raw_count(store, job_id: int) -> int:
    return scalar(store, 'SELECT COUNT(*) FROM raw_responses WHERE job_id = ?', (job_id,))


def _observations(store, job_id: int) -> list:
    return query(
        store,
        'SELECT metric, value, status, window_end, available_at, raw_id, detail '
        'FROM observations WHERE job_id = ? ORDER BY metric',
        (job_id,),
    )


# ---- worker crash ----------------------------------------------------------------------


def test_crash_mid_job_is_retried_after_the_lease_without_duplicates(store, config):
    crash = make_fault('youtube', 'crash', at(0, 54), at(0, 56), artist='bad_bunny')
    harness = start_harness(store, config, plan_of(crash))

    run_until(harness, at(0, 56, 30))
    job_id, status, attempts, _, finished_at, lease_until = _job(
        store, 'youtube', 'bad_bunny', at(0, 55)
    )
    assert status == 'LEASED'
    assert attempts == 1
    assert finished_at is None
    assert from_iso(lease_until) == at(0, 57)
    assert _observations(store, job_id) == []
    assert _raw_count(store, job_id) == 0
    assert harness.collector.worker.next_wake() == at(0, 57)

    run_until(harness, at(2))
    job_id, status, attempts, last_error, finished_at, lease_until = _job(
        store, 'youtube', 'bad_bunny', at(0, 55)
    )
    assert status == 'DONE'
    assert attempts == 2
    assert last_error is None
    assert lease_until is None
    assert from_iso(finished_at) == at(0, 57)
    rows = _observations(store, job_id)
    assert len(rows) == 4
    for row in rows:
        assert row[1] is not None
        assert from_iso(row[3]) == at(0, 57)
    assert _raw_count(store, job_id) == 1
    # The calls of the crashed attempt were made, so they stay counted: 6 jobs + 1 retry.
    assert harness.collector.source_status('youtube').quota_used['search'] == 7
    assert_one_observation_set_per_job(store, config)


def test_crash_mid_job_stores_nothing_from_the_crashed_attempt(store, config):
    crash = make_fault('youtube', 'crash', at(0, 54), at(0, 56), artist='bad_bunny')
    harness = start_harness(store, config, plan_of(crash))
    run_until(harness, at(0, 56, 30))
    job_id = _job(store, 'youtube', 'bad_bunny', at(0, 55))[0]
    assert _raw_count(store, job_id) == 0
    run_until(harness, at(1))
    raws = query(store, 'SELECT attempt FROM raw_responses WHERE job_id = ?', (job_id,))
    assert raws == [(2,)]


def test_crash_between_the_writes_of_one_job_rolls_everything_back(
    store, config, monkeypatch
):
    harness = start_harness(store, config)
    real_insert = store.insert_observation
    calls = []

    def crash_on_second_insert(obs):
        calls.append(obs.metric)
        if len(calls) == 2:
            raise WorkerCrash('died between two observation rows')
        return real_insert(obs)

    monkeypatch.setattr(store, 'insert_observation', crash_on_second_insert)

    # The first Reddit job at 00:12:00 dies after one of its three observations.
    run_until(harness, at(0, 12, 5))
    job_id, status, attempts, _, _, lease_until = _job(
        store, 'reddit', 'bad_bunny', at(0, 12)
    )
    assert len(calls) == 2
    assert status == 'LEASED'
    assert from_iso(lease_until) == at(0, 13)
    assert scalar(store, 'SELECT COUNT(*) FROM observations') == 0
    assert scalar(store, 'SELECT COUNT(*) FROM raw_responses') == 0

    run_until(harness, at(0, 20))
    job_id, status, attempts, _, finished_at, _ = _job(
        store, 'reddit', 'bad_bunny', at(0, 12)
    )
    assert status == 'DONE'
    assert attempts == 2
    assert from_iso(finished_at) == at(0, 13)
    assert len(_observations(store, job_id)) == 3
    assert _raw_count(store, job_id) == 1
    assert scalar(store, 'SELECT COUNT(*) FROM jobs') == 3
    assert_one_observation_set_per_job(store, config)


# ---- rate limit and quota --------------------------------------------------------------


def test_429_pauses_only_its_own_source(store, config):
    limit = make_fault('youtube', 'rate_limit', at(0, 55), at(0, 55, 30), retry_after=600)
    harness = start_harness(store, config, plan_of(limit))

    run_until(harness, at(1))
    youtube = harness.collector.source_status('youtube')
    assert youtube.blocked_until == at(1, 5)
    assert youtube.pause_reason == 'rate limited'
    assert harness.collector.source_status('reddit').blocked_until is None
    assert harness.collector.source_status('spotify').blocked_until is None
    assert (
        scalar(store, "SELECT COUNT(*) FROM observations WHERE source = 'youtube'") == 0
    )
    # Only the first YouTube job met the 429. The other two never called the API.
    assert harness.collector.source_status('youtube').quota_used['search'] == 0

    run_until(harness, at(1, 30))
    assert harness.collector.source_status('youtube').blocked_until is None

    # All three YouTube jobs waited for the pause and then ran, on their first attempt.
    rows = query(
        store,
        'SELECT j.attempts, j.status, o.window_end, o.status FROM jobs j '
        "JOIN observations o ON o.job_id = j.job_id WHERE j.source = 'youtube'",
    )
    assert len(rows) == 12
    for attempts, job_status, window_end, obs_status in rows:
        assert attempts == 1
        assert job_status == 'DONE'
        assert from_iso(window_end) == at(1, 5)
        assert obs_status in ('OK', 'TRUNCATED')

    # Reddit collected every slot at its scheduled second throughout.
    reddit = query(
        store,
        'SELECT scheduled_at, window_end, status FROM observations '
        "WHERE source = 'reddit'",
    )
    assert len(reddit) == 6 * 3 * 3
    for scheduled_at, window_end, status in reddit:
        assert window_end == scheduled_at
        assert status == 'OK'
    assert_one_observation_set_per_job(store, config)


def test_daily_quota_survives_a_restart(config, tmp_path):
    path = posixpath.join(str(tmp_path), 'index.db')
    limited = with_source(config, 'youtube', quotas={'search': 4, 'stats': 10000})

    first_store = Store(path)
    first = start_harness(first_store, limited)
    run_until(first, at(2))
    # 00:55 used three searches, 01:55:00 the fourth. The fifth call was refused.
    assert first.collector.source_status('youtube').quota_used['search'] == 4
    assert first.alerts.sent == [
        'youtube: daily quota exhausted, paused until 2026-12-01T08:00:00Z'
    ]
    raw_before = scalar(
        first_store, "SELECT COUNT(*) FROM raw_responses WHERE source = 'youtube'"
    )
    assert raw_before == 4
    first_store.close()

    # A new process: new connection, new collector, nothing kept in memory.
    second_store = Store(path)
    second = start_harness(second_store, limited, start=at(2))
    status = second.collector.source_status('youtube')
    assert status.quota_used['search'] == 4
    assert status.quota_limit['search'] == 4
    assert status.blocked_until == at(8)
    with pytest.raises(QuotaExhausted) as caught:
        second.collector.gate('youtube').acquire('search')
    assert caught.value.reset_at == at(8)

    run_until(second, at(7, 50))
    assert (
        scalar(
            second_store, "SELECT COUNT(*) FROM raw_responses WHERE source = 'youtube'"
        )
        == raw_before
    )
    # Jobs that cannot run before their deadline are closed as FAILED, visibly.
    failed = query(
        second_store,
        'SELECT j.attempts, j.last_error, o.value, o.status FROM jobs j '
        'JOIN observations o ON o.job_id = j.job_id '
        "WHERE j.source = 'youtube' AND j.status = 'FAILED'",
    )
    # 01:55:20 and 01:55:40, then five full hours of three artists, four metrics each.
    assert len(failed) == (2 + 15) * 4
    for _attempts, last_error, value, obs_status in failed:
        assert 'quota exhausted until 2026-12-01T08:00:00Z' in last_error
        assert value is None
        assert obs_status == 'FAILED'
    # Reddit was never affected.
    assert (
        scalar(second_store, "SELECT COUNT(*) FROM jobs WHERE source = 'reddit'")
        == scalar(
            second_store,
            "SELECT COUNT(*) FROM jobs WHERE source = 'reddit' AND status = 'DONE'",
        )
        == 31 * 3
    )

    # After the reset the 07:55 jobs, which were still inside their deadline, collect.
    run_until(second, at(8, 30))
    resumed = query(
        second_store,
        'SELECT scheduled_at, finished_at, status FROM jobs '
        "WHERE source = 'youtube' AND scheduled_at >= '2026-12-01T07:55:00Z'",
    )
    assert len(resumed) == 3
    for _scheduled_at, finished_at, job_status in resumed:
        assert from_iso(finished_at) == at(8)
        assert job_status == 'DONE'
    assert second.collector.source_status('youtube').quota_used['search'] == 3
    assert_one_observation_set_per_job(second_store, limited)
    second_store.close()


def test_quota_exhausted_reported_by_the_api_pauses_and_alerts_once(store, config):
    quota = make_fault('youtube', 'quota_exhausted', at(0, 50), at(1, 30))
    harness = start_harness(store, config, plan_of(quota))
    run_until(harness, at(3))
    assert harness.alerts.sent == [
        'youtube: daily quota exhausted, paused until 2026-12-01T08:00:00Z'
    ]
    assert (
        scalar(store, "SELECT COUNT(*) FROM raw_responses WHERE source = 'youtube'") == 0
    )
    assert (
        scalar(store, "SELECT COUNT(*) FROM jobs WHERE source = 'youtube'")
        == scalar(
            store,
            "SELECT COUNT(*) FROM jobs WHERE source = 'youtube' AND status = 'FAILED' "
            'AND attempts = 0',
        )
        == 9
    )
    assert_one_observation_set_per_job(store, config)


# ---- outage, breaker, never a zero -----------------------------------------------------


def test_outage_writes_failed_observations_never_zero_and_then_resumes(store, config):
    outage = make_fault('reddit', 'server_error', at(0, 10), at(1, 20))
    harness = start_harness(store, config, plan_of(outage))
    run_until(harness, at(2))

    # Slots 00:12 to 00:57 fall entirely inside the outage.
    during = query(
        store,
        'SELECT j.status, j.finished_at, j.deadline, o.value, o.status, o.raw_id, '
        'o.detail FROM jobs j JOIN observations o ON o.job_id = j.job_id '
        "WHERE j.source = 'reddit' AND j.scheduled_at < '2026-12-01T01:00:00Z'",
    )
    assert len(during) == 4 * 3 * 3
    for job_status, finished_at, deadline, value, obs_status, raw_id, detail in during:
        assert job_status == 'FAILED'
        assert finished_at <= deadline
        assert value is None
        assert obs_status == 'FAILED'
        assert raw_id is None
        assert detail

    # Nothing with a value was written for Reddit while it was down.
    assert (
        scalar(
            store,
            "SELECT COUNT(*) FROM observations WHERE source = 'reddit' "
            "AND value IS NOT NULL AND window_end < '2026-12-01T01:20:00Z'",
        )
        == 0
    )
    assert scalar(store, "SELECT COUNT(*) FROM observations WHERE status = 'FAILED'") > 0
    assert (
        scalar(
            store,
            "SELECT COUNT(*) FROM observations WHERE status = 'FAILED' "
            'AND value IS NOT NULL',
        )
        == 0
    )

    # The first job retried up to max_attempts with growing gaps, then gave up.
    first = _job(store, 'reddit', 'bad_bunny', at(0, 12))
    assert first[1] == 'FAILED'
    assert first[2] == config.source('reddit').max_attempts
    assert 'gave up after 5 attempts' in first[3]

    # After the outage collection resumes with real values.
    after = query(
        store,
        'SELECT j.status, o.value, o.status FROM jobs j '
        'JOIN observations o ON o.job_id = j.job_id '
        "WHERE j.source = 'reddit' AND j.scheduled_at >= '2026-12-01T01:27:00Z'",
    )
    assert len(after) == 3 * 3 * 3
    for job_status, value, obs_status in after:
        assert job_status == 'DONE'
        assert obs_status == 'OK'
        assert value is not None

    # The breaker opened for Reddit only, and closed again.
    assert harness.alerts.sent == [
        (
            'reddit: circuit breaker opened after 8 consecutive failures: '
            'server error 503 (injected)'
        ),
        'reddit: circuit breaker closed, source recovered',
    ]
    status = harness.collector.source_status('reddit')
    assert status.consecutive_failures == 0
    assert status.breaker_open_until is None
    assert (
        scalar(
            store,
            "SELECT COUNT(*) FROM jobs WHERE source = 'youtube' AND status = 'DONE'",
        )
        == 6
    )
    assert_one_observation_set_per_job(store, config)


def test_open_breaker_stops_calls_to_the_source(store, config):
    outage = make_fault('reddit', 'server_error', at(0, 10), at(1, 20))
    harness = start_harness(store, config, plan_of(outage))
    run_until(harness, at(0, 13))
    status = harness.collector.source_status('reddit')
    assert status.consecutive_failures >= config.source('reddit').breaker_failures
    assert status.blocked_until == status.breaker_open_until
    assert status.blocked_until > harness.clock.now
    assert harness.collector.source_status('youtube').blocked_until is None
    # While it is open the worker sleeps until it closes rather than polling.
    assert harness.collector.worker.next_wake() == status.breaker_open_until
    # One trial every breaker_open_seconds instead of five attempts per job: the outage
    # of 70 minutes sees far fewer attempts than 14 slots * 3 artists * 5 would be.
    run_until(harness, at(1, 20))
    assert scalar(store, "SELECT SUM(attempts) FROM jobs WHERE source = 'reddit'") < 30


def test_schema_refuses_a_failure_stored_as_zero(store):
    with pytest.raises(sqlite3.IntegrityError):
        add_observation(
            store, 'bad_bunny', 'reddit_posts', 0.0, at(1), status=ObsStatus.FAILED
        )


# ---- payload quality -------------------------------------------------------------------


def test_partial_page_gives_partial_observations_without_a_value(store, config):
    partial = make_fault('reddit', 'partial_page', at(0, 10), at(0, 14))
    harness = start_harness(store, config, plan_of(partial))
    run_until(harness, at(0, 30))

    job_id, status, attempts, last_error, _, _ = _job(
        store, 'reddit', 'bad_bunny', at(0, 12)
    )
    assert status == 'DONE'
    assert attempts == 1
    assert last_error.startswith('PARTIAL')
    rows = _observations(store, job_id)
    assert len(rows) == 3
    for _metric, value, obs_status, _, _, raw_id, detail in rows:
        assert value is None
        assert obs_status == 'PARTIAL'
        assert 'paging stopped after 1 page(s)' in detail
        # The pages that did arrive are kept as the raw response.
        payload = store.get_raw_response(raw_id)['payload']
        assert len(payload['pages']) == 1
        assert len(payload['pages'][0]['posts']) == 100
        assert payload['pages'][0]['after'] is not None

    # An artist whose result fits in one page was not affected.
    small_id = _job(store, 'reddit', 'cameron_winter', at(0, 12, 20))[0]
    for row in _observations(store, small_id):
        assert row[2] == 'OK'
    # The next slot is complete again.
    next_id = _job(store, 'reddit', 'bad_bunny', at(0, 27))[0]
    for row in _observations(store, next_id):
        assert row[2] == 'OK'
        assert row[1] is not None
    assert harness.alerts.sent == []


def test_result_cap_gives_truncated_observations_with_a_value(store, config):
    capped = with_source(config, 'reddit', options={'page_size': 100, 'result_cap': 200})
    harness = start_harness(store, capped)
    run_until(harness, at(1))

    job_id = _job(store, 'reddit', 'bad_bunny', at(0, 12))[0]
    rows = _observations(store, job_id)
    assert len(rows) == 3
    for metric, value, obs_status, _, _, _, detail in rows:
        assert obs_status == 'TRUNCATED'
        assert 'result cap of 200' in detail
        if metric == 'reddit_posts':
            assert value == 200.0

    # YouTube with one page of 50 is truncated for the large artists by design.
    job_id = _job(store, 'youtube', 'bad_bunny', at(0, 55))[0]
    for metric, value, obs_status, _, _, _, detail in _observations(store, job_id):
        assert obs_status == 'TRUNCATED'
        assert 'matching videos returned' in detail
        if metric == 'youtube_videos':
            assert value == 50.0
    job_id = _job(store, 'youtube', 'cameron_winter', at(0, 55, 40))[0]
    for row in _observations(store, job_id):
        assert row[2] == 'OK'


@pytest.mark.parametrize('variant', ['missing', 'type', 'negative', 'nan'])
def test_schema_change_gives_invalid_observations_and_an_alert(store, config, variant):
    change = make_fault(
        'reddit',
        'schema_change',
        at(0, 10),
        at(0, 14),
        artist='bad_bunny',
        variant=variant,
    )
    harness = start_harness(store, config, plan_of(change))
    run_until(harness, at(0, 30))

    job_id, status, attempts, last_error, _, _ = _job(
        store, 'reddit', 'bad_bunny', at(0, 12)
    )
    assert status == 'DONE'
    assert attempts == 1
    assert last_error.startswith('INVALID')
    rows = _observations(store, job_id)
    assert len(rows) == 3
    for _metric, value, obs_status, _, _, raw_id, detail in rows:
        assert value is None
        assert obs_status == 'INVALID'
        assert detail
        raw = store.get_raw_response(raw_id)
        assert raw['job_id'] == job_id
        assert 'body' in raw['payload']
        assert len(raw['payload']['body']['pages']) >= 1

    assert len(harness.alerts.sent) == 1
    assert harness.alerts.sent[0].startswith(
        'reddit/bad_bunny slot 2026-12-01T00:12:00Z: invalid payload'
    )
    # Other artists and the next slot are fine.
    assert scalar(store, "SELECT COUNT(*) FROM observations WHERE status = 'OK'") == 5 * 3


def test_late_arrival_keeps_window_end_and_moves_available_at(store, config):
    late = make_fault('reddit', 'late', at(0, 10), at(0, 14), latency_seconds=400)
    harness = start_harness(store, config, plan_of(late))
    run_until(harness, at(0, 30))
    job_id = _job(store, 'reddit', 'bad_bunny', at(0, 12))[0]
    for _metric, _value, obs_status, window_end, available_at, _, _ in _observations(
        store, job_id
    ):
        assert obs_status == 'OK'
        assert from_iso(window_end) == at(0, 12)
        # Not available at the 00:15 tick.
        assert from_iso(available_at) > at(0, 18, 40)


# ---- zero after non-zero ---------------------------------------------------------------


def test_zero_after_non_zero_is_fetched_again_and_accepted_when_confirmed(store, config):
    zero = make_fault('reddit', 'zero', at(0, 25), at(0, 29), artist='charli_xcx')
    harness = start_harness(store, config, plan_of(zero))
    run_until(harness, at(0, 45))

    job_id = _job(store, 'reddit', 'charli_xcx', at(0, 27, 10))[0]
    raws = query(
        store,
        'SELECT raw_id, payload_json FROM raw_responses WHERE job_id = ?',
        (job_id,),
    )
    assert len(raws) == 2
    rows = _observations(store, job_id)
    assert len(rows) == 3
    for _metric, value, obs_status, _, _, raw_id, detail in rows:
        assert value == 0.0
        assert obs_status == 'OK'
        assert raw_id == raws[1][0]
        assert 'confirmed by a re-fetch' in detail
        assert 'reddit_posts' in detail
    # A slot without the fault is fetched once.
    other = _job(store, 'reddit', 'charli_xcx', at(0, 42, 10))[0]
    assert _raw_count(store, other) == 1


def test_zero_that_the_re_fetch_does_not_confirm_is_not_stored(store, config):
    zero = make_fault(
        'reddit', 'zero', at(0, 25), at(0, 29), artist='charli_xcx', confirm=False
    )
    harness = start_harness(store, config, plan_of(zero))
    run_until(harness, at(0, 45))

    job_id = _job(store, 'reddit', 'charli_xcx', at(0, 27, 10))[0]
    raws = query(
        store,
        'SELECT raw_id, payload_json FROM raw_responses WHERE job_id = ? ORDER BY raw_id',
        (job_id,),
    )
    assert len(raws) == 2
    assert json.loads(raws[0][1]) == {'pages': []}
    for metric, value, obs_status, _, _, raw_id, detail in _observations(store, job_id):
        assert obs_status == 'OK'
        assert raw_id == raws[1][0]
        assert 'not confirmed' in detail
        if metric == 'reddit_posts':
            assert value > 100


def test_first_ever_zero_is_not_suspicious(store, config):
    zero = make_fault('reddit', 'zero', at(0, 10), at(0, 14), artist='charli_xcx')
    harness = start_harness(store, config, plan_of(zero))
    run_until(harness, at(0, 15))
    job_id = _job(store, 'reddit', 'charli_xcx', at(0, 12, 10))[0]
    assert _raw_count(store, job_id) == 1
    for row in _observations(store, job_id):
        assert row[1] == 0.0
        assert row[6] is None


# ---- retries and deadlines -------------------------------------------------------------


def test_transient_errors_back_off_and_succeed_within_the_deadline(store, config):
    timeout = make_fault('reddit', 'timeout', at(0, 12), at(0, 12, 8), artist='bad_bunny')
    harness = start_harness(store, config, plan_of(timeout))

    # After the first failure the job waits for a backoff of 2 to 3 seconds.
    run_until(harness, at(0, 12, 1))
    job_id, status, attempts, last_error, _, _ = _job(
        store, 'reddit', 'bad_bunny', at(0, 12)
    )
    assert status == 'PENDING'
    assert attempts == 1
    assert last_error == 'timeout (injected)'
    first_retry = harness.collector.worker.next_wake()
    assert at(0, 12, 2) <= first_retry <= at(0, 12, 3)

    run_until(harness, at(0, 30))
    job_id, status, attempts, last_error, finished_at, _ = _job(
        store, 'reddit', 'bad_bunny', at(0, 12)
    )
    assert status == 'DONE'
    assert 2 <= attempts <= config.source('reddit').max_attempts
    assert last_error is None
    assert at(0, 12, 8) <= from_iso(finished_at) < at(0, 27)
    rows = _observations(store, job_id)
    assert len(rows) == 3
    for _metric, value, obs_status, window_end, _, _, _ in rows:
        assert obs_status == 'OK'
        assert value is not None
        # The value describes the moment it was fetched, not the slot.
        assert window_end == finished_at
    # Failed attempts returned no payload, so only the successful one is stored.
    assert query(
        store, 'SELECT attempt FROM raw_responses WHERE job_id = ?', (job_id,)
    ) == [(attempts,)]
    assert harness.alerts.sent == []


def test_backoff_delays_grow_and_are_the_same_in_every_run(config):
    timeout = make_fault('reddit', 'timeout', at(0, 12), at(0, 14), artist='bad_bunny')
    runs = []
    for _ in range(2):
        store = Store(':memory:')
        harness = start_harness(store, config, plan_of(timeout))
        wakes = []
        run_until(harness, at(0, 12))
        for _attempt in range(4):
            # Run the attempt that is due now, then jump to the retry it scheduled.
            run_until(harness, harness.clock.now + datetime.timedelta(seconds=1))
            wake = harness.collector.worker.next_wake()
            assert wake is not None
            wakes.append(wake)
            run_until(harness, wake)
        runs.append(wakes)
        store.close()
    assert runs[0] == runs[1]
    reddit = config.source('reddit')
    previous = at(0, 12)
    for attempt, wake in enumerate(runs[0], start=1):
        delay = (wake - previous).total_seconds()
        full = min(
            reddit.backoff_max_seconds, reddit.backoff_base_seconds * 2 ** (attempt - 1)
        )
        assert full / 2 <= delay <= full
        previous = wake


def test_retry_that_would_pass_the_deadline_is_not_scheduled(store, config):
    slow = with_source(
        config, 'reddit', backoff_base_seconds=2000, backoff_max_seconds=2000
    )
    timeout = make_fault('reddit', 'timeout', at(0, 12), at(0, 12, 5), artist='bad_bunny')
    harness = start_harness(store, slow, plan_of(timeout))
    run_until(harness, at(0, 30))
    job_id, status, attempts, last_error, finished_at, _ = _job(
        store, 'reddit', 'bad_bunny', at(0, 12)
    )
    assert status == 'FAILED'
    assert attempts == 1
    assert 'no retry possible before the deadline' in last_error
    assert from_iso(finished_at) == at(0, 12)
    for row in _observations(store, job_id):
        assert row[1] is None
        assert row[2] == 'FAILED'


def test_job_past_its_deadline_is_closed_and_never_run_late(store, config):
    # The job for 00:12 is only planned at 00:40, as after a long stall.
    harness = start_harness(store, config, start=at(0, 40))
    reddit = config.source('reddit')
    assert harness.collector.planner.plan_slot(reddit, 'bad_bunny', at(0, 12))
    # It is overdue, so the worker wants to look at it now.
    assert harness.collector.worker.next_wake() <= harness.clock.now
    assert harness.collector.worker.cycle()

    job_id, status, attempts, last_error, finished_at, _ = _job(
        store, 'reddit', 'bad_bunny', at(0, 12)
    )
    assert from_iso(finished_at) == at(0, 40)
    assert status == 'FAILED'
    assert attempts == 0
    assert 'deadline passed' in last_error
    assert scalar(store, 'SELECT COUNT(*) FROM raw_responses') == 0
    rows = _observations(store, job_id)
    assert len(rows) == 3
    for row in rows:
        assert row[1] is None
        assert row[2] == 'FAILED'
    assert not harness.collector.worker.cycle()


def test_no_fetch_ever_happens_at_or_after_the_job_deadline(store, config):
    faults = plan_of(
        make_fault('reddit', 'server_error', at(0, 10), at(1, 20)),
        make_fault('youtube', 'timeout', at(0, 55), at(1, 10)),
        make_fault('youtube', 'crash', at(1, 54), at(1, 59), artist='charli_xcx'),
        make_fault('reddit', 'rate_limit', at(2, 12), at(2, 13), retry_after=1200),
    )
    harness = start_harness(store, config, faults)
    run_until(harness, at(4))
    assert scalar(store, "SELECT COUNT(*) FROM jobs WHERE status = 'FAILED'") > 10
    assert scalar(store, "SELECT COUNT(*) FROM jobs WHERE status = 'DONE'") > 10
    late = query(
        store,
        'SELECT j.job_id FROM jobs j JOIN raw_responses r ON r.job_id = j.job_id '
        'WHERE r.fetched_at >= j.deadline',
    )
    assert late == []
    late = query(
        store,
        "SELECT job_id FROM jobs WHERE status IN ('DONE', 'FAILED') "
        'AND finished_at > deadline',
    )
    assert late == []
    late = query(
        store,
        'SELECT obs_id FROM observations o JOIN jobs j USING (job_id) '
        'WHERE o.window_end > j.deadline',
    )
    assert late == []
    assert_one_observation_set_per_job(store, config)


def test_permanent_error_fails_at_once_and_alerts(store, config):
    denied = make_fault('spotify', 'permanent', at(23, 50), at(23, 50, 5))
    harness = start_harness(store, config, plan_of(denied), start=at(23, 45))
    run_until(harness, at(23, 59))
    job_id, status, attempts, last_error, finished_at, _ = _job(
        store, 'spotify', 'bad_bunny', at(23, 50)
    )
    assert status == 'FAILED'
    assert attempts == 1
    assert 'permanent error: 403' in last_error
    assert from_iso(finished_at) == at(23, 50)
    rows = _observations(store, job_id)
    assert len(rows) == 1
    assert rows[0][1] is None
    assert rows[0][2] == 'FAILED'
    assert harness.alerts.sent == [
        (
            'spotify/bad_bunny slot 2026-12-01T23:50:00Z: permanent error, not retried: '
            '403 forbidden (injected)'
        )
    ]
    # The other artists, ten and twenty seconds later, are fine.
    assert (
        scalar(
            store,
            "SELECT COUNT(*) FROM observations WHERE source = 'spotify' "
            "AND status = 'OK'",
        )
        == 2
    )

import datetime

from attention_index.runtime import Clock
from attention_index.scheduler import (
    JobPlanner,
    first_slot_at_or_after,
    slot_deadline,
    slots_between,
)
from attention_index.util.timeutil import from_iso
from tests.test_ingestion_common import (
    START,
    assert_one_observation_set_per_job,
    at,
    query,
    run_until,
    scalar,
    start_harness,
)


def test_slots_follow_cadence_lead_and_stagger(config):
    youtube = config.source('youtube')
    reddit = config.source('reddit')
    spotify = config.source('spotify')
    assert first_slot_at_or_after(youtube, 0, START) == at(0, 55, 0)
    assert first_slot_at_or_after(youtube, 1, START) == at(0, 55, 20)
    assert first_slot_at_or_after(reddit, 2, START) == at(0, 12, 20)
    assert first_slot_at_or_after(spotify, 1, START) == at(23, 50, 10)
    # A slot that is exactly at the asked time counts.
    assert first_slot_at_or_after(reddit, 0, at(0, 12)) == at(0, 12)
    assert first_slot_at_or_after(reddit, 0, at(0, 12, 1)) == at(0, 27)

    slots = slots_between(reddit, 0, START, at(1))
    assert slots == [at(0, 12), at(0, 27), at(0, 42), at(0, 57)]
    assert len(slots_between(youtube, 0, START, at(0, day=2))) == 24
    assert len(slots_between(spotify, 0, START, at(0, day=8))) == 7


def test_deadline_is_the_next_slot(store, config):
    reddit = config.source('reddit')
    planner = JobPlanner(store, config, Clock(START))
    assert planner.plan_slot(reddit, 'bad_bunny', at(0, 12))
    row = query(store, 'SELECT scheduled_at, deadline, status, run_after FROM jobs')[0]
    assert from_iso(row[1]) == at(0, 27)
    assert from_iso(row[1]) == slot_deadline(reddit, at(0, 12))
    assert row[2] == 'PENDING'
    assert row[3] == row[0]


def test_planning_a_slot_twice_creates_one_job(store, config):
    reddit = config.source('reddit')
    planner = JobPlanner(store, config, Clock(START))
    assert planner.plan_slot(reddit, 'bad_bunny', at(0, 12))
    assert not planner.plan_slot(reddit, 'bad_bunny', at(0, 12))
    assert scalar(store, 'SELECT COUNT(*) FROM jobs') == 1


def test_same_slot_twice_yields_one_job_and_one_set_of_observations(store, config):
    harness = start_harness(store, config)
    run_until(harness, at(0, 30))
    # Reddit slots at 00:12 and 00:27 for three artists. Nothing else is due yet.
    assert scalar(store, 'SELECT COUNT(*) FROM jobs') == 6
    assert scalar(store, 'SELECT COUNT(*) FROM observations') == 18
    assert scalar(store, 'SELECT COUNT(*) FROM raw_responses') == 6

    # Ask for every slot again, and let the worker look at the table again.
    reddit = config.source('reddit')
    for artist, scheduled_at in query(store, 'SELECT artist, scheduled_at FROM jobs'):
        assert not harness.collector.planner.plan_slot(
            reddit, artist, from_iso(scheduled_at)
        )
    assert not harness.collector.worker.cycle()
    assert harness.collector.worker.next_wake() is None

    # Run the whole period a second time, from a fresh clock, on the same database.
    again = start_harness(store, config)
    run_until(again, at(0, 30))

    assert scalar(store, 'SELECT COUNT(*) FROM jobs') == 6
    assert scalar(store, 'SELECT COUNT(*) FROM observations') == 18
    assert scalar(store, 'SELECT COUNT(*) FROM raw_responses') == 6
    assert_one_observation_set_per_job(store, config)


def test_jobs_run_at_their_slot_and_link_observations_to_raw_responses(store, config):
    harness = start_harness(store, config)
    run_until(harness, at(1))
    rows = query(
        store,
        'SELECT o.scheduled_at, o.window_end, o.available_at, o.job_id, o.raw_id, '
        'r.job_id, r.fetched_at, j.scheduled_at, j.status, o.estimated_availability '
        'FROM observations o JOIN raw_responses r ON r.raw_id = o.raw_id '
        'JOIN jobs j ON j.job_id = o.job_id',
    )
    # 4 Reddit slots * 3 artists * 3 metrics + 1 YouTube slot * 3 artists * 4 metrics.
    assert len(rows) == 48
    for row in rows:
        assert row[0] == row[1]
        assert row[0] == row[7]
        assert row[1] == row[6]
        assert row[3] == row[5]
        assert row[8] == 'DONE'
        assert row[9] == 0
        latency = from_iso(row[2]) - from_iso(row[1])
        assert datetime.timedelta(0) < latency < datetime.timedelta(seconds=60)

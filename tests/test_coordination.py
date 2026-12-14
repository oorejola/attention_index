import datetime
import os
import posixpath
import subprocess
import sys

import pytest

from attention_index import app
from attention_index.alerts import LogAlerts
from attention_index.collector import build_collector
from attention_index.config import load_config
from attention_index.coordination import (
    COLLECTOR,
    Heartbeat,
    Lease,
    LeaseKeeper,
    StoreAlerts,
    list_leases,
    list_processes,
    open_clock,
    save_clock,
    timing_for,
    watermark_reached,
)
from attention_index.interfaces import QuotaExhausted
from attention_index.ratelimit import SourceGate
from attention_index.runtime import Clock, Mode, Runtime, ScaledClock
from attention_index.scheduler import create_job
from attention_index.store import Store
from attention_index.supervisor import ChildSpec, Supervisor
from attention_index.util.timeutil import to_iso, utc
from attention_index.worker import JobTaken

START = utc(2026, 12, 3, 9, 0, 0)


def _seconds(value: float) -> datetime.timedelta:
    return datetime.timedelta(seconds=value)


# Two connections to one file stand in for two processes. Each has its own clock, set by
# hand, so every interleaving in these tests is exact and repeatable.
def _two_stores(tmp_path) -> tuple[Store, Store]:
    path = posixpath.join(str(tmp_path), 'shared.db')
    return Store(path), Store(path)


# ---- leases ---------------------------------------------------------------------------


def test_lease_has_one_holder_and_passes_on_after_expiry(tmp_path):
    store_a, store_b = _two_stores(tmp_path)
    clock_a = Clock(START)
    clock_b = Clock(START)
    lease_a = Lease(store_a, clock_a, 'publisher', 'a', 10)
    lease_b = Lease(store_b, clock_b, 'publisher', 'b', 10)

    assert lease_a.acquire()
    assert not lease_b.acquire()
    # Renewing extends it; the other still cannot take it.
    clock_a.measure_time(START + _seconds(8))
    clock_b.measure_time(START + _seconds(8))
    assert lease_a.acquire()
    clock_b.measure_time(START + _seconds(17))
    assert not lease_b.acquire()
    # The holder stops renewing. After the expiry the other takes over.
    clock_b.measure_time(START + _seconds(18))
    assert lease_b.acquire()
    clock_a.measure_time(START + _seconds(19))
    assert not lease_a.acquire()
    assert list_leases(store_a)[0].holder == 'b'

    lease_b.release()
    assert lease_a.acquire()
    # Releasing a lease that is not ours changes nothing.
    lease_b.release()
    assert list_leases(store_b)[0].holder == 'a'


def test_lease_keeper_hands_a_stream_from_one_process_to_another(tmp_path):
    store_a, store_b = _two_stores(tmp_path)
    clock_a = Clock(START)
    clock_b = Clock(START)
    events = []

    def keeper(store, clock, holder):
        lease = Lease(store, clock, 'stream:bluesky', holder, 10)
        return LeaseKeeper(
            lease,
            clock,
            3,
            lambda: events.append(f'{holder} on'),
            lambda: events.append(f'{holder} off'),
        )

    keeper_a = keeper(store_a, clock_a, 'a')
    keeper_b = keeper(store_b, clock_b, 'b')
    keeper_a.cycle()
    keeper_b.cycle()
    assert events == ['a on']
    assert keeper_a.held and not keeper_b.held

    # Process a stalls for 12 seconds. Process b keeps trying and takes over.
    for second in range(3, 13, 3):
        clock_b.measure_time(START + _seconds(second))
        keeper_b.cycle()
    assert events == ['a on', 'b on']
    # When a wakes up its renewal fails, so it stops reading: never two readers for long.
    clock_a.measure_time(START + _seconds(13))
    keeper_a.cycle()
    assert events == ['a on', 'b on', 'a off']

    # A clean stop frees the lease at once.
    keeper_b.stop()
    clock_a.measure_time(START + _seconds(16))
    keeper_a.cycle()
    assert events[-1] == 'a on'


# ---- heartbeats and the watermark ------------------------------------------------------


def test_watermark_blocks_until_every_live_collector_has_passed_the_tick(tmp_path):
    store_c, store_p = _two_stores(tmp_path)
    tick = utc(2026, 12, 3, 9, 15, 0)
    clock_c = Clock(tick - _seconds(5))
    clock_p = Clock(tick)
    timing = timing_for(clock_p)

    # No collector at all: nothing can still be written, so nothing to wait for.
    assert watermark_reached(store_p, tick, clock_p.now, timing)

    heartbeat = Heartbeat(store_c, clock_c, 'collector-1', COLLECTOR, timing)
    heartbeat.start()
    assert not watermark_reached(store_p, tick, clock_p.now, timing)
    clock_c.measure_time(tick - _seconds(1))
    heartbeat.beat()
    assert not watermark_reached(store_p, tick, clock_p.now, timing)
    clock_c.measure_time(tick)
    heartbeat.beat()
    assert watermark_reached(store_p, tick, clock_p.now, timing)

    # A second collector that lags holds the tick back again.
    late = Heartbeat(store_c, Clock(tick - _seconds(3)), 'collector-2', COLLECTOR, timing)
    late.start()
    assert not watermark_reached(store_p, tick, clock_p.now, timing)
    # Once its heartbeat is older than the limit it counts as dead and is ignored.
    dead_at = tick + _seconds(timing.process_ttl_seconds)
    assert watermark_reached(store_p, tick, dead_at, timing)
    # A clean stop removes it straight away.
    late.stop()
    assert watermark_reached(store_p, tick, clock_p.now, timing)
    states = {}
    for info in list_processes(store_p):
        states[info.name] = info.detail
    assert states == {'collector-1': 'running', 'collector-2': 'stopped'}


class _SteppingClock(Clock):
    def __init__(self, start, step_seconds):
        super().__init__(start)
        self._wall = start
        self._step = datetime.timedelta(seconds=step_seconds)

    def wall_time(self):
        self._wall += self._step
        return self._wall


# The promise behind the watermark: a row committed after a watermark W never claims to
# have been available before W, however long its fetch took.
def test_rows_committed_after_a_watermark_are_stamped_after_it(tmp_path):
    config = load_config('config')
    store = Store(posixpath.join(str(tmp_path), 'c.db'))
    clock = _SteppingClock(START, 7)
    runtime = Runtime(Mode.LIVE, clock, START + _seconds(3600), 0.0)
    collector = build_collector(store, config, clock, LogAlerts(), None, 'collector-1')
    app.create_bootstrap_jobs(store, config, START)
    collector.attach(runtime, START)
    heartbeat = Heartbeat(store, clock, 'collector-1', COLLECTOR, timing_for(clock))
    heartbeat.start()
    runtime.register_process(heartbeat)
    runtime.run()

    rows = store.conn.execute(
        'SELECT o.available_at, j.scheduled_at FROM observations o JOIN jobs j '
        "ON j.job_id = o.job_id WHERE o.status = 'OK'"
    ).fetchall()
    assert len(rows) > 50
    for available_at, scheduled_at in rows:
        # Stamped when committed: after the job was due, not at the moment it was due.
        assert available_at > scheduled_at
    # Every watermark was written between commits, so observation stamps and watermarks
    # interleave in one non-decreasing order: the order of rowids in each table.
    stamps = store.conn.execute(
        "SELECT available_at FROM observations WHERE status = 'OK' ORDER BY obs_id"
    ).fetchall()
    for index in range(1, len(stamps)):
        assert stamps[index - 1][0] <= stamps[index][0]
    watermark = list_processes(store)[0].watermark
    assert to_iso(watermark) >= stamps[-1][0]
    store.close()


# ---- several collectors ----------------------------------------------------------------


def test_two_workers_cannot_both_run_one_job(tmp_path):
    config = load_config('config')
    store_a, store_b = _two_stores(tmp_path)
    clock_a = Clock(START)
    clock_b = Clock(START)
    worker_a = build_collector(store_a, config, clock_a, LogAlerts(), None, 'a').worker
    worker_b = build_collector(store_b, config, clock_b, LogAlerts(), None, 'b').worker
    job_id = create_job(store_a, config.source('spotify'), 'bad_bunny', START, START)

    # Both read the job as PENDING. Then a runs it. b's view is now out of date.
    stale = worker_b._open_jobs()
    assert len(stale) == 1
    assert worker_a.cycle()
    with pytest.raises(JobTaken):
        worker_b._handle(stale[0], START)
    # Through the normal entry point the lost race is not an error at all.
    assert not worker_b.cycle()

    row = store_b.conn.execute(
        'SELECT status, attempts, lease_owner FROM jobs WHERE job_id = ?', (job_id,)
    ).fetchone()
    assert row == ('DONE', 1, 'a')
    fetches = store_b.conn.execute(
        'SELECT COUNT(*) FROM raw_responses WHERE job_id = ?', (job_id,)
    ).fetchone()[0]
    assert fetches == 1


def test_two_collectors_share_one_quota(tmp_path):
    config = load_config('config')
    source = config.source('youtube')._replace(quotas={'search': 3}, rate_per_minute=600)
    store_a, store_b = _two_stores(tmp_path)
    gate_a = SourceGate(store_a, source, Clock(START))
    gate_b = SourceGate(store_b, source, Clock(START))
    allowed = 0
    refused = 0
    for gate in (gate_a, gate_b, gate_a, gate_b, gate_a, gate_b):
        try:
            gate.acquire('search')
            allowed += 1
        except QuotaExhausted:
            refused += 1
    # Not three each: the budget is a row in the shared database.
    assert (allowed, refused) == (3, 3)
    assert gate_a.quota_usage() == {'search': 3}


def test_bootstrap_jobs_are_created_once_however_many_collectors_start(tmp_path):
    config = load_config('config')
    store_a, store_b = _two_stores(tmp_path)
    first = app.create_bootstrap_jobs(store_a, config, START)
    second = app.create_bootstrap_jobs(store_b, config, START + _seconds(2))
    assert len(first) == 9
    assert second == []
    # After a full cadence a restart does fetch again.
    later = app.create_bootstrap_jobs(store_b, config, START + _seconds(901))
    sources = store_b.conn.execute(
        'SELECT DISTINCT source FROM jobs WHERE job_id >= ?', (min(later),)
    ).fetchall()
    assert sources == [('reddit',)]


# ---- the publisher process -------------------------------------------------------------


# Collection without publishing, on simulated time, as a collector process would do it.
def _collect_only(store: Store, config, start, end):
    clock = Clock(start)
    runtime = Runtime(Mode.BACKTEST, clock, end)
    build_collector(store, config, clock, LogAlerts()).attach(runtime, start)
    runtime.run()


def _official(store: Store) -> dict:
    rows = store.conn.execute(
        'SELECT v.artist, v.tick_at, v.value, v.status, v.flags_json FROM index_values v '
        "JOIN runs r ON r.run_id = v.run_id WHERE r.mode = 'LIVE' ORDER BY v.value_id"
    ).fetchall()
    result = {}
    for artist, tick_at, value, status, flags in rows:
        result[(artist, tick_at)] = (value, status, flags)
    return result


def _publish_loop(store, config, clock, feed_dir=None, name='publisher-1'):
    return app.PublishLoop(
        store, config, clock, LogAlerts(), name, timing_for(clock), feed_dir
    )


def test_publisher_waits_for_the_watermark_then_for_the_grace_period_only(tmp_path):
    config = load_config('config')
    store_c, store_p = _two_stores(tmp_path)
    app.register_all(store_p, config, 'formulas', START)
    app.ensure_initial_promotion(store_p, config, 'baseline_v1', START)
    _collect_only(store_c, config, START - _seconds(7200), START + _seconds(3600))

    tick = utc(2026, 12, 3, 9, 15, 0)
    clock_c = Clock(tick - _seconds(4))
    clock_p = Clock(tick - _seconds(60))
    timing = timing_for(clock_p)
    heartbeat = Heartbeat(store_c, clock_c, 'collector-1', COLLECTOR, timing)
    heartbeat.start()
    loop = _publish_loop(store_p, config, clock_p)
    assert not loop.cycle()
    assert loop.is_leader

    # The tick time has come, but the collector has not yet said it is past it.
    clock_p.measure_time(tick)
    assert not loop.cycle()
    assert _official(store_p) == {}
    # It says so: the tick is published at once.
    clock_c.measure_time(tick)
    heartbeat.beat()
    assert loop.cycle()
    assert len(_official(store_p)) == 3

    # At the next tick the collector is alive but silent (busy in a long fetch). The
    # publisher waits out the grace period, no longer.
    tick2 = tick + _seconds(900)
    clock_c.measure_time(tick2 - _seconds(2))
    heartbeat.beat()
    clock_p.measure_time(tick2 + _seconds(timing.grace_seconds - 1))
    assert not loop.cycle()
    clock_p.measure_time(tick2 + _seconds(timing.grace_seconds))
    assert loop.cycle()
    assert len(_official(store_p)) == 6
    published = store_p.conn.execute(
        'SELECT DISTINCT published_at FROM index_values WHERE tick_at = ?',
        (to_iso(tick2),),
    ).fetchall()
    assert published == [(to_iso(tick2 + _seconds(timing.grace_seconds)),)]


# A publisher that was down computes the ticks it missed, and they are the values an
# uninterrupted run published at the time.
def test_restarted_publisher_fills_in_missed_ticks_with_the_original_values(tmp_path):
    config = load_config('config')
    end = START + _seconds(3 * 3600)
    reference = Store(posixpath.join(str(tmp_path), 'reference.db'))
    app.simulate(reference, config, START, end, 'baseline_v1', LogAlerts())

    store = Store(posixpath.join(str(tmp_path), 'interrupted.db'))
    feed = posixpath.join(str(tmp_path), 'feed')
    stopped = START + _seconds(3600)
    app.simulate(store, config, START, stopped, 'baseline_v1', LogAlerts(), feed_dir=feed)
    # The publisher is down for two hours. Collection carries on.
    _collect_only(store, config, stopped, end)

    back = end - _seconds(1)
    clock = Clock(back)
    loop = _publish_loop(store, config, clock, feed)
    assert loop.cycle()
    assert _official(store) == _official(reference)
    late = store.conn.execute(
        'SELECT COUNT(*) FROM index_values WHERE tick_at >= ? AND published_at = ?',
        (to_iso(stopped), to_iso(back)),
    ).fetchone()[0]
    assert late == 8 * 3
    with open(posixpath.join(feed, 'ticks.jsonl')) as handle:
        assert len(handle.readlines()) == 12 * 3
    for result in app.verify(store, config):
        assert result.replay_mismatches == 0
        assert result.snapshot_mismatches == 0


def test_only_the_lease_holder_publishes_and_a_standby_takes_over(tmp_path):
    config = load_config('config')
    store_a, store_b = _two_stores(tmp_path)
    app.register_all(store_a, config, 'formulas', START)
    app.ensure_initial_promotion(store_a, config, 'baseline_v1', START)
    _collect_only(store_a, config, START - app.WARMUP, START + _seconds(7200))
    feed = posixpath.join(str(tmp_path), 'feed')

    tick = utc(2026, 12, 3, 9, 15, 0)
    clock_a = Clock(START + _seconds(1))
    clock_b = Clock(START + _seconds(2))
    loop_a = _publish_loop(store_a, config, clock_a, feed, 'publisher-a')
    loop_b = _publish_loop(store_b, config, clock_b, feed, 'publisher-b')
    loop_a.cycle()
    loop_b.cycle()
    assert loop_a.is_leader and not loop_b.is_leader

    clock_a.measure_time(tick)
    clock_b.measure_time(tick)
    assert loop_a.cycle()
    assert not loop_b.cycle()
    assert len(_official(store_a)) == 3

    # Publisher a dies. b takes the lease after it expires and carries on from the next
    # tick, without repeating the one a already published.
    clock_b.measure_time(tick + _seconds(905))
    assert loop_b.cycle()
    assert loop_b.is_leader
    ticks = _official(store_b)
    assert len(ticks) == 6
    for value, status, _ in ticks.values():
        assert status == 'OK'
        assert value is not None
    with open(posixpath.join(feed, 'ticks.jsonl')) as handle:
        assert len(handle.readlines()) == 6
    # If a comes back, it finds the lease taken and stands by.
    clock_a.measure_time(tick + _seconds(906))
    assert not loop_a.cycle()
    assert not loop_a.is_leader


# ---- shared clock and alerts -----------------------------------------------------------


def test_scaled_clock_is_shared_through_the_database(tmp_path):
    store_a, store_b = _two_stores(tmp_path)
    assert open_clock(store_a).speed == 1.0
    real_origin = Clock().system_time()
    save_clock(store_a, 600.0, real_origin, START)
    clock = open_clock(store_b)
    assert isinstance(clock, ScaledClock)
    assert clock.speed == 600.0
    first = clock.wall_time()
    assert first >= START
    # 600 times faster than real time, so well inside an hour of clock time by now.
    assert first < START + _seconds(3600)
    save_clock(store_a, 1.0, real_origin, START)
    assert open_clock(store_b).speed == 1.0


def test_alerts_are_stored_for_other_processes_to_read(tmp_path):
    store_a, store_b = _two_stores(tmp_path)
    alerts = StoreAlerts(store_a, Clock(START), 'collector-1')
    alerts.send('reddit: circuit breaker opened')
    assert alerts.sent == ['reddit: circuit breaker opened']
    rows = store_b.conn.execute('SELECT at, process, text FROM alerts').fetchall()
    assert rows == [(to_iso(START), 'collector-1', 'reddit: circuit breaker opened')]


# ---- the supervisor --------------------------------------------------------------------


def _python(code: str) -> tuple[str, ...]:
    return (sys.executable, '-c', code)


def _supervisor(specs, max_restarts=3) -> Supervisor:
    return Supervisor(
        specs,
        max_restarts=max_restarts,
        first_delay_seconds=0.01,
        max_delay_seconds=0.02,
        poll_seconds=0.01,
    )


def test_supervisor_restarts_a_failed_child_until_it_finishes(tmp_path):
    marker = posixpath.join(str(tmp_path), 'marker')
    # Fails on its first two starts, then finishes.
    flaky = (
        'import os, sys\n'
        f'path = {marker!r}\n'
        'count = 0\n'
        'if os.path.exists(path):\n'
        '    count = int(open(path).read())\n'
        "open(path, 'w').write(str(count + 1))\n"
        'sys.exit(0 if count >= 2 else 7)\n'
    )
    supervisor = _supervisor(
        [ChildSpec('steady', _python('pass')), ChildSpec('flaky', _python(flaky))]
    )
    assert supervisor.run(install_signals=False) == 0
    reports = {}
    for report in supervisor.reports():
        reports[report.name] = (report.restarts, report.last_exit)
    assert reports == {'steady': (0, 0), 'flaky': (2, 0)}


def test_supervisor_gives_up_on_a_child_that_keeps_failing_and_stops_the_rest(tmp_path):
    supervisor = _supervisor(
        [
            ChildSpec('broken', _python('import sys; sys.exit(3)')),
            ChildSpec('long', _python('import time; time.sleep(60)')),
        ]
    )
    assert supervisor.run(install_signals=False) == 1
    reports = {}
    for report in supervisor.reports():
        reports[report.name] = report.restarts
    assert reports['broken'] == 4
    # The healthy child was stopped too, not left running.
    assert reports['long'] == 0


# A publisher killed after storing one artist's value for a tick: the next publisher
# completes that tick for the other artists before moving on.
def test_publisher_killed_part_way_through_a_tick_leaves_no_artist_without_it(tmp_path):
    config = load_config('config')
    store_a, store_b = _two_stores(tmp_path)
    app.register_all(store_a, config, 'formulas', START)
    app.ensure_initial_promotion(store_a, config, 'baseline_v1', START)
    _collect_only(store_a, config, START - app.WARMUP, START + _seconds(7200))

    tick = utc(2026, 12, 3, 9, 15, 0)
    one_artist = config._replace(artists=config.artists[:1])
    first = _publish_loop(store_a, one_artist, Clock(tick), None, 'publisher-a')
    assert first.cycle()
    assert len(_official(store_a)) == 1

    second = _publish_loop(
        store_b, config, Clock(tick + _seconds(905)), None, 'publisher-b'
    )
    assert second.cycle()
    ticks = _official(store_b)
    artists_at_tick = []
    for artist, tick_at in ticks:
        if tick_at == to_iso(tick):
            artists_at_tick.append(artist)
    assert len(artists_at_tick) == 3
    assert len(ticks) == 6


def test_a_second_process_cannot_start_under_a_running_process_name(tmp_path):
    store_a, store_b = _two_stores(tmp_path)
    clock = Clock(START)
    timing = timing_for(clock)
    Heartbeat(store_a, clock, 'collector-1', COLLECTOR, timing).start()
    # The row now names another process that is running (this test's parent).
    with store_a.transaction() as conn:
        conn.execute('UPDATE processes SET pid = ?', (os.getppid(),))
    with pytest.raises(RuntimeError):
        Heartbeat(store_b, clock, 'collector-1', COLLECTOR, timing).start()
    # A process that is gone left the name free, as after a kill.
    gone = subprocess.Popen([sys.executable, '-c', 'pass'])
    gone.wait()
    with store_a.transaction() as conn:
        conn.execute('UPDATE processes SET pid = ?', (gone.pid,))
    Heartbeat(store_b, clock, 'collector-1', COLLECTOR, timing).start()

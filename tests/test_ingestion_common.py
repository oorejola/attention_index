import datetime
import typing

from attention_index.alerts import LogAlerts
from attention_index.collector import Collector, build_collector
from attention_index.config import Config
from attention_index.faults import Fault, FaultPlan
from attention_index.runtime import Clock, Mode, Runtime
from attention_index.store import Store
from attention_index.util.timeutil import utc

# Shared helpers for the ingestion tests. This file holds no tests itself.

START = utc(2026, 12, 1)


class Harness(typing.NamedTuple):
    store: Store
    config: Config
    clock: Clock
    alerts: LogAlerts
    collector: Collector


def at(hour: int, minute: int = 0, second: int = 0, day: int = 1) -> datetime.datetime:
    return utc(2026, 12, day, hour, minute, second)


def start_harness(
    store: Store,
    config: Config,
    fault_plan: FaultPlan | None = None,
    start: datetime.datetime = START,
) -> Harness:
    clock = Clock(start)
    alerts = LogAlerts()
    collector = build_collector(store, config, clock, alerts, fault_plan)
    return Harness(store, config, clock, alerts, collector)


# Runs the simulated clock from where it is up to (not including) end.
def run_until(harness: Harness, end: datetime.datetime):
    runtime = Runtime(Mode.BACKTEST, harness.clock, end)
    harness.collector.attach(runtime, harness.clock.now)
    runtime.run()


def make_fault(
    source: str,
    kind: str,
    start: datetime.datetime,
    end: datetime.datetime,
    artist: str | None = None,
    **options,
) -> Fault:
    return Fault(source, artist, kind, start, end, **options)


def plan_of(*faults: Fault) -> FaultPlan:
    return FaultPlan(tuple(faults))


def with_source(config: Config, source_id: str, **changes) -> Config:
    sources = []
    for source in config.sources:
        if source.source_id == source_id:
            source = source._replace(**changes)
        sources.append(source)
    return config._replace(sources=tuple(sources))


def query(store: Store, sql: str, params: tuple = ()) -> list:
    return store.conn.execute(sql, params).fetchall()


def scalar(store: Store, sql: str, params: tuple = ()):
    return store.conn.execute(sql, params).fetchone()[0]


# Every finished job must have exactly one observation per declared metric, and no
# (source, artist, slot, metric) may appear twice.
def assert_one_observation_set_per_job(store: Store, config: Config):
    for source in config.sources:
        expected = len(source.metrics)
        rows = query(
            store,
            'SELECT j.job_id, j.status, COUNT(o.obs_id) FROM jobs j '
            'LEFT JOIN observations o ON o.job_id = j.job_id '
            'WHERE j.source = ? GROUP BY j.job_id',
            (source.source_id,),
        )
        for job_id, status, count in rows:
            if status in ('DONE', 'FAILED'):
                assert count == expected, f'job {job_id} has {count} observations'
            else:
                assert count == 0, f'unfinished job {job_id} has observations'
    duplicates = query(
        store,
        'SELECT source, artist, scheduled_at, metric, COUNT(*) FROM observations '
        'GROUP BY source, artist, scheduled_at, metric HAVING COUNT(*) > 1',
    )
    assert duplicates == []
    # A value exists exactly when the status is usable.
    assert (
        scalar(
            store,
            'SELECT COUNT(*) FROM observations '
            "WHERE (status IN ('OK', 'TRUNCATED')) != (value IS NOT NULL)",
        )
        == 0
    )

import datetime
import typing

from attention_index.adapters.base import load_adapter, load_stream
from attention_index.alerts import Alerts
from attention_index.config import Config
from attention_index.faults import FaultPlan
from attention_index.interfaces import CallGate
from attention_index.models import USABLE_STATUSES, JobStatus
from attention_index.ratelimit import OpenGate, SourceGate, SourceStates
from attention_index.runtime import Clock, Runtime
from attention_index.scheduler import JobPlanner, create_job, slots_between
from attention_index.store import Store
from attention_index.util.timeutil import to_iso
from attention_index.worker import Worker, write_observations


class SourceStatus(typing.NamedTuple):
    source: str
    paused_until: datetime.datetime | None
    pause_reason: str | None
    consecutive_failures: int
    breaker_open_until: datetime.datetime | None
    # When the source may run again, or None if nothing is holding it back now.
    blocked_until: datetime.datetime | None
    # Call kind -> calls spent and calls allowed in the current quota day.
    quota_used: dict[str, int]
    quota_limit: dict[str, int]


class Collector:
    def __init__(
        self,
        config: Config,
        clock: Clock,
        planner: JobPlanner,
        worker: Worker,
        states: SourceStates,
        gates: dict[str, SourceGate],
        streams: tuple = (),
    ):
        self._config = config
        self._clock = clock
        self._planner = planner
        self._worker = worker
        self._states = states
        self._gates = gates
        self._streams = streams

    @property
    def streams(self) -> tuple:
        return self._streams

    def stop_streams(self):
        for stream in self._streams:
            stream.stop()

    @property
    def worker(self) -> Worker:
        return self._worker

    @property
    def planner(self) -> JobPlanner:
        return self._planner

    # Schedules job creation from start_time on and registers the worker.
    # With streams_active=False the streams are attached but idle, for a process that
    # must first win the stream's lease.
    def attach(
        self,
        runtime: Runtime,
        start_time: datetime.datetime,
        streams_active: bool = True,
    ):
        self._planner.attach(runtime, start_time)
        runtime.register_process(self._worker)
        for stream in self._streams:
            stream.attach(runtime, start_time, streams_active)

    def gate(self, source_id: str) -> CallGate:
        return self._gates[source_id]

    def source_status(self, source_id: str) -> SourceStatus:
        source = self._config.source(source_id)
        state = self._states.get(source_id)
        return SourceStatus(
            source_id,
            state.paused_until,
            state.pause_reason,
            state.consecutive_failures,
            state.breaker_open_until,
            state.blocked_until(self._clock.now),
            self._gates[source_id].quota_usage(),
            dict(source.quotas),
        )


def build_collector(
    store: Store,
    config: Config,
    clock: Clock,
    alerts: Alerts,
    fault_plan: FaultPlan | None = None,
    owner: str = 'worker',
) -> Collector:
    states = SourceStates(store)
    adapters = {}
    gates = {}
    streams = []
    for source in config.sources:
        gates[source.source_id] = SourceGate(store, source, clock)
        states.ensure(source.source_id)
        if source.mode == 'stream':
            streams.append(
                load_stream(source, config.artists, config.seed, store, clock, alerts)
            )
            continue
        adapter = load_adapter(source, config.artists, config.seed)
        if fault_plan is not None:
            adapter = fault_plan.wrap(source, adapter)
        adapters[source.source_id] = adapter
    planner = JobPlanner(store, config, clock)
    worker = Worker(store, config, clock, alerts, adapters, gates, states, owner)
    return Collector(config, clock, planner, worker, states, gates, tuple(streams))


# Writes observations for every past slot in [start, end) that has no job yet. Nobody
# watched these values arrive, so available_at is a stated lag after the slot and the
# rows are marked as estimated. Only synthetic sources can answer for a past time.
_SYNTHETIC_ADAPTERS = 'attention_index.adapters.synthetic.'


def backfill(
    store: Store,
    config: Config,
    start: datetime.datetime,
    end: datetime.datetime,
    lag_seconds: int,
) -> int:
    lag = datetime.timedelta(seconds=lag_seconds)
    gate = OpenGate()
    slots = []
    for source in config.sources:
        if source.mode == 'stream':
            continue
        if not source.adapter.startswith(_SYNTHETIC_ADAPTERS):
            raise ValueError(f'{source.source_id}: a live source cannot be backfilled')
        adapter = load_adapter(source, config.artists, config.seed)
        for artist_index, artist in enumerate(config.artists):
            for slot in slots_between(source, artist_index, start, end):
                slots.append((slot, source.source_id, artist.artist_id, adapter))
    slots.sort(key=_slot_order)

    written = 0
    for slot, source_id, artist_id, adapter in slots:
        source = config.source(source_id)
        available_at = slot + lag
        result = adapter.fetch(artist_id, slot, gate)
        with store.transaction():
            job_id = create_job(store, source, artist_id, slot, available_at)
            if job_id is None:
                continue
            raw_id = store.insert_raw_response(
                job_id, source_id, artist_id, 1, slot, result.request, result.payload
            )
            status, detail = write_observations(
                store,
                source,
                job_id,
                raw_id,
                artist_id,
                slot,
                slot,
                available_at,
                result,
                True,
                ['backfilled'],
            )
            error = None
            if status not in USABLE_STATUSES:
                error = f'{status.value}: {detail}'
            store.conn.execute(
                'UPDATE jobs SET status = ?, attempts = 1, last_error = ?, '
                'finished_at = ? WHERE job_id = ?',
                (JobStatus.DONE.value, error, to_iso(available_at), job_id),
            )
        written += 1
    return written


def _slot_order(entry):
    return (entry[0], entry[1], entry[2])

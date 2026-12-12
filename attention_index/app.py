import datetime
import logging
import posixpath
import typing

from attention_index import registry, runs
from attention_index.alerts import Alerts
from attention_index.collector import build_collector
from attention_index.config import Config
from attention_index.coordination import (
    COLLECTOR,
    PUBLISHER,
    PUBLISHER_LEASE,
    Heartbeat,
    Lease,
    LeaseKeeper,
    Timing,
    timing_for,
    watermark_reached,
)
from attention_index.destination import JsonlDestination, SqliteDestination
from attention_index.engine import compute_tick
from attention_index.faults import FaultPlan
from attention_index.interfaces import FormulaSpec
from attention_index.models import RunMode
from attention_index.publisher import Publisher, tick_times
from attention_index.replay import VerifyResult, verify_run
from attention_index.runtime import Clock, Mode, Process, Runtime
from attention_index.scheduler import create_job
from attention_index.store import Store
from attention_index.util.jsonutil import canonical_json
from attention_index.util.timeutil import floor_to_interval, from_iso, to_iso

_logger = logging.getLogger(__name__)

# Collection starts this long before the first publish tick, so that even the daily
# source has reported once and the first tick is not NOT_READY.
WARMUP = datetime.timedelta(hours=25)

# Collection callbacks run before the publish callback when both fall on the same second.
_PUBLISH_PRIORITY = 10


class SimulationSummary(typing.NamedTuple):
    start: datetime.datetime
    end: datetime.datetime
    live_run_ids: tuple[int, ...]
    shadow_run_ids: tuple[int, ...]
    ticks_published: int
    alerts: tuple[str, ...]


class PromotionResult(typing.NamedTuple):
    formula_id: str
    effective_at: datetime.datetime
    live: bool
    # artist -> candidate value minus current live value at the latest live tick. This is
    # the step a trader would see if the switch happened now.
    level_jump: dict


# Loads a registered formula together with its code. validate_spec refuses a spec whose
# code_version or hash no longer matches the function, so changed code can never run
# under an old formula id.
def load_formula(store: Store, formula_id: str):
    spec = registry.get_spec(store, formula_id)
    function = registry.validate_spec(spec)
    return spec, function


def _policy(config: Config) -> dict:
    policy = {}
    for source in config.sources:
        policy[source.source_id] = {
            'carried_after_seconds': source.carried_after_seconds,
            'halt_after_seconds': source.halt_after_seconds,
        }
    return policy


def register_all(store: Store, config: Config, directory: str, now: datetime.datetime):
    specs = registry.load_all(directory)
    # Parents first, so that a child never fails because its parent is not there yet.
    pending = list(specs)
    registered = set()
    for spec in registry.list_specs(store):
        registered.add(spec.formula_id)
    while pending:
        progressed = False
        remaining = []
        for spec in pending:
            if spec.parent_id is not None and spec.parent_id not in registered:
                remaining.append(spec)
                continue
            registry.register(store, spec, now, live=True, config=config)
            registered.add(spec.formula_id)
            progressed = True
        if not progressed:
            raise registry.FormulaValidationError(
                'formula parents form a cycle or are missing'
            )
        pending = remaining


# The live formula at T is the promotion with the latest effective_at <= T. Ties go to
# the most recent promotion.
def live_formula_at(store: Store, tick_at: datetime.datetime) -> str | None:
    row = store.conn.execute(
        'SELECT formula_id FROM promotions WHERE effective_at <= ? '
        'ORDER BY effective_at DESC, promotion_id DESC LIMIT 1',
        (to_iso(tick_at),),
    ).fetchone()
    if row is None:
        return None
    return row[0]


def list_promotions(store: Store) -> list[dict]:
    rows = store.conn.execute(
        'SELECT promotion_id, formula_id, effective_at, created_at, level_jump_json, notes '
        'FROM promotions ORDER BY effective_at, promotion_id'
    ).fetchall()
    result = []
    for row in rows:
        result.append(
            {
                'promotion_id': row[0],
                'formula_id': row[1],
                'effective_at': row[2],
                'created_at': row[3],
                'level_jump': row[4],
                'notes': row[5],
            }
        )
    return result


def _latest_live_tick(store: Store) -> datetime.datetime | None:
    row = store.conn.execute(
        'SELECT MAX(v.tick_at) FROM index_values v JOIN runs r ON r.run_id = v.run_id '
        "WHERE r.mode = 'LIVE'"
    ).fetchone()
    if row is None or row[0] is None:
        return None
    return from_iso(row[0])


def _level_jump(store: Store, config: Config, candidate: FormulaSpec) -> dict:
    tick_at = _latest_live_tick(store)
    if tick_at is None:
        return {}
    function = registry.validate_spec(candidate)
    jumps = {}
    for artist in config.artists:
        row = store.conn.execute(
            'SELECT v.value FROM index_values v JOIN runs r ON r.run_id = v.run_id '
            "WHERE r.mode = 'LIVE' AND v.artist = ? AND v.tick_at = ? "
            'ORDER BY v.revision DESC, v.value_id DESC LIMIT 1',
            (artist.artist_id, to_iso(tick_at)),
        ).fetchone()
        # Computed but not written: run_id 0 is never stored.
        tick = compute_tick(
            store, config, candidate, function, 0, artist.artist_id, tick_at, {}, tick_at
        )
        if row is None or row[0] is None or tick.value is None:
            jumps[artist.artist_id] = None
            continue
        jumps[artist.artist_id] = tick.value - row[0]
    return jumps


# Makes a registered formula the live one from effective_at. Dry run unless live=True.
# Values already published are never touched: the old formula's run simply ends and a
# new run begins at the switch.
def promote(
    store: Store,
    config: Config,
    formula_id: str,
    effective_at: datetime.datetime,
    now: datetime.datetime,
    live: bool = False,
    notes: str | None = None,
) -> PromotionResult:
    spec = registry.get_spec(store, formula_id)
    latest = _latest_live_tick(store)
    if latest is not None and effective_at <= latest:
        raise ValueError(
            f'effective_at {to_iso(effective_at)} is not after the latest published tick '
            f'{to_iso(latest)}: a promotion cannot rewrite published values'
        )
    jump = _level_jump(store, config, spec)
    if live:
        with store.transaction() as conn:
            conn.execute(
                'INSERT INTO promotions (formula_id, effective_at, created_at, '
                'level_jump_json, notes) VALUES (?, ?, ?, ?, ?)',
                (
                    formula_id,
                    to_iso(effective_at),
                    to_iso(now),
                    canonical_json(jump),
                    notes,
                ),
            )
    return PromotionResult(formula_id, effective_at, live, jump)


# Live and shadow runs are long-lived: one per formula version and mode. A restart
# continues the same run, so stateful formulas keep their state.
def find_or_create_run(
    store: Store,
    config: Config,
    spec: FormulaSpec,
    mode: RunMode,
    now: datetime.datetime,
    start_at: datetime.datetime,
) -> int:
    # A run is one formula version under one set of age thresholds. If either changes,
    # a new run begins, so every run's recorded policy is the one its values were made
    # with.
    policy = _policy(config)
    existing = runs.list_runs(store, formula_id=spec.formula_id, mode=mode)
    for record in reversed(existing):
        if record.formula_hash == spec.formula_hash and record.policy == policy:
            return record.run_id
    return runs.create_run(
        store,
        spec,
        mode,
        now,
        start_at=start_at,
        policy=policy,
        git_commit=runs.git_commit(),
    )


# The config as it was for a run: the current config with the run's recorded age
# thresholds put back, so replay judges carried and halted inputs as the run did.
def config_for_run(config: Config, policy: dict | None) -> Config:
    if not policy:
        return config
    sources = []
    for source in config.sources:
        recorded = policy.get(source.source_id)
        if recorded is not None:
            source = source._replace(
                carried_after_seconds=recorded['carried_after_seconds'],
                halt_after_seconds=recorded['halt_after_seconds'],
            )
        sources.append(source)
    return config._replace(sources=tuple(sources))


class _QuietAlerts(Alerts):
    def send(self, message: str):
        return


class App:
    def __init__(
        self,
        store: Store,
        config: Config,
        clock: Clock,
        alerts: Alerts,
        feed_dir: str | None = None,
        fault_plan: FaultPlan | None = None,
        shadow_ids: typing.Sequence[str] = (),
        collect: bool = True,
    ):
        self._store = store
        self._config = config
        self._clock = clock
        self._alerts = alerts
        self._shadow_ids = tuple(shadow_ids)
        # A publisher process has no collector: it only reads what collectors wrote.
        self._collector = None
        if collect:
            self._collector = build_collector(store, config, clock, alerts, fault_plan)
        destinations = [SqliteDestination(store)]
        if feed_dir is not None:
            destinations.append(JsonlDestination(feed_dir))
        self._publisher = Publisher(store, config, clock, destinations, alerts)
        # Values committed to the database but not yet in the feed (a crash between the
        # two) are sent now, whichever live run they belong to.
        self._publisher.catch_up()
        # The fast value has its own feed and raises no alerts of its own: it reads the
        # same inputs as the official tick, which already alerts.
        self._indicative = None
        self._indicative_run_ids = []
        if config.indicative_interval_seconds is not None:
            fast = [SqliteDestination(store)]
            if feed_dir is not None:
                fast.append(JsonlDestination(posixpath.join(feed_dir, 'indicative')))
            self._indicative = Publisher(
                store, config, clock, fast, _QuietAlerts(), RunMode.INDICATIVE
            )
        self._live_run_ids = []
        self._shadow_run_ids = []
        self._ticks_published = 0

    @property
    def collector(self):
        return self._collector

    @property
    def publisher(self) -> Publisher:
        return self._publisher

    @property
    def live_run_ids(self) -> tuple[int, ...]:
        return tuple(self._live_run_ids)

    @property
    def shadow_run_ids(self) -> tuple[int, ...]:
        return tuple(self._shadow_run_ids)

    @property
    def indicative_run_ids(self) -> tuple[int, ...]:
        return tuple(self._indicative_run_ids)

    @property
    def ticks_published(self) -> int:
        return self._ticks_published

    # Collection begins at collect_from; publishing begins at the first tick at or after
    # publish_from.
    def attach(
        self,
        runtime: Runtime,
        collect_from: datetime.datetime,
        publish_from: datetime.datetime,
    ):
        self._collector.attach(runtime, collect_from)
        interval = self._config.publish_interval_seconds
        far = publish_from + datetime.timedelta(seconds=interval)
        first = tick_times(publish_from, far, interval)[0]
        runtime.scheduler.schedule_interval(
            self._on_tick,
            first,
            datetime.timedelta(seconds=interval),
            priority=_PUBLISH_PRIORITY,
        )
        if self._indicative is not None:
            fast = self._config.indicative_interval_seconds
            far = publish_from + datetime.timedelta(seconds=fast)
            runtime.scheduler.schedule_interval(
                self._on_indicative,
                tick_times(publish_from, far, fast)[0],
                datetime.timedelta(seconds=fast),
                priority=_PUBLISH_PRIORITY,
            )

    def _on_indicative(self, tick_at: datetime.datetime):
        live_id = live_formula_at(self._store, tick_at)
        if live_id is None:
            return
        run_id, spec, function = self._run_for(
            live_id, RunMode.INDICATIVE, tick_at, self._indicative_run_ids
        )
        self._indicative.publish_tick(run_id, spec, function, tick_at)

    def _run_for(
        self, formula_id: str, mode: RunMode, tick_at: datetime.datetime, seen: list
    ):
        spec, function = load_formula(self._store, formula_id)
        run_id = find_or_create_run(
            self._store, self._config, spec, mode, self._clock.now, tick_at
        )
        if run_id not in seen:
            seen.append(run_id)
        return run_id, spec, function

    # Publishes one tick outside the regular schedule.
    def publish(self, tick_at: datetime.datetime):
        self._on_tick(tick_at)

    def publish_indicative(self, tick_at: datetime.datetime):
        if self._indicative is not None:
            self._on_indicative(tick_at)

    def _on_tick(self, tick_at: datetime.datetime):
        live_id = live_formula_at(self._store, tick_at)
        if live_id is None:
            raise RuntimeError(f'no formula has been promoted for tick {to_iso(tick_at)}')
        run_id, spec, function = self._run_for(
            live_id, RunMode.LIVE, tick_at, self._live_run_ids
        )
        ticks = self._publisher.publish_tick(run_id, spec, function, tick_at)
        self._ticks_published += len(ticks)

        # Shadow formulas see exactly the same snapshots, are stored, and are never
        # sent to the feed.
        for shadow_id in self._shadow_ids:
            if shadow_id == live_id:
                continue
            shadow_run, shadow_spec, shadow_function = self._run_for(
                shadow_id, RunMode.SHADOW, tick_at, self._shadow_run_ids
            )
            self._publisher.run_ticks(
                shadow_run, shadow_spec, shadow_function, [tick_at], write_feeds=False
            )


# Runs the whole pipeline on simulated time over [start, end). Calling it again on the
# same database with a later window continues where the last call stopped.
def simulate(
    store: Store,
    config: Config,
    start: datetime.datetime,
    end: datetime.datetime,
    live_formula: str,
    alerts: Alerts,
    formula_dir: str = 'formulas',
    shadow_ids: typing.Sequence[str] = (),
    feed_dir: str | None = None,
    fault_plan: FaultPlan | None = None,
) -> SimulationSummary:
    register_all(store, config, formula_dir, start)

    has_jobs = store.conn.execute('SELECT COUNT(*) FROM jobs').fetchone()[0] > 0
    if has_jobs:
        collect_from = start
    else:
        collect_from = start - WARMUP

    if live_formula_at(store, start) is None:
        with store.transaction() as conn:
            conn.execute(
                'INSERT INTO promotions (formula_id, effective_at, created_at, notes) '
                'VALUES (?, ?, ?, ?)',
                (live_formula, to_iso(start), to_iso(start), 'initial live formula'),
            )

    clock = Clock(collect_from)
    runtime = Runtime(Mode.BACKTEST, clock, end)
    app = App(store, config, clock, alerts, feed_dir, fault_plan, shadow_ids)
    app.attach(runtime, collect_from, start)
    runtime.run()

    sent = ()
    if hasattr(alerts, 'sent'):
        sent = tuple(alerts.sent)
    return SimulationSummary(
        start, end, app.live_run_ids, app.shadow_run_ids, app.ticks_published, sent
    )


# Computes each formula over [start, end) from stored observations. It uses the same
# Publisher.run_ticks path as live publishing, with feeds switched off.
def backtest(
    store: Store,
    config: Config,
    formula_ids: typing.Sequence[str],
    start: datetime.datetime,
    end: datetime.datetime,
    alerts: Alerts,
) -> list[int]:
    ticks = tick_times(start, end, config.publish_interval_seconds)
    fingerprint = runs.data_fingerprint(store, start, end)
    publisher = Publisher(store, config, Clock(end), [SqliteDestination(store)], alerts)
    run_ids = []
    for formula_id in formula_ids:
        spec, function = load_formula(store, formula_id)
        run_id = runs.create_run(
            store,
            spec,
            RunMode.BACKTEST,
            end,
            start_at=start,
            end_at=end,
            policy=_policy(config),
            git_commit=runs.git_commit(),
        )
        written = publisher.run_ticks(run_id, spec, function, ticks, write_feeds=False)
        published = 0
        for tick in written:
            if tick.value is not None:
                published += 1
        runs.finish_run(
            store, run_id, {'ticks': len(written), 'published': published}, fingerprint
        )
        run_ids.append(run_id)
    return run_ids


# Replays every value of the given runs (default: all runs) and checks that today's
# snapshot still selects the inputs that were recorded.
def verify(
    store: Store, config: Config, run_ids: typing.Sequence[int] | None = None
) -> list[VerifyResult]:
    if run_ids is None:
        run_ids = []
        for record in runs.list_runs(store):
            run_ids.append(record.run_id)
    results = []
    for run_id in run_ids:
        record = runs.get_run(store, run_id)
        spec, function = load_formula(store, record.formula_id)
        run_config = config_for_run(config, record.policy)
        results.append(verify_run(store, run_config, run_id, function, spec))
    return results


# ---- Live runs -------------------------------------------------------------------------

# How long a --once run waits for the first collection of every source before it
# publishes with whatever has arrived.
_ONCE_LIMIT = datetime.timedelta(minutes=5)
_ONCE_SETTLE = datetime.timedelta(seconds=2)


# Collects every source for every artist straight away, without waiting for each
# source's next scheduled slot. A daily source would otherwise leave the index NOT_READY
# for up to a day after start.
def create_bootstrap_jobs(
    store: Store, config: Config, now: datetime.datetime
) -> list[int]:
    job_ids = []
    with store.transaction():
        for source in config.sources:
            if source.mode == 'stream':
                continue
            recent = to_iso(now - datetime.timedelta(seconds=source.cadence_seconds))
            for index, artist in enumerate(config.artists):
                # Not if this source and artist already has a job within its last
                # cadence: a restart, or a second collector, must not fetch it again.
                existing = store.conn.execute(
                    'SELECT 1 FROM jobs WHERE source = ? AND artist = ? '
                    'AND scheduled_at > ? LIMIT 1',
                    (source.source_id, artist.artist_id, recent),
                ).fetchone()
                if existing is not None:
                    continue
                scheduled_at = now + datetime.timedelta(seconds=index)
                job_id = create_job(store, source, artist.artist_id, scheduled_at, now)
                if job_id is not None:
                    job_ids.append(job_id)
    return job_ids


def _open_job_count(store: Store, job_ids: list[int]) -> int:
    count = 0
    for job_id in job_ids:
        row = store.conn.execute(
            'SELECT status FROM jobs WHERE job_id = ?', (job_id,)
        ).fetchone()
        if row is not None and row[0] in ('PENDING', 'LEASED'):
            count += 1
    return count


# For a --once run: when the first collection of every source has finished, publish a
# single tick and stop.
class _PublishOnce(Process):
    def __init__(self, store: Store, runtime: Runtime, app: App, job_ids: list[int]):
        self._store = store
        self._runtime = runtime
        self._app = app
        self._job_ids = job_ids
        self._scheduled = False

    def cycle(self) -> bool:
        if self._scheduled:
            return False
        if _open_job_count(self._store, self._job_ids) > 0:
            return False
        self._scheduled = True
        # A value is used only if it was available strictly before the tick, so the
        # tick is placed just after the last collection finished.
        latest = self._runtime.clock.now
        for job_id in self._job_ids:
            row = self._store.conn.execute(
                'SELECT MAX(available_at) FROM observations WHERE job_id = ?', (job_id,)
            ).fetchone()
            if row[0] is not None and from_iso(row[0]) > latest:
                latest = from_iso(row[0])
        tick_at = latest + _ONCE_SETTLE
        self._runtime.scheduler.schedule_once(tick_at, self._publish, _PUBLISH_PRIORITY)
        return True

    def _publish(self, tick_at: datetime.datetime):
        self._app.publish(tick_at)
        self._runtime.stop()


# Makes live_formula the live formula from the tick interval containing `start`, unless
# some formula is already live then. The check and the insert are one transaction, so
# processes starting together cannot both insert.
def ensure_initial_promotion(
    store: Store, config: Config, live_formula: str, start: datetime.datetime
):
    with store.transaction() as conn:
        if live_formula_at(store, start) is not None:
            return
        effective_at = floor_to_interval(start, config.publish_interval_seconds)
        conn.execute(
            'INSERT INTO promotions (formula_id, effective_at, created_at, notes) '
            'VALUES (?, ?, ?, ?)',
            (live_formula, to_iso(effective_at), to_iso(start), 'initial live formula'),
        )


# Runs the pipeline on the real clock. The code path is the one simulate() uses; only the
# clock differs. With once=True it collects every source once, publishes one tick and
# returns.
def run_live(
    store: Store,
    config: Config,
    hours: float,
    live_formula: str,
    alerts: Alerts,
    formula_dir: str,
    feed_dir: str | None = None,
    once: bool = False,
    clock: Clock | None = None,
    sleep_seconds: float = 0.5,
) -> SimulationSummary:
    if clock is None:
        clock = Clock()
    clock.measure_time(clock.wall_time())
    start = clock.now
    register_all(store, config, formula_dir, start)

    ensure_initial_promotion(store, config, live_formula, start)

    if once:
        end = start + _ONCE_LIMIT
    else:
        end = start + datetime.timedelta(hours=hours)
    runtime = Runtime(Mode.LIVE, clock, end, sleep_seconds)
    app = App(store, config, clock, alerts, feed_dir)
    job_ids = create_bootstrap_jobs(store, config, start)
    if once:
        app.collector.attach(runtime, start)
        runtime.register_process(_PublishOnce(store, runtime, app, job_ids))
    else:
        app.attach(runtime, start, start)
    runtime.run()
    app.collector.stop_streams()

    sent = ()
    if hasattr(alerts, 'sent'):
        sent = tuple(alerts.sent)
    return SimulationSummary(
        start, clock.now, app.live_run_ids, app.shadow_run_ids, app.ticks_published, sent
    )


# ---- Collection and publishing as separate processes ---------------------------------
#
# Each function below is the whole body of one operating-system process. The processes
# share nothing but the database. See coordination.py for how they stay consistent.


def _stream_lease_name(source_id: str) -> str:
    return f'stream:{source_id}'


# A collector: plans jobs, fetches, runs the streams it holds the lease for, and writes
# observations. Any number may run against one database. source_ids limits it to some
# sources, so a slow source can be given its own process.
def run_collector(
    store: Store,
    config: Config,
    clock: Clock,
    alerts: Alerts,
    name: str,
    until: datetime.datetime | None = None,
    fault_plan: FaultPlan | None = None,
    source_ids: typing.Sequence[str] = (),
    sleep_seconds: float = 0.2,
):
    if source_ids:
        sources = []
        for source in config.sources:
            if source.source_id in source_ids:
                sources.append(source)
        config = config._replace(sources=tuple(sources))

    runtime = Runtime(Mode.LIVE, clock, until, sleep_seconds)
    clock.measure_time(clock.wall_time())
    start = clock.now
    timing = timing_for(clock, config.publish_grace_seconds)

    heartbeat = Heartbeat(store, clock, name, COLLECTOR, timing)
    heartbeat.start()
    collector = build_collector(store, config, clock, alerts, fault_plan, name)
    create_bootstrap_jobs(store, config, start)
    collector.attach(runtime, start, streams_active=False)

    # A stream may be read by one process only, or its posts would be written twice.
    keepers = []
    for stream in collector.streams:
        lease = Lease(
            store,
            clock,
            _stream_lease_name(stream.source_id),
            name,
            timing.lease_ttl_seconds,
        )
        keeper = LeaseKeeper(
            lease, clock, timing.lease_renew_seconds, stream.activate, stream.deactivate
        )
        keepers.append(keeper)
        runtime.register_process(keeper)
    # Last, so the watermark is written after this turn's work.
    runtime.register_process(heartbeat)

    runtime.stop_on_signals()
    _logger.info('collector %s started at %s', name, to_iso(start))
    runtime.run()

    collector.stop_streams()
    for keeper in keepers:
        keeper.stop()
    heartbeat.stop()
    _logger.info('collector %s stopped at %s', name, to_iso(clock.now))


# The most official ticks a publisher will compute after the fact when it starts.
_MAX_CATCH_UP_TICKS = 96


def _last_official_tick(store: Store) -> datetime.datetime | None:
    row = store.conn.execute(
        'SELECT MAX(v.tick_at) FROM index_values v JOIN runs r ON r.run_id = v.run_id '
        'WHERE r.mode = ?',
        (RunMode.LIVE.value,),
    ).fetchone()
    if row is None or row[0] is None:
        return None
    return from_iso(row[0])


def _first_tick_at_or_after(at: datetime.datetime, interval: int) -> datetime.datetime:
    far = at + datetime.timedelta(seconds=interval)
    return tick_times(at, far, interval)[0]


# The publishing side of a publisher process. It publishes only while it holds the
# publisher lease; a second publisher process waits as a standby.
#
# Before each tick it waits for the collectors' watermarks (coordination.py), so the
# snapshot at the tick time is complete. If a live collector stays silent it waits at
# most the grace period.
class PublishLoop(Process):
    def __init__(
        self,
        store: Store,
        config: Config,
        clock: Clock,
        alerts: Alerts,
        name: str,
        timing: Timing,
        feed_dir: str | None = None,
        shadow_ids: typing.Sequence[str] = (),
    ):
        self._store = store
        self._config = config
        self._clock = clock
        self._alerts = alerts
        self._name = name
        self._timing = timing
        self._feed_dir = feed_dir
        self._shadow_ids = tuple(shadow_ids)
        self._lease = Lease(store, clock, PUBLISHER_LEASE, name, timing.lease_ttl_seconds)
        self._next_lease_try = None
        self._app = None
        self._next_official = None
        self._next_indicative = None
        self._ticks_published = 0
        self._waited_for = None

    @property
    def is_leader(self) -> bool:
        return self._app is not None

    @property
    def ticks_published(self) -> int:
        return self._ticks_published

    def stop(self):
        if self._app is not None:
            self._app = None
            self._lease.release()

    def _become_leader(self, now: datetime.datetime):
        # Built only now: the feed files are read here to find where the previous
        # publisher stopped, and values it stored but did not send are sent.
        self._app = App(
            self._store,
            self._config,
            self._clock,
            self._alerts,
            self._feed_dir,
            None,
            self._shadow_ids,
            collect=False,
        )
        interval = self._config.publish_interval_seconds
        step = datetime.timedelta(seconds=interval)
        upcoming = _first_tick_at_or_after(now, interval)
        last = _last_official_tick(self._store)
        if last is None:
            self._next_official = upcoming
        else:
            # Ticks missed while no publisher ran are computed now. Each uses only what
            # was available before its own tick time, so it is the value that would
            # have been published then; published_at shows it went out late.
            self._next_official = last + step
            oldest = upcoming - _MAX_CATCH_UP_TICKS * step
            if self._next_official < oldest:
                self._alerts.send(
                    f'publisher {self._name}: ticks from {to_iso(self._next_official)} '
                    f'to {to_iso(oldest - step)} were missed and are not computed'
                )
                self._next_official = oldest
            elif self._next_official < upcoming:
                _logger.warning(
                    'catching up official ticks from %s', to_iso(self._next_official)
                )
        fast = self._config.indicative_interval_seconds
        self._next_indicative = None
        if fast is not None:
            self._next_indicative = _first_tick_at_or_after(now, fast)
        _logger.info('publisher %s is the active publisher', self._name)

    def _renew(self, now: datetime.datetime):
        if self._next_lease_try is not None and now < self._next_lease_try:
            return
        self._next_lease_try = now + datetime.timedelta(
            seconds=self._timing.lease_renew_seconds
        )
        held = self._lease.acquire()
        if held and self._app is None:
            self._become_leader(now)
        if not held and self._app is not None:
            _logger.warning('publisher %s lost the lease, standing by', self._name)
            self._app = None

    # The earliest due tick, official before indicative at equal times.
    def _due(self, now: datetime.datetime):
        due = None
        if self._next_official <= now:
            due = (self._next_official, True)
        fast = self._next_indicative
        if fast is not None and fast <= now and (due is None or fast < due[0]):
            due = (fast, False)
        return due

    def _complete(self, tick_at: datetime.datetime, now: datetime.datetime) -> bool:
        if watermark_reached(self._store, tick_at, now, self._timing):
            return True
        grace = datetime.timedelta(seconds=self._timing.grace_seconds)
        if now < tick_at + grace:
            return False
        if self._waited_for != tick_at:
            self._waited_for = tick_at
            _logger.warning(
                'publishing %s without a collector watermark after the grace period',
                to_iso(tick_at),
            )
        return True

    def cycle(self) -> bool:
        now = self._clock.now
        self._renew(now)
        if self._app is None:
            return False
        progressed = False
        while True:
            due = self._due(now)
            if due is None or not self._complete(due[0], now):
                break
            tick_at, official = due
            if official:
                self._app.publish(tick_at)
                self._ticks_published = self._app.ticks_published
                self._next_official = tick_at + datetime.timedelta(
                    seconds=self._config.publish_interval_seconds
                )
            else:
                self._app.publish_indicative(tick_at)
                self._next_indicative = tick_at + datetime.timedelta(
                    seconds=self._config.indicative_interval_seconds
                )
            progressed = True
        return progressed


# A publisher: computes ticks from what collectors wrote and sends them to the feeds.
def run_publisher(
    store: Store,
    config: Config,
    clock: Clock,
    alerts: Alerts,
    name: str,
    until: datetime.datetime | None = None,
    feed_dir: str | None = None,
    shadow_ids: typing.Sequence[str] = (),
    sleep_seconds: float = 0.1,
) -> int:
    runtime = Runtime(Mode.LIVE, clock, until, sleep_seconds)
    clock.measure_time(clock.wall_time())
    timing = timing_for(clock, config.publish_grace_seconds)

    heartbeat = Heartbeat(store, clock, name, PUBLISHER, timing)
    heartbeat.start()
    loop = PublishLoop(store, config, clock, alerts, name, timing, feed_dir, shadow_ids)
    runtime.register_process(loop)
    runtime.register_process(heartbeat)

    runtime.stop_on_signals()
    _logger.info('publisher %s started at %s', name, to_iso(clock.now))
    runtime.run()

    loop.stop()
    heartbeat.stop()
    _logger.info('publisher %s stopped at %s', name, to_iso(clock.now))
    return loop.ticks_published

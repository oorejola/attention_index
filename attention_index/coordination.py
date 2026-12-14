import datetime
import json
import logging
import os
import typing

from attention_index.alerts import LogAlerts
from attention_index.runtime import Clock, Process, ScaledClock
from attention_index.store import Store
from attention_index.util.timeutil import from_iso, from_iso_or_none, to_iso

_logger = logging.getLogger(__name__)

COLLECTOR = 'collector'
PUBLISHER = 'publisher'
PUBLISHER_LEASE = 'publisher'
_CLOCK_SETTING = 'clock'


# What several processes need in order to share one database safely, all of it rows in
# that database:
#
#   Heartbeat  each process says it is alive, and a collector also states its watermark
#   watermark  how the publisher knows that everything before a tick has been written
#   Lease      a named, expiring claim, for work that exactly one process may do
#
# Times are read from the injected Clock inside the write transaction (Clock.stamp), so
# the database's single write lock is the one ordering every process agrees on.


# Intervals in clock seconds, scaled by the clock's speed so that an accelerated run
# keeps roughly the same intervals in real time.
class Timing(typing.NamedTuple):
    beat_seconds: float
    process_ttl_seconds: float
    grace_seconds: float
    lease_ttl_seconds: float
    lease_renew_seconds: float


def timing_for(clock: Clock, grace_seconds: float = 2.0) -> Timing:
    speed = clock.speed
    return Timing(
        max(1.0, 0.05 * speed),
        10.0 * speed,
        grace_seconds * speed,
        10.0 * speed,
        3.0 * speed,
    )


def _seconds(value: float) -> datetime.timedelta:
    return datetime.timedelta(seconds=value)


def _is_running(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


class ProcessInfo(typing.NamedTuple):
    name: str
    role: str
    pid: int
    started_at: datetime.datetime
    # None once the process has stopped cleanly.
    heartbeat_at: datetime.datetime | None
    watermark: datetime.datetime | None
    detail: str | None


# One row per process. A collector's row carries its watermark W, a promise that every
# observation it commits from now on has available_at >= W. It holds because both are
# read from the clock inside a write transaction and a process's clock never goes back.
class Heartbeat(Process):
    def __init__(self, store: Store, clock: Clock, name: str, role: str, timing: Timing):
        self._store = store
        self._clock = clock
        self._name = name
        self._role = role
        self._timing = timing
        self._last_beat = None

    def start(self):
        with self._store.transaction() as conn:
            row = conn.execute(
                'SELECT pid FROM processes WHERE name = ? AND heartbeat_at IS NOT NULL',
                (self._name,),
            ).fetchone()
            # Two processes under one name would share a watermark and every lease.
            if row is not None and row[0] != os.getpid() and _is_running(row[0]):
                raise RuntimeError(f'{self._name} is already running as pid {row[0]}')
            stamp = to_iso(self._clock.stamp())
            conn.execute(
                'INSERT OR REPLACE INTO processes (name, role, pid, started_at, '
                'heartbeat_at, watermark, detail) VALUES (?, ?, ?, ?, ?, ?, ?)',
                (self._name, self._role, os.getpid(), stamp, stamp, stamp, 'running'),
            )
        self._last_beat = self._clock.now

    def beat(self):
        with self._store.transaction() as conn:
            stamp = to_iso(self._clock.stamp())
            conn.execute(
                'UPDATE processes SET heartbeat_at = ?, watermark = ? WHERE name = ?',
                (stamp, stamp, self._name),
            )
        self._last_beat = self._clock.now

    # A clean stop removes the process from the set the publisher waits for.
    def stop(self):
        with self._store.transaction() as conn:
            conn.execute(
                "UPDATE processes SET heartbeat_at = NULL, detail = 'stopped' "
                'WHERE name = ?',
                (self._name,),
            )

    # Never reports progress, so the loop still sleeps between beats.
    def cycle(self) -> bool:
        now = self._clock.now
        if self._last_beat is None or now - self._last_beat >= _seconds(
            self._timing.beat_seconds
        ):
            self.beat()
        return False


def list_processes(store: Store) -> list[ProcessInfo]:
    rows = store.conn.execute(
        'SELECT name, role, pid, started_at, heartbeat_at, watermark, detail '
        'FROM processes ORDER BY role, name'
    ).fetchall()
    result = []
    for row in rows:
        result.append(
            ProcessInfo(
                row[0],
                row[1],
                row[2],
                from_iso(row[3]),
                from_iso_or_none(row[4]),
                from_iso_or_none(row[5]),
                row[6],
            )
        )
    return result


def is_alive(info: ProcessInfo, now: datetime.datetime, timing: Timing) -> bool:
    if info.heartbeat_at is None:
        return False
    return info.heartbeat_at >= now - _seconds(timing.process_ttl_seconds)


# True when every live collector has promised to write nothing more before tick_at, so
# the snapshot at tick_at is complete and will read the same in any later replay. A
# collector whose heartbeat has lapsed is not waited for: whatever it commits next is
# stamped at commit time, which is later than tick_at.
def watermark_reached(
    store: Store, tick_at: datetime.datetime, now: datetime.datetime, timing: Timing
) -> bool:
    for info in list_processes(store):
        if info.role != COLLECTOR or not is_alive(info, now, timing):
            continue
        if info.watermark is None or info.watermark < tick_at:
            return False
    return True


class LeaseInfo(typing.NamedTuple):
    name: str
    holder: str
    acquired_at: datetime.datetime
    expires_at: datetime.datetime


def list_leases(store: Store) -> list[LeaseInfo]:
    rows = store.conn.execute(
        'SELECT name, holder, acquired_at, expires_at FROM leases ORDER BY name'
    ).fetchall()
    result = []
    for row in rows:
        result.append(LeaseInfo(row[0], row[1], from_iso(row[2]), from_iso(row[3])))
    return result


# A named claim that expires unless renewed. Whoever holds it is the only process that
# may do the named work; if the holder dies, another process takes it after the expiry.
class Lease:
    def __init__(
        self, store: Store, clock: Clock, name: str, holder: str, ttl_seconds: float
    ):
        self._store = store
        self._clock = clock
        self._name = name
        self._holder = holder
        self._ttl = _seconds(ttl_seconds)

    @property
    def name(self) -> str:
        return self._name

    # Takes the lease if it is free, expired or already ours, and extends it. Returns
    # whether this holder has it now.
    def acquire(self) -> bool:
        with self._store.transaction() as conn:
            now = self._clock.stamp()
            row = conn.execute(
                'SELECT holder, acquired_at, expires_at FROM leases WHERE name = ?',
                (self._name,),
            ).fetchone()
            acquired_at = to_iso(now)
            if row is not None:
                if row[0] == self._holder:
                    acquired_at = row[1]
                elif from_iso(row[2]) > now:
                    return False
            conn.execute(
                'INSERT OR REPLACE INTO leases (name, holder, acquired_at, expires_at) '
                'VALUES (?, ?, ?, ?)',
                (self._name, self._holder, acquired_at, to_iso(now + self._ttl)),
            )
        return True

    def release(self):
        with self._store.transaction() as conn:
            conn.execute(
                'DELETE FROM leases WHERE name = ? AND holder = ?',
                (self._name, self._holder),
            )


# Keeps trying for a lease and renews it while held. on_acquire runs when the lease is
# gained and on_lose when a renewal fails, which means another process has taken over.
class LeaseKeeper(Process):
    def __init__(
        self,
        lease: Lease,
        clock: Clock,
        renew_seconds: float,
        on_acquire: typing.Callable[[], typing.Any],
        on_lose: typing.Callable[[], typing.Any],
    ):
        self._lease = lease
        self._clock = clock
        self._renew = _seconds(renew_seconds)
        self._on_acquire = on_acquire
        self._on_lose = on_lose
        self._held = False
        self._next_try = None

    @property
    def held(self) -> bool:
        return self._held

    def cycle(self) -> bool:
        now = self._clock.now
        if self._next_try is not None and now < self._next_try:
            return False
        self._next_try = now + self._renew
        held = self._lease.acquire()
        if held and not self._held:
            self._held = True
            _logger.info('lease %s acquired', self._lease.name)
            self._on_acquire()
            return True
        if not held and self._held:
            self._held = False
            _logger.warning('lease %s lost', self._lease.name)
            self._on_lose()
            return True
        return False

    def stop(self):
        if self._held:
            self._held = False
            self._lease.release()


# Alerts that are also stored, so they can be read across processes and after the fact.
class StoreAlerts(LogAlerts):
    def __init__(self, store: Store, clock: Clock, process: str):
        super().__init__()
        self._store = store
        self._clock = clock
        self._process = process

    def send(self, text: str):
        super().send(text)
        with self._store.transaction() as conn:
            conn.execute(
                'INSERT INTO alerts (at, process, text) VALUES (?, ?, ?)',
                (to_iso(self._clock.stamp()), self._process, text),
            )


# ---- The clock every process of one deployment shares ---------------------------------


# speed 1 is the real clock. Any other speed is recorded in the database, so that every
# process started against it, and `index status`, read the same accelerated time.
def save_clock(
    store: Store,
    speed: float,
    real_origin: datetime.datetime,
    clock_origin: datetime.datetime,
):
    with store.transaction() as conn:
        conn.execute('DELETE FROM settings WHERE key = ?', (_CLOCK_SETTING,))
        if speed == 1.0:
            return
        value = json.dumps(
            {
                'speed': speed,
                'real_origin': real_origin.isoformat(),
                'clock_origin': to_iso(clock_origin),
            },
            sort_keys=True,
        )
        conn.execute(
            'INSERT INTO settings (key, value) VALUES (?, ?)', (_CLOCK_SETTING, value)
        )


def open_clock(store: Store) -> Clock:
    row = store.conn.execute(
        'SELECT value FROM settings WHERE key = ?', (_CLOCK_SETTING,)
    ).fetchone()
    if row is None:
        return Clock()
    saved = json.loads(row[0])
    return ScaledClock(
        datetime.datetime.fromisoformat(saved['real_origin']),
        from_iso(saved['clock_origin']),
        float(saved['speed']),
    )

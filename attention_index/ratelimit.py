import datetime
import math
import typing

from attention_index.config import SourceConfig
from attention_index.interfaces import QuotaExhausted, RateLimited
from attention_index.runtime import Clock
from attention_index.store import Store
from attention_index.util.timeutil import from_iso_or_none, to_iso

_DAY = datetime.timedelta(days=1)


class SourceState(typing.NamedTuple):
    source: str
    paused_until: datetime.datetime | None
    pause_reason: str | None
    consecutive_failures: int
    breaker_open_until: datetime.datetime | None

    # The time until which no job of this source may run, or None if it may run now.
    def blocked_until(self, now: datetime.datetime) -> datetime.datetime | None:
        blocked = None
        if self.paused_until is not None and self.paused_until > now:
            blocked = self.paused_until
        breaker = self.breaker_open_until
        if (
            breaker is not None
            and breaker > now
            and (blocked is None or breaker > blocked)
        ):
            blocked = breaker
        return blocked

    def blocked_reason(self, now: datetime.datetime) -> str | None:
        reasons = []
        if self.paused_until is not None and self.paused_until > now:
            reasons.append(f'{self.pause_reason} until {to_iso(self.paused_until)}')
        if self.breaker_open_until is not None and self.breaker_open_until > now:
            reasons.append(
                f'circuit breaker open until {to_iso(self.breaker_open_until)}'
            )
        if not reasons:
            return None
        return ', '.join(reasons)


# Pause and circuit-breaker state per source, kept in source_state so it survives a
# restart.
class SourceStates:
    def __init__(self, store: Store):
        self._store = store

    def ensure(self, source_id: str):
        self._store.conn.execute(
            'INSERT OR IGNORE INTO source_state (source) VALUES (?)', (source_id,)
        )

    def get(self, source_id: str) -> SourceState:
        row = self._store.conn.execute(
            'SELECT paused_until, pause_reason, consecutive_failures, breaker_open_until '
            'FROM source_state WHERE source = ?',
            (source_id,),
        ).fetchone()
        if row is None:
            return SourceState(source_id, None, None, 0, None)
        return SourceState(
            source_id,
            from_iso_or_none(row[0]),
            row[1],
            row[2],
            from_iso_or_none(row[3]),
        )

    # A pause is only ever extended, never shortened.
    def pause(self, source_id: str, until: datetime.datetime, reason: str):
        with self._store.transaction():
            self.ensure(source_id)
            state = self.get(source_id)
            if state.paused_until is not None and state.paused_until >= until:
                return
            self._store.conn.execute(
                'UPDATE source_state SET paused_until = ?, pause_reason = ? '
                'WHERE source = ?',
                (to_iso(until), reason, source_id),
            )

    # Returns True when this failure opened the breaker from the closed state. After the
    # open period one trial job runs; if it fails too the breaker reopens (returns False).
    def record_failure(self, source: SourceConfig, now: datetime.datetime) -> bool:
        with self._store.transaction():
            self.ensure(source.source_id)
            failures = self.get(source.source_id).consecutive_failures + 1
            open_until = None
            if failures >= source.breaker_failures:
                open_until = now + datetime.timedelta(seconds=source.breaker_open_seconds)
            if open_until is None:
                self._store.conn.execute(
                    'UPDATE source_state SET consecutive_failures = ? WHERE source = ?',
                    (failures, source.source_id),
                )
            else:
                self._store.conn.execute(
                    'UPDATE source_state SET consecutive_failures = ?, '
                    'breaker_open_until = ? WHERE source = ?',
                    (failures, to_iso(open_until), source.source_id),
                )
        return failures == source.breaker_failures

    # Returns True when this success closed a breaker that had opened.
    def record_success(self, source: SourceConfig) -> bool:
        with self._store.transaction():
            self.ensure(source.source_id)
            state = self.get(source.source_id)
            if state.consecutive_failures == 0 and state.breaker_open_until is None:
                return False
            self._store.conn.execute(
                'UPDATE source_state SET consecutive_failures = 0, '
                'breaker_open_until = NULL WHERE source = ?',
                (source.source_id,),
            )
        return state.consecutive_failures >= source.breaker_failures


# The start of the quota day that contains `now`.
def quota_window_start(now: datetime.datetime, reset_utc_hour: int) -> datetime.datetime:
    start = now.replace(hour=reset_utc_hour, minute=0, second=0, microsecond=0)
    if start > now:
        start -= _DAY
    return start


def quota_reset_at(now: datetime.datetime, reset_utc_hour: int) -> datetime.datetime:
    return quota_window_start(now, reset_utc_hour) + _DAY


def quota_used(
    store: Store, source_id: str, kind: str, window_start: datetime.datetime
) -> int:
    row = store.conn.execute(
        'SELECT used FROM quota_usage WHERE source = ? AND kind = ? AND window_start = ?',
        (source_id, kind, to_iso(window_start)),
    ).fetchone()
    if row is None:
        return 0
    return row[0]


# The CallGate of one source: a token bucket shared by all artists plus the daily quota
# per call kind. Both live in the database, so a restart cannot reset them. Every call is
# written as soon as it is allowed, because a call that was made stays spent even if the
# job around it fails.
class SourceGate:
    def __init__(self, store: Store, source: SourceConfig, clock: Clock):
        self._store = store
        self._source = source
        self._clock = clock
        self._capacity = float(source.rate_per_minute)
        self._refill_per_second = source.rate_per_minute / 60.0

    def _tokens(self, now: datetime.datetime) -> float:
        row = self._store.conn.execute(
            'SELECT tokens, tokens_at FROM source_state WHERE source = ?',
            (self._source.source_id,),
        ).fetchone()
        if row is None or row[0] is None or row[1] is None:
            return self._capacity
        elapsed = (now - from_iso_or_none(row[1])).total_seconds()
        if elapsed < 0:
            elapsed = 0.0
        return min(self._capacity, row[0] + elapsed * self._refill_per_second)

    def acquire(self, kind: str):
        source_id = self._source.source_id
        with self._store.transaction():
            now = self._clock.stamp()
            window_start = quota_window_start(now, self._source.quota_reset_utc_hour)
            limit = self._source.quotas.get(kind)
            used = 0
            if limit is not None:
                used = quota_used(self._store, source_id, kind, window_start)
                if used >= limit:
                    raise QuotaExhausted(window_start + _DAY)

            tokens = self._tokens(now)
            if tokens < 1.0:
                wait = math.ceil((1.0 - tokens) / self._refill_per_second)
                raise RateLimited(max(1, wait))

            self._store.conn.execute(
                'INSERT OR IGNORE INTO source_state (source) VALUES (?)', (source_id,)
            )
            self._store.conn.execute(
                'UPDATE source_state SET tokens = ?, tokens_at = ? WHERE source = ?',
                (tokens - 1.0, to_iso(now), source_id),
            )
            if limit is not None:
                self._store.conn.execute(
                    'INSERT OR REPLACE INTO quota_usage (source, kind, window_start, '
                    'used) '
                    'VALUES (?, ?, ?, ?)',
                    (source_id, kind, to_iso(window_start), used + 1),
                )

    # Call kind -> calls spent in the current quota day.
    def quota_usage(self) -> dict[str, int]:
        window_start = quota_window_start(
            self._clock.now, self._source.quota_reset_utc_hour
        )
        usage = {}
        for kind in sorted(self._source.quotas):
            usage[kind] = quota_used(
                self._store, self._source.source_id, kind, window_start
            )
        return usage


# Used by backfill, which replays past slots and spends no real budget.
class OpenGate:
    def acquire(self, kind: str):
        return

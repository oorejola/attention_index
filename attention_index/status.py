import datetime

from attention_index.coordination import (
    COLLECTOR,
    is_alive,
    list_leases,
    list_processes,
    timing_for,
)
from attention_index.freshness import percentile
from attention_index.runtime import Clock
from attention_index.store import Store
from attention_index.util.timeutil import from_iso, to_iso

_RECENT_VALUES = 40
_RECENT_ALERTS = 5


def _age(now: datetime.datetime, then: datetime.datetime | None) -> str:
    if then is None:
        return '-'
    return f'{(now - then).total_seconds():.0f}s'


def _process_lines(store: Store, clock: Clock, now: datetime.datetime) -> list[str]:
    timing = timing_for(clock)
    lines = ['Processes']
    lines.append(
        f'  {"name":<14} {"role":<10} {"pid":>7} {"state":<8} {"heartbeat":>10} '
        f'{"watermark":>10}'
    )
    for info in list_processes(store):
        state = 'dead'
        if info.heartbeat_at is None:
            state = 'stopped'
        elif is_alive(info, now, timing):
            state = 'alive'
        watermark = None
        if info.role == COLLECTOR:
            watermark = info.watermark
        lines.append(
            f'  {info.name:<14} {info.role:<10} {info.pid:>7} {state:<8} '
            f'{_age(now, info.heartbeat_at):>10} {_age(now, watermark):>10}'
        )
    return lines


def _lease_lines(store: Store, now: datetime.datetime) -> list[str]:
    lines = ['Leases']
    leases = list_leases(store)
    if not leases:
        lines.append('  none held')
    for lease in leases:
        state = 'held'
        if lease.expires_at <= now:
            state = 'expired'
        lines.append(
            f'  {lease.name:<18} {lease.holder:<14} {state:<8} '
            f'since {to_iso(lease.acquired_at)}'
        )
    return lines


def _job_lines(store: Store, now: datetime.datetime) -> list[str]:
    rows = store.conn.execute(
        'SELECT status, COUNT(*) FROM jobs GROUP BY status ORDER BY status'
    ).fetchall()
    lines = [f'Jobs  {dict(rows)}']
    oldest = store.conn.execute(
        "SELECT MIN(scheduled_at) FROM jobs WHERE status IN ('PENDING', 'LEASED') "
        'AND scheduled_at <= ?',
        (to_iso(now),),
    ).fetchone()[0]
    if oldest is not None:
        lines.append(f'  oldest unfinished job was due {_age(now, from_iso(oldest))} ago')
    owners = store.conn.execute(
        "SELECT lease_owner, COUNT(*) FROM jobs WHERE status = 'DONE' "
        'AND lease_owner IS NOT NULL GROUP BY lease_owner ORDER BY lease_owner'
    ).fetchall()
    if owners:
        lines.append(f'  done, by collector: {dict(owners)}')
    return lines


def _source_lines(store: Store, now: datetime.datetime) -> list[str]:
    lines = ['Sources']
    rows = store.conn.execute(
        'SELECT source, paused_until, pause_reason, consecutive_failures, '
        'breaker_open_until FROM source_state ORDER BY source'
    ).fetchall()
    for source, paused_until, reason, failures, breaker in rows:
        state = 'ok'
        if paused_until is not None and from_iso(paused_until) > now:
            state = f'paused until {paused_until} ({reason})'
        if breaker is not None and from_iso(breaker) > now:
            state = f'breaker open until {breaker}'
        lines.append(f'  {source:<10} {state}  consecutive failures: {failures}')
    return lines


def _tick_lines(store: Store) -> list[str]:
    lines = ['Latest official tick']
    rows = store.conn.execute(
        'SELECT v.artist, v.tick_at, v.value, v.status FROM index_values v '
        "JOIN runs r ON r.run_id = v.run_id WHERE r.mode = 'LIVE' AND v.tick_at = "
        '(SELECT MAX(v2.tick_at) FROM index_values v2 JOIN runs r2 '
        "ON r2.run_id = v2.run_id WHERE r2.mode = 'LIVE') ORDER BY v.artist"
    ).fetchall()
    if not rows:
        lines.append('  none published yet')
    for artist, tick_at, value, status in rows:
        shown = 'no value'
        if value is not None:
            shown = f'{value:.2f}'
        lines.append(f'  {artist:<15} {tick_at}  {shown:>9}  {status}')

    # How long after its tick time each recent value went out: the cost of the watermark.
    delays = []
    recent = store.conn.execute(
        'SELECT v.tick_at, v.published_at FROM index_values v JOIN runs r '
        "ON r.run_id = v.run_id WHERE r.mode = 'LIVE' AND v.revision = 0 "
        'ORDER BY v.value_id DESC LIMIT ?',
        (_RECENT_VALUES,),
    ).fetchall()
    for tick_at, published_at in recent:
        delays.append((from_iso(published_at) - from_iso(tick_at)).total_seconds())
    if delays:
        ordered = sorted(delays)
        lines.append(
            f'  published after tick time (last {len(ordered)} values): '
            f'median {percentile(ordered, 0.5):.0f}s, max {ordered[-1]:.0f}s'
        )
    return lines


def _alert_lines(store: Store) -> list[str]:
    total = store.conn.execute('SELECT COUNT(*) FROM alerts').fetchone()[0]
    lines = [f'Alerts  {total} stored']
    rows = store.conn.execute(
        'SELECT at, process, text FROM alerts ORDER BY alert_id DESC LIMIT ?',
        (_RECENT_ALERTS,),
    ).fetchall()
    for at, process, text in rows:
        lines.append(f'  {at} {process}: {text[:110]}')
    return lines


# A picture of a deployment, taken from the database alone.
def format_status(store: Store, clock: Clock) -> str:
    now = clock.wall_time()
    kind = 'real time'
    if clock.speed != 1.0:
        kind = f'{clock.speed:g} times real time'
    sections = [
        [f'Clock  {to_iso(now)} ({kind})'],
        _process_lines(store, clock, now),
        _lease_lines(store, now),
        _job_lines(store, now),
        _source_lines(store, now),
        _tick_lines(store),
        _alert_lines(store),
    ]
    parts = []
    for section in sections:
        parts.append('\n'.join(section))
    return '\n\n'.join(parts)

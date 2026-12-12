import json
import os
import posixpath
import signal
import sqlite3
import subprocess
import sys
import time

from attention_index import app
from attention_index.config import load_config
from attention_index.store import Store
from attention_index.util.timeutil import from_iso

# These tests start real operating-system processes: a supervisor, collectors and a
# publisher, sharing one database file and an accelerated clock (600 clock seconds per
# real second, so a tick interval lasts 1.5 real seconds). What happens when is not
# repeatable from run to run, so they assert what must hold whatever the timing.

SPEED = '600'


def _command(db: str, feed: str, hours: str, collectors: str) -> list[str]:
    return [
        sys.executable,
        '-m',
        'attention_index.cli',
        '--db',
        db,
        'up',
        '--fresh',
        '--speed',
        SPEED,
        '--hours',
        hours,
        '--collectors',
        collectors,
        '--feed',
        feed,
    ]


def _restarts(output: str) -> dict[str, int]:
    restarts = {}
    for line in output.splitlines():
        if 'restarts:' in line:
            name, _, count = line.strip().partition('restarts:')
            restarts[name.strip()] = int(count)
    return restarts


# Everything that must be true of a finished run, however its processes were scheduled
# or killed along the way.
def _check_invariants(db: str, feed: str) -> dict:
    store = Store(db)
    rows = store.conn.execute(
        'SELECT v.value_id, v.artist, v.tick_at, v.value, v.status FROM index_values v '
        "JOIN runs r ON r.run_id = v.run_id WHERE r.mode = 'LIVE' ORDER BY v.value_id"
    ).fetchall()
    ticks = []
    seen = set()
    for _, artist, tick_at, value, status in rows:
        # No tick twice, and never a zero in place of a missing value.
        assert (artist, tick_at) not in seen
        seen.add((artist, tick_at))
        if tick_at not in ticks:
            ticks.append(tick_at)
        assert (value is None) == (status in ('HALTED', 'NOT_READY'))
        assert value is None or value > 0
    # No tick missing: consecutive, 15 minutes apart, each for all three artists.
    assert len(ticks) >= 8
    assert len(rows) == 3 * len(ticks)
    for index in range(1, len(ticks)):
        gap = from_iso(ticks[index]) - from_iso(ticks[index - 1])
        assert gap.total_seconds() == 900

    # The feed is the database's official values, each once, in the same order.
    with open(posixpath.join(feed, 'ticks.jsonl')) as handle:
        lines = handle.readlines()
    feed_ids = []
    for line in lines:
        feed_ids.append(json.loads(line)['value_id'])
    stored_ids = []
    for row in rows:
        stored_ids.append(row[0])
    assert feed_ids == stored_ids

    # No collection was done twice.
    duplicates = store.conn.execute(
        'SELECT COUNT(*) FROM (SELECT 1 FROM raw_responses WHERE job_id IS NOT NULL '
        'GROUP BY job_id, attempt HAVING COUNT(*) > 2)'
    ).fetchone()[0]
    assert duplicates == 0
    done_twice = store.conn.execute(
        'SELECT COUNT(*) FROM (SELECT 1 FROM observations WHERE job_id IS NOT NULL '
        'GROUP BY job_id, metric HAVING COUNT(*) > 1)'
    ).fetchone()[0]
    assert done_twice == 0

    # Every published value can be recomputed, and used only what had been written
    # before its tick time.
    config = load_config('config')
    for result in app.verify(store, config):
        assert result.replay_mismatches == 0
        assert result.snapshot_mismatches == 0

    owners = dict(
        store.conn.execute(
            "SELECT lease_owner, COUNT(*) FROM jobs WHERE status = 'DONE' "
            'GROUP BY lease_owner'
        ).fetchall()
    )
    store.close()
    return {'ticks': len(ticks), 'owners': owners}


def test_collectors_and_publisher_as_separate_processes(tmp_path):
    db = posixpath.join(str(tmp_path), 'index.db')
    feed = posixpath.join(str(tmp_path), 'feed')
    result = subprocess.run(
        _command(db, feed, '3', '2'),
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    assert result.returncode == 0, result.stderr[-2000:]
    assert _restarts(result.stdout) == {
        'collector-1': 0,
        'collector-2': 0,
        'publisher-1': 0,
    }
    facts = _check_invariants(db, feed)
    # Both collectors did part of the work.
    assert sorted(facts['owners']) == ['collector-1', 'collector-2']


def _pid_of(db: str, name: str) -> int | None:
    try:
        connection = sqlite3.connect(db, timeout=5)
        row = connection.execute(
            'SELECT pid FROM processes WHERE name = ? AND heartbeat_at IS NOT NULL',
            (name,),
        ).fetchone()
        connection.close()
    except sqlite3.OperationalError:
        return None
    if row is None:
        return None
    return row[0]


def _kill_when_running(db: str, name: str, deadline: float) -> int:
    while time.monotonic() < deadline:
        pid = _pid_of(db, name)
        if pid is not None:
            try:
                os.kill(pid, signal.SIGKILL)
                return pid
            except ProcessLookupError:
                pass
        time.sleep(0.05)
    raise AssertionError(f'{name} never appeared')


# A collector and then the publisher are killed outright in the middle of a run. The
# supervisor restarts them, and the published series has no gap, no repeat and no value
# that cannot be recomputed.
def test_killing_a_collector_and_the_publisher_loses_nothing(tmp_path):
    db = posixpath.join(str(tmp_path), 'index.db')
    feed = posixpath.join(str(tmp_path), 'feed')
    process = subprocess.Popen(
        _command(db, feed, '5', '2'),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    started = time.monotonic()
    try:
        time.sleep(6)
        first = _kill_when_running(db, 'collector-1', started + 20)
        time.sleep(5)
        second = _kill_when_running(db, 'publisher-1', started + 30)
        assert first != second
        output, errors = process.communicate(timeout=120)
    finally:
        if process.poll() is None:
            process.kill()
    assert process.returncode == 0, errors[-2000:]
    restarts = _restarts(output)
    assert restarts['collector-1'] >= 1
    assert restarts['publisher-1'] >= 1
    assert restarts['collector-2'] == 0
    facts = _check_invariants(db, feed)
    assert facts['ticks'] >= 15

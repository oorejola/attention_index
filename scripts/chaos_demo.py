import argparse
import os
import posixpath
import signal
import subprocess
import sys
import time

from attention_index import app
from attention_index.config import load_config
from attention_index.coordination import open_clock
from attention_index.status import format_status
from attention_index.store import Store
from attention_index.util.logging import initialize_logging

# Runs the pipeline as separate processes on an accelerated clock, kills a collector and
# then the publisher while it runs, and shows that nothing was lost:
#
#     uv run python3 -m scripts.chaos_demo
#
# The waits below are real seconds between the demo's own steps, not pipeline time.


def _parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description='Kill processes mid-run and check')
    parser.add_argument('--dir', default='out/chaos', help='Database and feed directory')
    parser.add_argument('--hours', type=float, default=6.0, help='Clock hours to run')
    parser.add_argument('--speed', type=float, default=600.0)
    return parser.parse_args(argv[1:])


def _kill(db: str, name: str):
    store = Store(db)
    row = store.conn.execute(
        'SELECT pid FROM processes WHERE name = ? AND heartbeat_at IS NOT NULL', (name,)
    ).fetchone()
    store.close()
    try:
        os.kill(row[0], signal.SIGKILL)
        print(f'--- killed {name} (pid {row[0]}) with SIGKILL')
    except (TypeError, ProcessLookupError):
        print(f'--- {name} is not running, nothing to kill')


def _main(args: argparse.Namespace) -> int:
    os.makedirs(args.dir, exist_ok=True)
    db = posixpath.join(args.dir, 'index.db')
    feed = posixpath.join(args.dir, 'feed')
    command = [
        sys.executable,
        '-m',
        'attention_index.cli',
        '--db',
        db,
        'up',
        '--fresh',
        '--speed',
        str(args.speed),
        '--hours',
        str(args.hours),
        '--collectors',
        '2',
        '--feed',
        feed,
    ]
    print('--- starting two collectors and a publisher')
    process = subprocess.Popen(command, stderr=subprocess.DEVNULL)
    try:
        time.sleep(8)
        _kill(db, 'collector-1')
        time.sleep(6)
        _kill(db, 'publisher-1')
        time.sleep(6)
        store = Store(db)
        print('--- status while running')
        print(format_status(store, open_clock(store)))
        store.close()
        print('--- waiting for the run to finish')
        code = process.wait()
    finally:
        if process.poll() is None:
            process.terminate()

    store = Store(db)
    print('--- replay of every published value')
    mismatches = 0
    for result in app.verify(store, load_config('config')):
        mismatches += result.replay_mismatches + result.snapshot_mismatches
        print(
            f'run {result.run_id}: {result.values_checked} values, '
            f'{result.replay_mismatches} replay mismatches, '
            f'{result.snapshot_mismatches} snapshot mismatches'
        )
    ticks = store.conn.execute(
        'SELECT COUNT(DISTINCT tick_at), MIN(tick_at), MAX(tick_at), COUNT(*) '
        'FROM index_values'
    ).fetchone()
    artists = len(load_config('config').artists)
    expected = 0
    if ticks[0]:
        span = store.conn.execute(
            'SELECT (julianday(MAX(tick_at)) - julianday(MIN(tick_at))) * 96 '
            'FROM index_values'
        ).fetchone()[0]
        expected = round(span) + 1
    print(f'--- ticks published: {ticks[0]} from {ticks[1]} to {ticks[2]}')
    print(f'--- ticks expected on a 15-minute grid over that span: {expected}')
    store.close()
    complete = ticks[0] == expected and ticks[3] == expected * artists
    if code != 0 or mismatches != 0 or not complete:
        print('--- FAILED')
        return 1
    print('--- nothing lost, nothing repeated, every value recomputed exactly')
    return 0


if __name__ == '__main__':
    initialize_logging()
    args0 = _parse_args(sys.argv)
    sys.exit(_main(args0))

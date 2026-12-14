import argparse
import datetime
import math
import os
import posixpath
import sys

import matplotlib

matplotlib.use('Agg')
import matplotlib.dates as mdates
import matplotlib.pyplot as plt

from attention_index.store import Store
from attention_index.util.logging import initialize_logging
from attention_index.util.timeutil import from_iso, to_iso

_BLUE = '#257de0'
_ORANGE = '#f47230'
_INK = '#191919'
_INK_SECONDARY = '#666666'
_GRID = '#e7e7e7'
_AXIS = '#c2c2c2'
_BAND_CARRIED = '#f2a600'
_BAND_HALTED = '#dc3c3d'

_WEIGHTS = {'youtube_views': 0.5, 'reddit_posts': 0.3, 'spotify_followers': 0.2}


def _parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog='python -m scripts.make_charts')
    parser.add_argument('--db', default='out/index.db')
    parser.add_argument('--out', default='docs')
    parser.add_argument('--artist', default='charli_xcx')
    return parser.parse_args(argv[1:])


def _run_id(store: Store, mode: str, formula_id: str) -> int:
    row = store.conn.execute(
        'SELECT run_id FROM runs WHERE mode = ? AND formula_id = ? ORDER BY run_id '
        'LIMIT 1',
        (mode, formula_id),
    ).fetchone()
    if row is None:
        raise SystemExit(
            f'no {mode} run for {formula_id} in the database. Run first:\n'
            '  uv run index run --fresh --days 7 --faults config/faults_demo.yaml '
            '--shadow baseline_ema_v1'
        )
    return row[0]


def _series(store: Store, run_id: int, artist: str, start: str, end: str) -> list:
    return store.conn.execute(
        'SELECT value_id, tick_at, value, status FROM index_values '
        'WHERE run_id = ? AND artist = ? AND tick_at >= ? AND tick_at <= ? AND '
        'revision = 0 '
        'ORDER BY tick_at',
        (run_id, artist, start, end),
    ).fetchall()


# What a pipeline with no failure handling would publish: the most recent Reddit
# collection result is used as it is, and a failed collection counts as zero posts.
def _naive_value(store: Store, value_id: int, artist: str, tick_at: str) -> float | None:
    inputs = {}
    rows = store.conn.execute(
        'SELECT metric, value FROM index_inputs WHERE value_id = ?', (value_id,)
    ).fetchall()
    for metric, value in rows:
        inputs[metric] = value
    latest = store.conn.execute(
        "SELECT value FROM observations WHERE artist = ? AND metric = 'reddit_posts' "
        'AND available_at < ? ORDER BY window_end DESC, obs_id DESC LIMIT 1',
        (artist, tick_at),
    ).fetchone()
    if latest is None:
        return None
    reddit = latest[0]
    if reddit is None:
        reddit = 0.0
    inputs['reddit_posts'] = reddit
    total = 0.0
    for metric, weight in _WEIGHTS.items():
        if metric not in inputs:
            return None
        total += weight * math.log(1.0 + inputs[metric])
    return 100.0 * total


def _style(axis, title: str, subtitle: str):
    axis.set_title(title, loc='left', fontsize=13, color=_INK, fontweight='bold', pad=26)
    axis.text(
        0.0, 1.04, subtitle, transform=axis.transAxes, fontsize=9.5, color=_INK_SECONDARY
    )
    for side in ('top', 'right', 'left'):
        axis.spines[side].set_visible(False)
    axis.spines['bottom'].set_color(_AXIS)
    axis.grid(axis='y', color=_GRID, linewidth=0.8)
    axis.set_axisbelow(True)
    axis.tick_params(colors=_INK_SECONDARY, labelsize=9, length=0)
    axis.set_ylabel('Index value', fontsize=9.5, color=_INK_SECONDARY)


def _status_spans(times: list, statuses: list, wanted: str) -> list:
    spans = []
    begin = None
    previous = None
    for moment, status in zip(times, statuses):
        if status == wanted and begin is None:
            begin = moment
        if status != wanted and begin is not None:
            spans.append((begin, moment))
            begin = None
        previous = moment
    if begin is not None:
        spans.append((begin, previous))
    return spans


def _outage_chart(store: Store, artist: str, path: str):
    run_id = _run_id(store, 'LIVE', 'baseline_v1')
    rows = _series(store, run_id, artist, '2026-12-02T07:00:00Z', '2026-12-02T15:00:00Z')
    times = []
    guarded = []
    naive = []
    statuses = []
    for value_id, tick_at, value, status in rows:
        times.append(from_iso(tick_at))
        statuses.append(status)
        if value is None:
            guarded.append(float('nan'))
        else:
            guarded.append(value)
        naive_value = _naive_value(store, value_id, artist, tick_at)
        if naive_value is None:
            naive.append(float('nan'))
        else:
            naive.append(naive_value)

    figure, axis = plt.subplots(figsize=(10, 4.6), dpi=160)
    for begin, finish in _status_spans(times, statuses, 'CARRIED'):
        axis.axvspan(begin, finish, color=_BAND_CARRIED, alpha=0.14, linewidth=0)
    for begin, finish in _status_spans(times, statuses, 'HALTED'):
        axis.axvspan(begin, finish, color=_BAND_HALTED, alpha=0.10, linewidth=0)
    axis.plot(
        times,
        naive,
        color=_ORANGE,
        linewidth=2,
        label='Naive: failed collection stored as 0',
    )
    axis.plot(
        times,
        guarded,
        color=_BLUE,
        linewidth=2,
        label='This pipeline: carried, then halted',
    )

    carried = _status_spans(times, statuses, 'CARRIED')
    halted = _status_spans(times, statuses, 'HALTED')
    top = axis.get_ylim()[1]
    if carried:
        axis.text(
            carried[0][0],
            top,
            ' carried\n (flagged)',
            fontsize=8.5,
            color=_INK_SECONDARY,
            va='top',
        )
    if halted:
        axis.text(
            halted[0][0],
            top,
            ' halted: no value published',
            fontsize=8.5,
            color=_INK_SECONDARY,
            va='top',
        )
    _style(
        axis,
        'A 2.5-hour Reddit outage: wrong numbers versus no numbers',
        f'{artist}, 2 Dec 2026 (UTC), 15-minute ticks. Synthetic data with an injected '
        'outage from 09:50 to 12:20.',
    )
    axis.xaxis.set_major_formatter(mdates.DateFormatter('%H:%M'))
    axis.legend(loc='lower left', frameon=False, fontsize=9, labelcolor=_INK)
    figure.tight_layout()
    figure.savefig(path, facecolor='white')
    plt.close(figure)


def _formula_chart(store: Store, artist: str, path: str):
    baseline = _run_id(store, 'LIVE', 'baseline_v1')
    smoothed = _run_id(store, 'SHADOW', 'baseline_ema_v1')
    start = '2026-12-03T12:00:00Z'
    end = '2026-12-07T00:00:00Z'
    figure, axis = plt.subplots(figsize=(10, 4.6), dpi=160)
    labels = (
        (baseline, _BLUE, 'baseline_v1'),
        (smoothed, _ORANGE, 'baseline_ema_v1: 12-hour half-life'),
    )
    for run_id, color, label in labels:
        times = []
        values = []
        for _, tick_at, value, _ in _series(store, run_id, artist, start, end):
            times.append(from_iso(tick_at))
            if value is None:
                values.append(float('nan'))
            else:
                values.append(value)
        axis.plot(times, values, color=color, linewidth=2, label=label)

    jump = from_iso('2026-12-04T14:00:00Z')
    finish = jump + datetime.timedelta(hours=18)
    axis.axvspan(jump, finish, color=_AXIS, alpha=0.22, linewidth=0)
    axis.text(
        jump,
        axis.get_ylim()[1],
        ' breakout: activity x4 for 18 hours',
        fontsize=8.5,
        color=_INK_SECONDARY,
        va='top',
    )
    _style(
        axis,
        'Two formula versions on identical inputs',
        f'{artist}, {to_iso(from_iso(start))[:10]} to {end[:10]} (UTC). Synthetic data. '
        'The shadow formula sees the same snapshots as the live one.',
    )
    axis.xaxis.set_major_formatter(mdates.DateFormatter('%d %b\n%H:%M'))
    axis.legend(
        loc='upper left',
        bbox_to_anchor=(0.0, 0.9),
        frameon=False,
        fontsize=9,
        labelcolor=_INK,
    )
    figure.tight_layout()
    figure.savefig(path, facecolor='white')
    plt.close(figure)


def _main(args: argparse.Namespace) -> int:
    os.makedirs(args.out, exist_ok=True)
    store = Store(args.db)
    outage_path = posixpath.join(args.out, 'outage.png')
    formula_path = posixpath.join(args.out, 'formulas.png')
    _outage_chart(store, args.artist, outage_path)
    _formula_chart(store, args.artist, formula_path)
    store.close()
    print(f'wrote {outage_path}')
    print(f'wrote {formula_path}')
    return 0


if __name__ == '__main__':
    initialize_logging()
    args0 = _parse_args(sys.argv)
    sys.exit(_main(args0))

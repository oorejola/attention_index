import argparse
import os
import posixpath
import sys

import matplotlib

matplotlib.use('Agg')
import matplotlib.dates as mdates
import matplotlib.pyplot as plt

from attention_index.config import load_config
from attention_index.store import Store
from attention_index.util.logging import initialize_logging
from attention_index.util.timeutil import from_iso

# Draws one real-data run: a panel per artist with the official tick, the one-minute
# indicative value between ticks, and the shadow formula.
#
#     uv run python3 -m scripts.make_live_chart --db out/real_24h.db

_BLUE = '#257de0'
_BLUE_LIGHT = '#9cc4f2'
_ORANGE = '#f47230'
_INK = '#191919'
_INK_SECONDARY = '#666666'
_GRID = '#e7e7e7'
_AXIS = '#c2c2c2'
_BAND_CARRIED = '#f2a600'
_BAND_HALTED = '#dc3c3d'


def _parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description='Chart a real-data run')
    parser.add_argument('--db', required=True)
    parser.add_argument('--out', default='docs/live.png')
    parser.add_argument('--config', default='config/live')
    return parser.parse_args(argv[1:])


def _run_id(store: Store, mode: str) -> int | None:
    row = store.conn.execute(
        'SELECT run_id FROM runs WHERE mode = ? ORDER BY run_id LIMIT 1', (mode,)
    ).fetchone()
    if row is None:
        return None
    return row[0]


def _series(store: Store, run_id: int | None, artist: str) -> tuple[list, list, list]:
    times = []
    values = []
    statuses = []
    if run_id is None:
        return times, values, statuses
    rows = store.conn.execute(
        'SELECT tick_at, value, status FROM index_values WHERE run_id = ? '
        'AND artist = ? AND revision = 0 ORDER BY tick_at',
        (run_id, artist),
    ).fetchall()
    for tick_at, value, status in rows:
        times.append(from_iso(tick_at))
        if value is None:
            value = float('nan')
        values.append(value)
        statuses.append(status)
    return times, values, statuses


def _shade(axis, times: list, statuses: list, wanted: str, color: str):
    begin = None
    for index, status in enumerate(statuses):
        if status == wanted and begin is None:
            begin = times[index]
        if status != wanted and begin is not None:
            axis.axvspan(begin, times[index], color=color, alpha=0.16, linewidth=0)
            begin = None
    if begin is not None:
        axis.axvspan(begin, times[-1], color=color, alpha=0.16, linewidth=0)


def _panel(axis, store: Store, artist: str, name: str, runs: dict):
    fast_times, fast_values, _ = _series(store, runs['INDICATIVE'], artist)
    times, values, statuses = _series(store, runs['LIVE'], artist)
    slow_times, slow_values, _ = _series(store, runs['SHADOW'], artist)
    if fast_times:
        axis.plot(
            fast_times,
            fast_values,
            color=_BLUE_LIGHT,
            linewidth=1.2,
            drawstyle='steps-post',
            label='Indicative value, every minute',
        )
    axis.plot(
        times,
        values,
        color=_BLUE,
        linewidth=2,
        drawstyle='steps-post',
        label='Official tick, every 15 minutes',
    )
    if slow_times:
        axis.plot(
            slow_times,
            slow_values,
            color=_ORANGE,
            linewidth=2,
            label='Shadow formula: 2-hour half-life',
        )
    _shade(axis, times, statuses, 'CARRIED', _BAND_CARRIED)
    _shade(axis, times, statuses, 'HALTED', _BAND_HALTED)
    axis.text(
        0.0,
        1.03,
        name,
        transform=axis.transAxes,
        fontsize=10,
        color=_INK,
        fontweight='bold',
    )
    for side in ('top', 'right', 'left'):
        axis.spines[side].set_visible(False)
    axis.spines['bottom'].set_color(_AXIS)
    axis.grid(axis='y', color=_GRID, linewidth=0.8)
    axis.set_axisbelow(True)
    axis.tick_params(colors=_INK_SECONDARY, labelsize=9, length=0)
    axis.ticklabel_format(axis='y', useOffset=False)


def _main(args: argparse.Namespace) -> int:
    names = {}
    for artist in load_config(args.config).artists:
        names[artist.artist_id] = artist.name
    store = Store(args.db)
    runs = {}
    for mode in ('LIVE', 'INDICATIVE', 'SHADOW'):
        runs[mode] = _run_id(store, mode)
    artists = store.conn.execute(
        'SELECT artist, MAX(value) FROM index_values WHERE run_id = ? GROUP BY artist '
        'ORDER BY 2 DESC',
        (runs['LIVE'],),
    ).fetchall()
    span = store.conn.execute(
        'SELECT MIN(tick_at), MAX(tick_at) FROM index_values WHERE run_id = ?',
        (runs['LIVE'],),
    ).fetchone()

    figure, axes = plt.subplots(
        len(artists), 1, figsize=(10, 2.3 * len(artists) + 1.2), dpi=160, sharex=True
    )
    for index, row in enumerate(artists):
        _panel(axes[index], store, row[0], names.get(row[0], row[0]), runs)
    store.close()

    begin = span[0][:16].replace('T', ' ')
    end = span[1][:16].replace('T', ' ')
    figure.suptitle(
        'One real-data run: official, indicative and shadow values',
        x=0.065,
        ha='left',
        fontsize=13,
        color=_INK,
        fontweight='bold',
    )
    figure.text(
        0.065,
        0.925,
        f'Real data from YouTube, Bluesky, Deezer and Wikipedia, {begin} to {end} UTC. '
        'Each panel has its own scale.',
        fontsize=9.5,
        color=_INK_SECONDARY,
    )
    axes[-1].xaxis.set_major_formatter(mdates.DateFormatter('%H:%M'))
    axes[0].legend(
        loc='lower right',
        bbox_to_anchor=(1.0, 1.0),
        ncols=3,
        frameon=False,
        fontsize=8.5,
        labelcolor=_INK,
    )
    figure.tight_layout(rect=(0.03, 0, 1, 0.92))
    os.makedirs(posixpath.dirname(args.out), exist_ok=True)
    figure.savefig(args.out, facecolor='white')
    plt.close(figure)
    print(f'wrote {args.out}')
    return 0


if __name__ == '__main__':
    initialize_logging()
    args0 = _parse_args(sys.argv)
    sys.exit(_main(args0))

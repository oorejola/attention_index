import argparse
import bisect
import datetime
import os
import posixpath
import sys

import matplotlib

matplotlib.use('Agg')
import matplotlib.dates as mdates
import matplotlib.pyplot as plt
from matplotlib.animation import FuncAnimation, PillowWriter
from matplotlib.patches import Rectangle

from attention_index.config import load_config
from attention_index.store import Store
from attention_index.util.logging import initialize_logging
from scripts import make_live_chart as chart

# Replays one real-data run as an animation: the one-minute indicative value draws the
# line, the official tick steps every 15 minutes, and while a tick is carried the dot
# turns amber and the span is shaded.
#
#     uv run python3 -m scripts.make_live_gif --db out/real_24h.db
#
# With --formula it animates another formula's run over the same day (a shadow run or a
# backtest), with the live formula as a thin reference line:
#
#     uv run python3 -m scripts.make_live_gif --db out/real_24h_bt.db \
#         --formula live_clip_v1

_AMBER = '#d98f00'
_HOLD_SECONDS = 3


def _parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description='Animate a real-data run')
    parser.add_argument('--db', required=True)
    parser.add_argument('--out')
    parser.add_argument('--formula', help='Animate the latest run of this formula')
    parser.add_argument(
        '--no-reference',
        action='store_true',
        help='With --formula, leave out the live formula (use when the scales differ)',
    )
    parser.add_argument('--config', default='config/live')
    parser.add_argument('--step-minutes', type=int, default=5)
    parser.add_argument('--fps', type=int, default=20)
    return parser.parse_args(argv[1:])


class _Panel:
    def __init__(self, axis, name, fast: tuple, official: tuple, color: str, stepped):
        # fast is the thin line behind: one-minute values, or the live formula's ticks.
        self._fast_times, self._fast_values, _ = fast
        self._times, self._values, self._statuses = official
        self._color = color
        self._fast_line = axis.plot([], [], color=chart._BLUE_LIGHT, linewidth=1.2)[0]
        if stepped:
            self._fast_line.set_drawstyle('steps-post')
        self._line = axis.plot([], [], color=color, linewidth=2, drawstyle='steps-post')[
            0
        ]
        self._dot = axis.plot([], [], marker='o', markersize=7, color=color)[0]
        self._label = axis.text(
            0, 0, '', fontsize=10, color=chart._INK, fontweight='bold', va='center'
        )
        self._bands = []
        for begin, end in _carried_spans(self._times, self._statuses):
            # x in data units, y across the whole panel.
            band = Rectangle(
                (mdates.date2num(begin), 0),
                0,
                1,
                transform=axis.get_xaxis_transform(),
                color=chart._BAND_CARRIED,
                alpha=0.22,
                linewidth=0,
                zorder=0,
            )
            axis.add_patch(band)
            self._bands.append((begin, end, band))
        low = min(self._fast_values + self._values)
        high = max(self._fast_values + self._values)
        margin = (high - low) * 0.12
        axis.set_ylim(low - margin, high + margin)
        axis.text(
            0.0,
            1.04,
            name,
            transform=axis.transAxes,
            fontsize=10.5,
            color=chart._INK,
            fontweight='bold',
        )
        for side in ('top', 'right', 'left'):
            axis.spines[side].set_visible(False)
        axis.spines['bottom'].set_color(chart._AXIS)
        axis.grid(axis='y', color=chart._GRID, linewidth=0.8)
        axis.set_axisbelow(True)
        axis.tick_params(colors=chart._INK_SECONDARY, labelsize=9, length=0)
        axis.ticklabel_format(axis='y', useOffset=False)

    @property
    def artists(self) -> list:
        found = [self._fast_line, self._line, self._dot, self._label]
        for _, _, band in self._bands:
            found.append(band)
        return found

    def draw(self, now: datetime.datetime):
        fast_count = bisect.bisect_right(self._fast_times, now)
        count = bisect.bisect_right(self._times, now)
        self._fast_line.set_data(
            self._fast_times[:fast_count], self._fast_values[:fast_count]
        )
        # The official value holds until the next tick, so the step runs up to now.
        self._line.set_data(
            self._times[:count] + [now], self._values[:count] + [self._values[count - 1]]
        )
        for begin, end, band in self._bands:
            # Each band grows with the clock until its span is over.
            reached = max(begin, min(now, end))
            band.set_width(mdates.date2num(reached) - mdates.date2num(begin))
        color = self._color
        text = f'  {self._values[count - 1]:,.1f}'
        if self._statuses[count - 1] == 'CARRIED':
            color = _AMBER
            text += '  carried'
        self._dot.set_data([now], [self._values[count - 1]])
        self._dot.set_color(color)
        self._label.set_position((mdates.date2num(now), self._values[count - 1]))
        self._label.set_text(text)


def _carried_spans(times: list, statuses: list) -> list:
    spans = []
    begin = None
    for index, status in enumerate(statuses):
        if status == 'CARRIED' and begin is None:
            begin = times[index]
        if status != 'CARRIED' and begin is not None:
            spans.append((begin, times[index]))
            begin = None
    if begin is not None:
        spans.append((begin, times[-1]))
    return spans


def _frame_times(begin, end, step_minutes: int, fps: int) -> list:
    times = []
    now = begin
    while now < end:
        times.append(now)
        now += datetime.timedelta(minutes=step_minutes)
    for _ in range(_HOLD_SECONDS * fps):
        times.append(end)
    return times


def _formula_run(store: Store, formula_id: str) -> int | None:
    row = store.conn.execute(
        "SELECT run_id FROM runs WHERE formula_id = ? AND mode != 'INDICATIVE' "
        'ORDER BY run_id DESC LIMIT 1',
        (formula_id,),
    ).fetchone()
    if row is None:
        return None
    return row[0]


def _formula_of(store: Store, run_id: int) -> str:
    row = store.conn.execute(
        'SELECT formula_id FROM runs WHERE run_id = ?', (run_id,)
    ).fetchone()
    return row[0]


def _main(args: argparse.Namespace) -> int:
    names = {}
    for artist in load_config(args.config).artists:
        names[artist.artist_id] = artist.name
    store = Store(args.db)
    live = chart._run_id(store, 'LIVE')
    shown = live
    behind = chart._run_id(store, 'INDICATIVE')
    color = chart._BLUE
    stepped = False
    title = 'Attention index on real data, one day'
    legend = 'Official value every 15 min. Thin line: every minute. Amber: carried.'
    out = args.out
    if out is None:
        out = 'docs/live.gif'
    if args.formula is not None:
        shown = _formula_run(store, args.formula)
        if shown is None:
            print(f'no run of {args.formula} in {args.db}')
            return 1
        color = chart._ORANGE
        title = f'Formula {args.formula} on real data, one day'
        legend = 'One value every 15 min. Amber: carried.'
        behind = None
        if not args.no_reference:
            behind = live
            stepped = True
            legend += f' Thin line: the live formula, {_formula_of(store, live)}.'
        if args.out is None:
            out = posixpath.join('out', 'gifs', args.formula + '.gif')
    artists = store.conn.execute(
        'SELECT artist, MAX(value) FROM index_values WHERE run_id = ? GROUP BY artist '
        'ORDER BY 2 DESC',
        (live,),
    ).fetchall()

    figure, axes = plt.subplots(
        len(artists), 1, figsize=(9, 2.1 * len(artists) + 1.1), dpi=80, sharex=True
    )
    panels = []
    begin = None
    end = None
    for index, row in enumerate(artists):
        official = chart._series(store, shown, row[0])
        fast = chart._series(store, behind, row[0])
        name = names.get(row[0], row[0])
        panels.append(_Panel(axes[index], name, fast, official, color, stepped))
        begin = official[0][0]
        end = official[0][-1]
    store.close()

    # Room on the right for the value label beside the dot.
    axes[-1].set_xlim(begin, end + (end - begin) * 0.13)
    axes[-1].xaxis.set_major_formatter(mdates.DateFormatter('%H:%M'))
    figure.suptitle(
        title,
        x=0.07,
        ha='left',
        fontsize=13,
        color=chart._INK,
        fontweight='bold',
    )
    clock = figure.text(0.07, 0.915, '', fontsize=10, color=chart._INK_SECONDARY)
    figure.tight_layout(rect=(0.03, 0, 1, 0.91))

    def update(now: datetime.datetime) -> list:
        changed = [clock]
        clock.set_text(now.strftime('%d %b %Y %H:%M UTC') + '   ' + legend)
        for panel in panels:
            panel.draw(now)
            changed.extend(panel.artists)
        return changed

    frames = _frame_times(begin, end, args.step_minutes, args.fps)
    animation = FuncAnimation(figure, update, frames=frames, blit=False)
    os.makedirs(posixpath.dirname(out), exist_ok=True)
    animation.save(out, writer=PillowWriter(fps=args.fps))
    plt.close(figure)
    print(f'wrote {out} ({len(frames)} frames)')
    return 0


if __name__ == '__main__':
    initialize_logging()
    args0 = _parse_args(sys.argv)
    sys.exit(_main(args0))

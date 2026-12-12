import datetime
import sqlite3

from attention_index.alerts import Alerts
from attention_index.config import Config
from attention_index.destination import Destination, read_tick
from attention_index.engine import (
    REVISION_FLAG,
    compute_tick,
    previous_state,
    previous_value_id,
)
from attention_index.interfaces import FormulaFunction, FormulaSpec
from attention_index.models import IndexTick, RunMode, TickStatus
from attention_index.runtime import Clock
from attention_index.store import Store
from attention_index.util.timeutil import UTC, to_iso


# Publish ticks in [start, end), aligned to the UTC epoch (:00, :15, :30, :45 for 900s).
def tick_times(
    start: datetime.datetime, end: datetime.datetime, interval_seconds: int
) -> list[datetime.datetime]:
    if interval_seconds <= 0:
        raise ValueError('interval_seconds must be positive')
    start_delta = start - datetime.datetime(1970, 1, 1, tzinfo=UTC)
    # Integer arithmetic only, so a sub-second start never rounds onto a boundary.
    whole_seconds = start_delta.days * 86400 + start_delta.seconds
    epoch = whole_seconds - whole_seconds % interval_seconds
    if epoch < whole_seconds or start_delta.microseconds > 0:
        epoch += interval_seconds
    result = []
    current = datetime.datetime.fromtimestamp(epoch, tz=UTC)
    step = datetime.timedelta(seconds=interval_seconds)
    while current < end:
        result.append(current)
        current += step
    return result


class Publisher:
    # destinations[0] is the system of record (a SqliteDestination). The rest are feeds
    # derived from it.
    def __init__(
        self,
        store: Store,
        config: Config,
        clock: Clock,
        destinations: list[Destination],
        alerts: Alerts,
        feed_mode: RunMode = RunMode.LIVE,
    ):
        if not destinations:
            raise ValueError('at least the database destination is required')
        self._store = store
        self._config = config
        self._clock = clock
        self._database = destinations[0]
        self._feeds = list(destinations[1:])
        self._alerts = alerts
        # The kind of run this publisher's feeds carry. The official feed carries LIVE
        # runs; the fast feed carries INDICATIVE runs.
        self._feed_mode = feed_mode
        # run_id -> (spec, function) last used in this process. Lets revise find the
        # formula of a run without being told again.
        self._formulas = {}

    def publish_tick(
        self,
        run_id: int,
        spec: FormulaSpec,
        function: FormulaFunction,
        tick_at: datetime.datetime,
    ) -> list[IndexTick]:
        return self.run_ticks(run_id, spec, function, [tick_at])

    # The one code path for live publishing, shadow runs and backtests. Ticks must be in
    # time order, because each tick takes its state from the previous stored one.
    #
    # write_feeds=False (shadow, backtest) stores the values but keeps them out of the
    # feeds and raises no alerts.
    def run_ticks(
        self,
        run_id: int,
        spec: FormulaSpec,
        function: FormulaFunction,
        ticks: list[datetime.datetime],
        write_feeds: bool = True,
    ) -> list[IndexTick]:
        self._formulas[run_id] = (spec, function)
        result = []
        previous = None
        for tick_at in ticks:
            if previous is not None and tick_at <= previous:
                raise ValueError('ticks must be strictly increasing')
            previous = tick_at
            for artist in self._config.artists:
                result.append(
                    self._publish_one(
                        run_id, spec, function, artist.artist_id, tick_at, write_feeds
                    )
                )
            if write_feeds:
                # Every live run, not only this one: a value that was committed just
                # before a crash may belong to the run of a formula that has since been
                # replaced, and it must still reach the feed, in value_id order.
                self.catch_up()
        return result

    def _publish_one(
        self,
        run_id: int,
        spec: FormulaSpec,
        function: FormulaFunction,
        artist: str,
        tick_at: datetime.datetime,
        live: bool,
    ) -> IndexTick:
        existing = self._store.conn.execute(
            'SELECT value_id FROM index_values '
            'WHERE run_id = ? AND artist = ? AND tick_at = ? AND revision = 0',
            (run_id, artist, to_iso(tick_at)),
        ).fetchone()
        if existing is not None:
            return read_tick(self._store, existing[0])

        prev_state = previous_state(self._store, run_id, artist, tick_at)
        tick = compute_tick(
            self._store,
            self._config,
            spec,
            function,
            run_id,
            artist,
            tick_at,
            prev_state,
            self._clock.now,
        )
        # The commit point. Everything after this line can be redone from the database.
        try:
            written = self._database.write(tick)
        except sqlite3.IntegrityError:
            # Another publisher stored this tick between the check above and the write.
            # The database allows one value per run, artist and tick; theirs stands.
            stored = self._store.conn.execute(
                'SELECT value_id FROM index_values '
                'WHERE run_id = ? AND artist = ? AND tick_at = ? AND revision = 0',
                (run_id, artist, to_iso(tick_at)),
            ).fetchone()
            if stored is None:
                raise
            return read_tick(self._store, stored[0])
        if live:
            self._alert_on_change(written)
        # Return the stored form, so a repeated call returns an identical tick.
        return read_tick(self._store, written.value_id)

    def _alert_on_change(self, tick: IndexTick):
        was_halted = False
        previous_id = previous_value_id(
            self._store, tick.run_id, tick.artist, tick.tick_at
        )
        if previous_id is not None:
            was_halted = read_tick(self._store, previous_id).status == TickStatus.HALTED
        is_halted = tick.status == TickStatus.HALTED
        if is_halted and not was_halted:
            self._alerts.send(
                f'index HALTED for {tick.artist} at {to_iso(tick.tick_at)} '
                f'(run {tick.run_id}): {", ".join(tick.flags)}'
            )
        if was_halted and not is_halted:
            self._alerts.send(
                f'index RECOVERED for {tick.artist} at {to_iso(tick.tick_at)} '
                f'(run {tick.run_id}): status {tick.status.value}'
            )

    # Brings every feed up to date from the database: each row above the feed's
    # last_value_id is sent, in value_id order. Feed writes always go through here, so a
    # crash or a failed feed write leaves a gap that the next call fills, never a hole.
    #
    # With a run_id only that run is sent. Without one, every run is sent except those
    # recorded in the runs table as SHADOW or BACKTEST.
    def catch_up(self, run_id: int | None = None) -> int:
        sent = 0
        for feed in self._feeds:
            sql = 'SELECT value_id FROM index_values WHERE value_id > ?'
            params = [feed.last_value_id]
            if run_id is not None:
                sql += ' AND run_id = ?'
                params.append(run_id)
            else:
                sql += ' AND run_id NOT IN (SELECT run_id FROM runs WHERE mode != ?)'
                params.append(self._feed_mode.value)
            sql += ' ORDER BY value_id'
            rows = self._store.conn.execute(sql, params).fetchall()
            for row in rows:
                feed.write(read_tick(self._store, row[0]))
                sent += 1
        return sent

    # A correction. The original row is never changed: the tick is recomputed from the
    # current snapshot at its original tick_at and stored as a new row that points back.
    # spec and function default to the ones this publisher last used for the run; pass
    # them when the correction is a formula fix or after a restart.
    def revise(
        self,
        value_id: int,
        reason: str,
        published_at: datetime.datetime,
        spec: FormulaSpec | None = None,
        function: FormulaFunction | None = None,
        write_feeds: bool = True,
    ) -> IndexTick:
        original = read_tick(self._store, value_id)
        latest = self._store.conn.execute(
            'SELECT MAX(revision) FROM index_values '
            'WHERE run_id = ? AND artist = ? AND tick_at = ?',
            (original.run_id, original.artist, to_iso(original.tick_at)),
        ).fetchone()[0]
        if latest != original.revision:
            raise ValueError(
                f'index value {value_id} is revision {original.revision} but revision '
                f'{latest} exists: revise the latest revision'
            )
        if spec is None or function is None:
            if original.run_id not in self._formulas:
                raise ValueError(
                    f'no formula known for run {original.run_id}: pass spec and function'
                )
            spec, function = self._formulas[original.run_id]

        prev_state = previous_state(
            self._store, original.run_id, original.artist, original.tick_at
        )
        tick = compute_tick(
            self._store,
            self._config,
            spec,
            function,
            original.run_id,
            original.artist,
            original.tick_at,
            prev_state,
            published_at,
        )
        flags = list(tick.flags)
        flags.append(REVISION_FLAG + reason)
        tick = tick._replace(
            revision=original.revision + 1,
            supersedes_value_id=original.value_id,
            flags=tuple(sorted(flags)),
        )
        written = self._database.write(tick)
        if write_feeds:
            self.catch_up(original.run_id)
        return read_tick(self._store, written.value_id)

import datetime
import posixpath

from attention_index import app
from attention_index.alerts import LogAlerts
from attention_index.config import load_config
from attention_index.runtime import Clock
from attention_index.store import Store
from attention_index.util.timeutil import utc

START = utc(2026, 12, 1, 9, 7, 30)


# Stands in for the wall clock: every reading is a fixed step later than the last one,
# so a live run can be driven through hours in milliseconds and is repeatable.
class _SteppingClock(Clock):
    def __init__(self, start: datetime.datetime, step_seconds: int):
        super().__init__(start)
        self._wall = start
        self._step = datetime.timedelta(seconds=step_seconds)

    def wall_time(self) -> datetime.datetime:
        self._wall += self._step
        return self._wall


def _live_rows(store: Store) -> list:
    return store.conn.execute(
        'SELECT v.artist, v.tick_at, v.status, v.value FROM index_values v '
        "JOIN runs r ON r.run_id = v.run_id WHERE r.mode = 'LIVE' ORDER BY "
        'v.tick_at, v.artist'
    ).fetchall()


# The live loop runs the same code as the simulation. Sources here are the synthetic
# ones, so no network is involved; only the clock mode differs.
def test_live_mode_collects_at_start_and_publishes_on_schedule(tmp_path):
    config = load_config('config')
    store = Store(posixpath.join(str(tmp_path), 'live.db'))
    summary = app.run_live(
        store,
        config,
        1.0,
        'baseline_v1',
        LogAlerts(),
        'formulas',
        feed_dir=posixpath.join(str(tmp_path), 'feed'),
        clock=_SteppingClock(START, 5),
        sleep_seconds=0.0,
    )
    rows = _live_rows(store)
    # Ticks at 09:15, 09:30, 09:45 and 10:00 for three artists.
    ticks = []
    for _, tick_at, status, value in rows:
        if tick_at not in ticks:
            ticks.append(tick_at)
        # Every source was collected at start, so even the daily one is present.
        assert status == 'OK'
        assert value is not None
    assert ticks == [
        '2026-12-01T09:15:00Z',
        '2026-12-01T09:30:00Z',
        '2026-12-01T09:45:00Z',
        '2026-12-01T10:00:00Z',
    ]
    assert len(rows) == 12
    assert summary.ticks_published == 12

    for result in app.verify(store, config):
        assert result.replay_mismatches == 0
        assert result.snapshot_mismatches == 0
    store.close()


def test_once_collects_everything_and_publishes_a_single_tick(tmp_path):
    config = load_config('config')
    store = Store(posixpath.join(str(tmp_path), 'live.db'))
    app.run_live(
        store,
        config,
        1.0,
        'baseline_v1',
        LogAlerts(),
        'formulas',
        once=True,
        clock=_SteppingClock(START, 1),
        sleep_seconds=0.0,
    )
    rows = _live_rows(store)
    assert len(rows) == 3
    for _, _, status, value in rows:
        assert status == 'OK'
        assert value is not None
    for result in app.verify(store, config):
        assert result.replay_mismatches == 0
        assert result.snapshot_mismatches == 0
    store.close()


def test_unexpected_adapter_error_fails_one_job_and_not_the_loop(tmp_path, monkeypatch):
    from attention_index.adapters import synthetic

    def broken(self, artist, now, gate):
        raise KeyError('a parser bug')

    monkeypatch.setattr(synthetic.SyntheticReddit, 'fetch', broken)
    config = load_config('config')
    store = Store(posixpath.join(str(tmp_path), 'live.db'))
    alerts = LogAlerts()
    app.run_live(
        store,
        config,
        1.0,
        'baseline_v1',
        alerts,
        'formulas',
        clock=_SteppingClock(START, 5),
        sleep_seconds=0.0,
    )
    # The other sources kept collecting, and the index reported the gap instead of dying.
    usable = store.conn.execute(
        "SELECT source, COUNT(*) FROM observations WHERE status = 'OK' GROUP BY source "
        'ORDER BY source'
    ).fetchall()
    sources = []
    for source, _ in usable:
        sources.append(source)
    assert sources == ['spotify', 'youtube']
    rows = _live_rows(store)
    assert len(rows) == 12
    for _, _, status, value in rows:
        assert status == 'NOT_READY'
        assert value is None
    unexpected = 0
    for text in alerts.sent:
        if 'unexpected KeyError' in text:
            unexpected += 1
    assert unexpected > 0
    store.close()

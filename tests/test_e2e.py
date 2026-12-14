import datetime
import json
import posixpath

import pytest

from attention_index import app, registry
from attention_index.alerts import LogAlerts
from attention_index.config import load_config
from attention_index.faults import load_fault_plan
from attention_index.store import Store
from attention_index.util.timeutil import to_iso, utc

START = utc(2026, 12, 1)
DAY = datetime.timedelta(days=1)
END = START + 2 * DAY
# The demo fault plan takes Reddit down from 09:50 to 12:20 on the second day. The
# window below starts before it and ends after recovery.
OUTAGE_START = utc(2026, 12, 2, 9, 30)
OUTAGE_END = utc(2026, 12, 2, 12, 45)


class _World:
    def __init__(self, directory: str):
        self._config = load_config('config')
        self._store = Store(posixpath.join(directory, 'index.db'))
        self._feed_dir = posixpath.join(directory, 'feed')
        self._alerts = LogAlerts()
        self._summary = app.simulate(
            self._store,
            self._config,
            START,
            END,
            'baseline_v1',
            self._alerts,
            shadow_ids=['baseline_ema_v1'],
            feed_dir=self._feed_dir,
            fault_plan=load_fault_plan('config/faults_demo.yaml'),
        )

    @property
    def config(self):
        return self._config

    @property
    def store(self) -> Store:
        return self._store

    @property
    def summary(self) -> app.SimulationSummary:
        return self._summary

    @property
    def alerts(self) -> LogAlerts:
        return self._alerts

    @property
    def ticks_path(self) -> str:
        return posixpath.join(self._feed_dir, 'ticks.jsonl')

    def rows(self, run_id: int) -> list:
        return self._store.conn.execute(
            'SELECT artist, tick_at, revision, value, status, components_json, '
            'state_json, '
            'flags_json FROM index_values WHERE run_id = ? ORDER BY artist, tick_at, '
            'revision',
            (run_id,),
        ).fetchall()


@pytest.fixture(scope='module')
def world(tmp_path_factory):
    result = _World(str(tmp_path_factory.mktemp('world')))
    yield result
    result.store.close()


def _read(path: str) -> bytes:
    with open(path, 'rb') as handle:
        return handle.read()


def test_two_day_run_publishes_every_tick_for_every_artist(world):
    live = world.summary.live_run_ids[0]
    rows = world.rows(live)
    assert len(rows) == 2 * 96 * 3
    assert world.summary.ticks_published == len(rows)


# Proof test 1: every published value can be recomputed exactly from stored inputs, and
# today's snapshot still selects the inputs that were recorded at the time.
def test_replay_reproduces_every_value(world):
    results = app.verify(world.store, world.config)
    assert len(results) == 2
    for result in results:
        assert result.values_checked == 2 * 96 * 3
        assert result.replay_mismatches == 0
        assert result.snapshot_mismatches == 0


# Proof test 7: a backtest over the same period gives the live values, bit for bit.
def test_backtest_equals_live(world):
    live_run = world.summary.live_run_ids[0]
    shadow_run = world.summary.shadow_run_ids[0]
    backtests = app.backtest(
        world.store,
        world.config,
        ['baseline_v1', 'baseline_ema_v1'],
        START,
        END,
        LogAlerts(),
    )
    assert world.rows(backtests[0]) == world.rows(live_run)
    assert world.rows(backtests[1]) == world.rows(shadow_run)


# Proof test 6: an outage shows up as CARRIED, then HALTED, then recovery. Never as zero.
def test_outage_is_carried_then_halted_and_never_zero(world):
    live = world.summary.live_run_ids[0]
    rows = world.store.conn.execute(
        'SELECT tick_at, status, value, flags_json FROM index_values '
        "WHERE run_id = ? AND artist = 'charli_xcx' AND tick_at >= ? AND tick_at <= ? "
        'ORDER BY tick_at',
        (live, to_iso(OUTAGE_START), to_iso(OUTAGE_END)),
    ).fetchall()
    statuses = []
    for _, status, value, flags in rows:
        if not statuses or statuses[-1] != status:
            statuses.append(status)
        if status == 'HALTED':
            assert value is None
            assert 'HALTED:reddit_posts' in json.loads(flags)
    assert statuses == ['OK', 'CARRIED', 'HALTED', 'OK']

    lowest = world.store.conn.execute(
        'SELECT MIN(value) FROM index_values WHERE run_id = ?', (live,)
    ).fetchone()[0]
    assert lowest > 100

    failed = world.store.conn.execute(
        "SELECT COUNT(*), COUNT(value) FROM observations WHERE status = 'FAILED'"
    ).fetchone()
    assert failed[0] > 0
    assert failed[1] == 0


def test_halt_and_recovery_raise_one_alert_each_per_artist(world):
    halted = 0
    recovered = 0
    for text in world.alerts.sent:
        if 'index HALTED for charli_xcx' in text:
            halted += 1
        if 'index RECOVERED for charli_xcx' in text:
            recovered += 1
    assert halted == 1
    assert recovered == 1


def test_feed_holds_live_values_only_and_in_order(world):
    live = world.summary.live_run_ids[0]
    value_ids = []
    with open(world.ticks_path) as handle:
        for line in handle:
            record = json.loads(line)
            assert record['run_id'] == live
            value_ids.append(record['value_id'])
    assert len(value_ids) == 2 * 96 * 3
    assert value_ids == sorted(value_ids)
    assert len(set(value_ids)) == len(value_ids)


# The whole run is a pure function of config, seed and fault plan.
def test_run_is_byte_for_byte_repeatable(world, tmp_path):
    again = _World(str(tmp_path))
    assert _read(again.ticks_path) == _read(world.ticks_path)
    again.store.close()


def test_jobs_are_never_duplicated(world):
    duplicates = world.store.conn.execute(
        'SELECT COUNT(*) FROM (SELECT 1 FROM jobs GROUP BY source, artist, scheduled_at '
        'HAVING COUNT(*) > 1)'
    ).fetchone()[0]
    assert duplicates == 0
    open_jobs = world.store.conn.execute(
        "SELECT COUNT(*) FROM jobs WHERE status IN ('PENDING', 'LEASED') AND "
        'deadline < ?',
        (to_iso(END),),
    ).fetchone()[0]
    assert open_jobs == 0


def test_promotion_switches_formula_without_touching_history(tmp_path):
    config = load_config('config')
    store = Store(posixpath.join(str(tmp_path), 'index.db'))
    feed_dir = posixpath.join(str(tmp_path), 'feed')
    middle = START + DAY
    switch = middle + datetime.timedelta(hours=6)

    first = app.simulate(
        store, config, START, middle, 'baseline_v1', LogAlerts(), feed_dir=feed_dir
    )
    old_run = first.live_run_ids[0]
    before = store.conn.execute(
        'SELECT * FROM index_values WHERE run_id = ? ORDER BY value_id', (old_run,)
    ).fetchall()

    # A promotion may not reach back into published history.
    with pytest.raises(ValueError):
        app.promote(store, config, 'baseline_ema_v1', START, middle, live=True)

    # Dry run by default.
    dry = app.promote(store, config, 'baseline_ema_v1', switch, middle)
    assert not dry.live
    assert len(app.list_promotions(store)) == 1
    assert sorted(dry.level_jump) == ['bad_bunny', 'cameron_winter', 'charli_xcx']

    app.promote(store, config, 'baseline_ema_v1', switch, middle, live=True)
    second = app.simulate(
        store, config, middle, middle + DAY, 'baseline_v1', LogAlerts(), feed_dir=feed_dir
    )
    assert len(second.live_run_ids) == 2
    new_run = second.live_run_ids[1]

    old_spec = registry.get_spec(store, 'baseline_v1')
    new_spec = registry.get_spec(store, 'baseline_ema_v1')
    rows = store.conn.execute(
        'SELECT v.tick_at, v.formula_id, v.formula_hash, v.run_id FROM index_values v '
        "JOIN runs r ON r.run_id = v.run_id WHERE r.mode = 'LIVE' ORDER BY v.tick_at"
    ).fetchall()
    assert len(rows) == 2 * 96 * 3
    for tick_at, formula_id, formula_hash, run_id in rows:
        if tick_at < to_iso(switch):
            assert (formula_id, formula_hash, run_id) == (
                'baseline_v1', old_spec.formula_hash, old_run
            )  # fmt: skip
        else:
            assert (formula_id, formula_hash, run_id) == (
                'baseline_ema_v1', new_spec.formula_hash, new_run
            )  # fmt: skip

    # Everything published before the promotion is exactly as it was.
    after = store.conn.execute(
        'SELECT * FROM index_values WHERE run_id = ? AND tick_at < ? ORDER BY value_id',
        (old_run, to_iso(middle)),
    ).fetchall()
    assert after == before

    for result in app.verify(store, config):
        assert result.replay_mismatches == 0
        assert result.snapshot_mismatches == 0
    store.close()

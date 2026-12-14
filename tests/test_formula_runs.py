import datetime

import pytest

from attention_index import runs
from attention_index.models import ObsStatus, RunMode, TickStatus
from attention_index.registry import load_spec
from attention_index.store import Store
from attention_index.util.timeutil import to_iso, utc
from tests.helpers import add_observation

T0 = utc(2026, 12, 1, 12, 0)
QUARTER = datetime.timedelta(minutes=15)


def insert_value(
    store, run_id, artist, tick_at, value, status, revision=0, components=None
):
    if components is None:
        components = '{}'
    store.conn.execute(
        'INSERT INTO index_values (run_id, artist, tick_at, revision, formula_id, '
        'formula_hash, value, status, components_json, state_json, flags_json, '
        "published_at) VALUES (?, ?, ?, ?, 'f', 'h', ?, ?, ?, '{}', '[]', ?)",
        (
            run_id,
            artist,
            to_iso(tick_at),
            revision,
            value,
            status,
            components,
            to_iso(T0),
        ),
    )


def test_run_record_round_trips(store):
    spec = load_spec('formulas/baseline_v1.yaml')
    end = T0 + datetime.timedelta(days=1)
    policy = {'carry_forward': True, 'halt_after_seconds': {'reddit': 3600}}
    run_id = runs.create_run(
        store, spec, RunMode.BACKTEST, T0, T0, end, None, policy, 'abc123'
    )
    record = runs.get_run(store, run_id)
    assert record == runs.RunRecord(
        run_id, 'baseline_v1', spec.formula_hash, RunMode.BACKTEST, T0, end, None, None,
        policy, 'abc123', T0, None,
    )  # fmt: skip

    metrics = {'tick_volatility': 1.25, 'published': 96}
    runs.finish_run(store, run_id, metrics, 'fingerprint')
    finished = runs.get_run(store, run_id)
    assert finished.metrics == metrics
    assert finished.data_fingerprint == 'fingerprint'
    assert finished._replace(metrics=None, data_fingerprint=None) == record


def test_run_with_defaults_and_parent(store):
    spec = load_spec('formulas/baseline_v1.yaml')
    live_id = runs.create_run(store, spec, RunMode.LIVE, T0)
    shadow_id = runs.create_run(store, spec, RunMode.SHADOW, T0, parent_run_id=live_id)
    live = runs.get_run(store, live_id)
    assert live.start_at is None
    assert live.end_at is None
    assert live.policy is None
    assert live.git_commit is None
    assert runs.get_run(store, shadow_id).parent_run_id == live_id


def test_missing_run_raises(store):
    with pytest.raises(runs.RunNotFoundError):
        runs.get_run(store, 99)
    with pytest.raises(runs.RunNotFoundError):
        runs.finish_run(store, 99, {}, None)


def test_list_runs_filters(store):
    v1 = load_spec('formulas/baseline_v1.yaml')
    v2 = load_spec('formulas/baseline_weights_v2.yaml')
    first = runs.create_run(store, v1, RunMode.LIVE, T0)
    second = runs.create_run(store, v2, RunMode.SHADOW, T0)
    third = runs.create_run(store, v2, RunMode.BACKTEST, T0)

    def ids(records):
        result = []
        for record in records:
            result.append(record.run_id)
        return result

    assert ids(runs.list_runs(store)) == [first, second, third]
    assert ids(runs.list_runs(store, formula_id='baseline_weights_v2')) == [second, third]
    assert ids(runs.list_runs(store, mode=RunMode.SHADOW)) == [second]
    assert ids(runs.list_runs(store, 'baseline_v1', RunMode.BACKTEST)) == []


def _fill(store, order):
    rows = [
        ('a', 'reddit_posts', 5, T0 - 4 * QUARTER),
        ('a', 'reddit_posts', 7, T0 + QUARTER),
        ('a', 'youtube_views', 1000, T0 + QUARTER),
        ('b', 'reddit_posts', 9, T0 + 2 * QUARTER),
    ]
    for index in order:
        add_observation(store, *rows[index])


def test_data_fingerprint_is_stable_and_independent_of_insert_order(store):
    end = T0 + datetime.timedelta(hours=2)
    _fill(store, (0, 1, 2, 3))
    first = runs.data_fingerprint(store, T0, end)
    assert first == runs.data_fingerprint(store, T0, end)
    assert len(first) == 64

    other = Store(':memory:')
    _fill(other, (3, 1, 0, 2))
    assert runs.data_fingerprint(other, T0, end) == first
    other.close()


def test_data_fingerprint_changes_with_data_a_run_could_have_used(store):
    end = T0 + datetime.timedelta(hours=2)
    _fill(store, (0, 1, 2, 3))
    fingerprint = runs.data_fingerprint(store, T0, end)

    # After the range: no tick up to `end` can see it.
    add_observation(store, 'a', 'reddit_posts', 11, end + QUARTER)
    assert runs.data_fingerprint(store, T0, end) == fingerprint
    # Available exactly at `end`: the as-of rule excludes it (available_at < T).
    add_observation(
        store, 'a', 'reddit_posts', 12, end - QUARTER, available_in_seconds=900
    )
    assert runs.data_fingerprint(store, T0, end) == fingerprint
    # A failed collection is never an input.
    add_observation(
        store, 'a', 'reddit_posts', None, T0 + QUARTER, status=ObsStatus.FAILED
    )
    assert runs.data_fingerprint(store, T0, end) == fingerprint
    # Older than the row already selected at the start: can never be selected.
    add_observation(store, 'a', 'reddit_posts', 4, T0 - 8 * QUARTER)
    assert runs.data_fingerprint(store, T0, end) == fingerprint

    # Inside the range.
    add_observation(store, 'a', 'reddit_posts', 13, T0 + 3 * QUARTER)
    inside = runs.data_fingerprint(store, T0, end)
    assert inside != fingerprint
    # Measured before the range but arriving inside it.
    add_observation(
        store, 'a', 'reddit_posts', 6, T0 - QUARTER, available_in_seconds=3600
    )
    late = runs.data_fingerprint(store, T0, end)
    assert late != inside
    # A different carried-in row at the start.
    add_observation(store, 'b', 'reddit_posts', 8, T0 - QUARTER)
    assert runs.data_fingerprint(store, T0, end) != late


def test_data_fingerprint_includes_the_row_carried_into_the_range(store):
    end = T0 + datetime.timedelta(hours=2)
    add_observation(store, 'a', 'reddit_posts', 5, T0 - 4 * QUARTER)
    carried = runs.data_fingerprint(store, T0, end)
    assert carried != runs.data_fingerprint(Store(':memory:'), T0, end)
    assert carried == runs.data_fingerprint(store, None, end)
    assert carried == runs.data_fingerprint(store, None, None)


def test_read_series_returns_latest_revision_in_tick_order(store):
    insert_value(store, 1, 'a', T0 + 2 * QUARTER, None, 'HALTED')
    insert_value(store, 1, 'a', T0 + QUARTER, 101.0, 'CARRIED')
    insert_value(store, 1, 'a', T0, 100.0, 'OK')
    insert_value(store, 1, 'a', T0, 100.5, 'OK', revision=1)
    insert_value(store, 1, 'b', T0, 7.0, 'OK')
    insert_value(store, 2, 'a', T0, 8.0, 'OK')

    series = runs.read_series(store, 1, 'a')
    assert series == [
        (T0, 100.5, TickStatus.OK),
        (T0 + QUARTER, 101.0, TickStatus.CARRIED),
        (T0 + 2 * QUARTER, None, TickStatus.HALTED),
    ]
    assert series[0].tick_at == T0
    assert series[0].value == 100.5
    assert runs.read_series(store, 3, 'a') == []


def test_read_details_parses_components(store):
    insert_value(store, 1, 'a', T0, 100.0, 'OK', components='{"reddit_posts":100.0}')
    details = runs.read_details(store, 1, 'a')
    assert details[0].components == {'reddit_posts': 100.0}
    assert details[0].state == {}


def test_git_commit_does_not_fail_outside_a_repository(tmp_path):
    assert runs.git_commit(str(tmp_path)) is None
    assert runs.git_commit(str(tmp_path / 'does_not_exist')) is None
    here = runs.git_commit()
    assert here is None or len(here) == 40

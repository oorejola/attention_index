import importlib.util
import json
import sqlite3
import sys
import textwrap

import pytest

from attention_index import registry
from attention_index.interfaces import FormulaFunction
from attention_index.registry import (
    FormulaChangedError,
    FormulaNotFoundError,
    FormulaValidationError,
    diff_specs,
    formula_hash,
    get_spec,
    lineage,
    list_specs,
    load_all,
    load_spec,
    make_spec,
    register,
    resolve_function,
)
from attention_index.util.timeutil import utc

NOW = utc(2026, 12, 1, 12, 0)
WEIGHTED_LOG_PATH = 'attention_index.formulas.WEIGHTED_LOG'


def _count(store) -> int:
    return store.conn.execute('SELECT COUNT(*) FROM formulas').fetchone()[0]


def _register_shipped(store, config=None) -> dict:
    by_id = {}
    for spec in load_all('formulas'):
        by_id[spec.formula_id] = spec
    # Parents first.
    for formula_id in ('baseline_v1', 'baseline_ema_v1', 'baseline_weights_v2'):
        register(store, by_id[formula_id], NOW, live=True, config=config)
    return by_id


def _v1_variant(**changes):
    v1 = load_spec('formulas/baseline_v1.yaml')
    fields = {
        'formula_id': v1.formula_id,
        'function': v1.function,
        'params': v1.params,
        'parent_id': v1.parent_id,
        'author': v1.author,
        'notes': v1.notes,
    }
    fields.update(changes)
    return make_spec(**fields)


def test_load_all_returns_the_shipped_formulas_sorted_by_id():
    specs = load_all('formulas')
    ids = []
    for spec in specs:
        ids.append(spec.formula_id)
    assert ids == ['baseline_ema_v1', 'baseline_v1', 'baseline_weights_v2']
    v1 = specs[1]
    assert v1.function == WEIGHTED_LOG_PATH
    assert v1.code_version == resolve_function(WEIGHTED_LOG_PATH).code_version
    assert v1.params == {
        'scale': 100,
        'weights': {'youtube_views': 0.5, 'reddit_posts': 0.3, 'spotify_followers': 0.2},
    }
    assert v1.parent_id is None
    assert specs[0].parent_id == 'baseline_v1'
    assert specs[0].params['half_life_hours'] == 12
    assert specs[2].parent_id == 'baseline_v1'
    assert len({specs[0].formula_hash, specs[1].formula_hash, specs[2].formula_hash}) == 3


def test_resolve_function():
    function = resolve_function(WEIGHTED_LOG_PATH)
    assert isinstance(function, FormulaFunction)
    assert function.name == 'weighted_log'
    for bad in ('attention_index.formulas.NOPE', 'no_such_module.X', 'math.log', 'X'):
        with pytest.raises(FormulaValidationError):
            resolve_function(bad)


def test_hash_ignores_notes_author_parent_and_formatting(tmp_path):
    v1 = load_spec('formulas/baseline_v1.yaml')
    assert _v1_variant(notes='something else').formula_hash == v1.formula_hash
    assert _v1_variant(author='someone').formula_hash == v1.formula_hash
    assert _v1_variant(formula_id='other', parent_id='baseline_v1').formula_hash == (
        v1.formula_hash
    )
    # Same content, different key order, number spelling, layout and comments.
    path = tmp_path / 'baseline_v1.yaml'
    path.write_text(
        '# reformatted\n'
        'notes: "not the same notes"\n'
        'author: someone\n'
        'params: {weights: {spotify_followers: 0.20, reddit_posts: 0.3, '
        'youtube_views: 0.5}, scale: 100.0}\n'
        'function: attention_index.formulas.WEIGHTED_LOG\n'
        'id: baseline_v1\n'
    )
    assert load_spec(str(path)).formula_hash == v1.formula_hash


def test_hash_changes_with_any_param_function_or_code_version():
    v1 = load_spec('formulas/baseline_v1.yaml')
    function = resolve_function(v1.function)
    assert v1.formula_hash == formula_hash(
        function.name, function.code_version, v1.params
    )

    hashes = {v1.formula_hash}
    for scale in (101, 100.5):
        hashes.add(_v1_variant(params={**v1.params, 'scale': scale}).formula_hash)
    for metric in sorted(v1.params['weights']):
        weights = dict(v1.params['weights'])
        weights[metric] += 0.01
        hashes.add(_v1_variant(params={**v1.params, 'weights': weights}).formula_hash)
    hashes.add(_v1_variant(params={**v1.params, 'extra': 1}).formula_hash)
    hashes.add(formula_hash(function.name, function.code_version + '.1', v1.params))
    hashes.add(formula_hash('weighted_log_ema', function.code_version, v1.params))
    assert len(hashes) == 9


def test_register_is_a_dry_run_by_default(store):
    v1 = load_spec('formulas/baseline_v1.yaml')
    result = register(store, v1, NOW)
    assert result.action == 'insert'
    assert result.live is False
    assert result.spec == v1
    assert _count(store) == 0
    assert store.conn.in_transaction is False
    with pytest.raises(FormulaNotFoundError):
        get_spec(store, 'baseline_v1')


def test_dry_run_inside_an_open_transaction_keeps_the_callers_writes(store):
    v1 = load_spec('formulas/baseline_v1.yaml')
    v2 = load_spec('formulas/baseline_weights_v2.yaml')
    with store.transaction():
        register(store, v1, NOW, live=True)
        assert register(store, v2, NOW).action == 'insert'
    ids = []
    for spec in list_specs(store):
        ids.append(spec.formula_id)
    assert ids == ['baseline_v1']


def test_register_live_round_trips(store):
    v1 = load_spec('formulas/baseline_v1.yaml')
    result = register(store, v1, NOW, live=True)
    assert result.action == 'insert'
    assert result.live is True
    assert get_spec(store, 'baseline_v1') == v1
    row = store.conn.execute('SELECT created_at FROM formulas').fetchone()
    assert row[0] == '2026-12-01T12:00:00Z'


def test_registering_the_same_spec_again_is_a_noop(store):
    v1 = load_spec('formulas/baseline_v1.yaml')
    register(store, v1, NOW, live=True)
    later = utc(2026, 12, 2)
    for live in (True, False):
        again = register(store, _v1_variant(notes='reworded notes'), later, live=live)
        assert again.action == 'unchanged'
    assert _count(store) == 1
    # The stored row is untouched, including its notes and creation time.
    assert get_spec(store, 'baseline_v1') == v1
    row = store.conn.execute('SELECT created_at FROM formulas').fetchone()
    assert row[0] == '2026-12-01T12:00:00Z'


@pytest.mark.parametrize('live', [True, False])
def test_registering_an_existing_id_with_a_changed_param_raises(store, live):
    v1 = load_spec('formulas/baseline_v1.yaml')
    register(store, v1, NOW, live=True)
    weights = dict(v1.params['weights'])
    weights['reddit_posts'] = 0.25
    changed = _v1_variant(params={'scale': 100, 'weights': weights})
    with pytest.raises(
        FormulaChangedError, match=r'weights\.reddit_posts: 0\.3 -> 0\.25'
    ):
        register(store, changed, NOW, live=live)
    assert get_spec(store, 'baseline_v1') == v1
    assert _count(store) == 1


def test_formulas_table_rejects_direct_update_and_delete(store):
    register(store, load_spec('formulas/baseline_v1.yaml'), NOW, live=True)
    with pytest.raises(sqlite3.IntegrityError, match='append-only'):
        store.conn.execute(
            "UPDATE formulas SET config_json = '{}' WHERE formula_id = 'baseline_v1'"
        )
    with pytest.raises(sqlite3.IntegrityError, match='append-only'):
        store.conn.execute("DELETE FROM formulas WHERE formula_id = 'baseline_v1'")
    assert get_spec(store, 'baseline_v1') == load_spec('formulas/baseline_v1.yaml')


def test_register_validates(store, config):
    v1 = load_spec('formulas/baseline_v1.yaml')
    with pytest.raises(FormulaValidationError, match="parent 'baseline_v1'"):
        register(store, load_spec('formulas/baseline_weights_v2.yaml'), NOW, live=True)

    bad_weight = _v1_variant(params={'scale': 100, 'weights': {'reddit_posts': 'high'}})
    with pytest.raises(FormulaValidationError, match='reddit_posts'):
        register(store, bad_weight, NOW, live=True)

    bool_weight = _v1_variant(params={'scale': 100, 'weights': {'reddit_posts': True}})
    with pytest.raises(FormulaValidationError, match='not a number'):
        register(store, bool_weight, NOW, live=True)

    no_weights = _v1_variant(params={'scale': 100})
    with pytest.raises(FormulaValidationError, match='do not fit'):
        register(store, no_weights, NOW, live=True)

    unknown = _v1_variant(params={'scale': 100, 'weights': {'tiktok_views': 1.0}})
    with pytest.raises(FormulaValidationError, match='tiktok_views'):
        register(store, unknown, NOW, live=True, config=config)
    # Without a config the metric names cannot be checked.
    assert register(store, unknown, NOW).action == 'insert'

    with pytest.raises(FormulaValidationError, match='not a FormulaFunction'):
        register(store, v1._replace(function='attention_index.formulas.NOPE'), NOW)
    with pytest.raises(FormulaValidationError, match='code_version'):
        register(store, v1._replace(code_version='0'), NOW, live=True)
    with pytest.raises(FormulaValidationError, match='formula_hash'):
        register(store, v1._replace(formula_hash='abc'), NOW, live=True)
    assert _count(store) == 0


def test_shipped_formulas_register_against_the_config(store, config):
    by_id = _register_shipped(store, config)
    assert list_specs(store) == [
        by_id['baseline_ema_v1'],
        by_id['baseline_v1'],
        by_id['baseline_weights_v2'],
    ]


def test_lineage_of_the_shipped_formulas(store):
    by_id = _register_shipped(store)
    assert lineage(store, 'baseline_v1') == [by_id['baseline_v1']]
    assert lineage(store, 'baseline_weights_v2') == [
        by_id['baseline_weights_v2'],
        by_id['baseline_v1'],
    ]
    assert lineage(store, 'baseline_ema_v1') == [
        by_id['baseline_ema_v1'],
        by_id['baseline_v1'],
    ]
    with pytest.raises(FormulaNotFoundError):
        lineage(store, 'nope')


def test_diff_specs_of_the_shipped_formulas():
    v1 = load_spec('formulas/baseline_v1.yaml')
    v2 = load_spec('formulas/baseline_weights_v2.yaml')
    ema = load_spec('formulas/baseline_ema_v1.yaml')

    assert diff_specs(v1, v2) == {
        'from': 'baseline_v1',
        'to': 'baseline_weights_v2',
        'same_hash': False,
        'function': None,
        'code_version': None,
        'params': {
            'weights.reddit_posts': {'change': 'changed', 'old': 0.3, 'new': 0.2},
            'weights.spotify_followers': {'change': 'changed', 'old': 0.2, 'new': 0.3},
        },
    }
    assert diff_specs(v1, ema) == {
        'from': 'baseline_v1',
        'to': 'baseline_ema_v1',
        'same_hash': False,
        'function': {
            'old': 'attention_index.formulas.WEIGHTED_LOG',
            'new': 'attention_index.formulas.WEIGHTED_LOG_EMA',
        },
        'code_version': None,
        'params': {'half_life_hours': {'change': 'added', 'old': None, 'new': 12}},
    }
    assert diff_specs(ema, v1)['params'] == {
        'half_life_hours': {'change': 'removed', 'old': 12, 'new': None}
    }
    same = diff_specs(v1, v1)
    assert same['same_hash'] is True
    assert same['params'] == {}
    assert diff_specs(v1, v1._replace(code_version='2'))['code_version'] == {
        'old': v1.code_version,
        'new': '2',
    }
    assert registry.format_diff(diff_specs(v1, v2)) == (
        'baseline_v1 -> baseline_weights_v2\n'
        '  weights.reddit_posts: 0.3 -> 0.2\n'
        '  weights.spotify_followers: 0.2 -> 0.3'
    )


# ---- Code pins -------------------------------------------------------------------------


def test_formula_code_matches_its_pins():
    problems = registry.check_pins()
    assert problems == [], '\n' + '\n'.join(problems)


def test_every_formula_function_is_pinned():
    assert sorted(registry.read_pins()) == sorted(registry.formula_functions())
    assert sorted(registry.formula_functions()) == [
        'attention_index.formulas.WEIGHTED_LOG',
        'attention_index.formulas.WEIGHTED_LOG_EMA',
        'attention_index.formulas_extra.BASELINE_MOMENTUM',
        'attention_index.formulas_extra.NORMALIZED_LOG_EMA',
        'attention_index.formulas_extra.WEIGHTED_LOG_TWAP',
    ]


_PIN_SOURCE = """
from attention_index.interfaces import FormulaFunction
from attention_index.models import FormulaResult

FACTOR = 2


def _helper(x):
    return x * FACTOR


def _compute(snapshot, prev_state, params):
    return FormulaResult(_helper(1.0), {}, prev_state)


def _required(params):
    return frozenset()


def _unrelated():
    return 1


PINNED = FormulaFunction('pinned', '1', _compute, _required)
"""


def _pinned_function(tmp_path, monkeypatch, name: str, source: str) -> FormulaFunction:
    path = tmp_path / f'{name}.py'
    path.write_text(textwrap.dedent(source))
    module_spec = importlib.util.spec_from_file_location(name, str(path))
    module = importlib.util.module_from_spec(module_spec)
    monkeypatch.setitem(sys.modules, name, module)
    module_spec.loader.exec_module(module)
    return module.PINNED


def test_ast_hash_ignores_formatting_but_not_logic(tmp_path, monkeypatch):
    original = registry.ast_hash(
        _pinned_function(tmp_path, monkeypatch, 'p0', _PIN_SOURCE)
    )

    reformatted = _PIN_SOURCE.replace(
        'return x * FACTOR', '# a comment\n\n    return (x   *   FACTOR)'
    ).replace("'pinned', '1'", "'pinned', '2'")
    assert reformatted != _PIN_SOURCE
    function = _pinned_function(tmp_path, monkeypatch, 'p1', reformatted)
    assert registry.ast_hash(function) == original

    # Code the formula does not use is not part of its hash.
    unrelated = _PIN_SOURCE.replace('return 1', 'return 2')
    function = _pinned_function(tmp_path, monkeypatch, 'p2', unrelated)
    assert registry.ast_hash(function) == original

    for name, old, new in (
        ('p3', '_helper(1.0)', '_helper(2.0)'),
        ('p4', 'return x * FACTOR', 'return x + FACTOR'),
        ('p5', 'FACTOR = 2', 'FACTOR = 3'),
        ('p6', 'return frozenset()', "return frozenset({'m'})"),
    ):
        changed = _PIN_SOURCE.replace(old, new)
        assert changed != _PIN_SOURCE
        function = _pinned_function(tmp_path, monkeypatch, name, changed)
        assert registry.ast_hash(function) != original, old


def test_check_pins_tells_the_developer_what_to_do(tmp_path):
    pins = registry.current_pins()
    name = 'attention_index.formulas.WEIGHTED_LOG'
    pins[name]['ast_hash'] = 'stale'
    path = tmp_path / 'pins.json'
    path.write_text(json.dumps(pins))
    problems = registry.check_pins(str(path))
    assert len(problems) == 1
    assert name in problems[0]
    assert 'Bump code_version' in problems[0]
    assert 'attention_index.registry --write' in problems[0]

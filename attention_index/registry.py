import argparse
import ast
import datetime
import importlib
import inspect
import json
import math
import os
import posixpath
import sys
import typing

import yaml

from attention_index.config import Config
from attention_index.interfaces import FormulaFunction, FormulaSpec
from attention_index.models import Observation, ObsStatus, Snapshot
from attention_index.store import Store
from attention_index.util.jsonutil import canonical_json, sha256_hex
from attention_index.util.logging import initialize_logging
from attention_index.util.timeutil import to_iso

FORMULA_MODULES = ('attention_index.formulas', 'attention_index.formulas_extra')
PINS_PATH = posixpath.join(posixpath.dirname(__file__), 'formula_pins.json')

_POSITIVE_PARAMS = ('half_life_hours', 'baseline_half_life_hours', 'window_hours', 'clip')
_PER_METRIC_PARAMS = ('divisors', 'stale_after_hours')
_TRIAL_START = datetime.datetime(2000, 1, 1, tzinfo=datetime.UTC)

_YAML_FIELDS = frozenset({'id', 'function', 'params', 'parent', 'author', 'notes'})
_YAML_REQUIRED = ('id', 'function', 'params')
_FORMULA_COLUMNS = (
    'formula_id, formula_hash, function, code_version, config_json, parent_id, author, '
    'notes, created_at'
)
_MISSING = object()


class FormulaError(Exception):
    pass


# The spec is malformed or refers to something that does not exist.
class FormulaValidationError(FormulaError):
    pass


# A registered formula id can never change its function, code_version or params.
class FormulaChangedError(FormulaError):
    pass


class FormulaNotFoundError(FormulaError, KeyError):
    pass


class RegisterResult(typing.NamedTuple):
    # 'insert' or 'unchanged' (the same id with the same hash is already registered).
    action: str
    # False for a dry run: the action was validated and executed, then rolled back.
    live: bool
    spec: FormulaSpec


# ---- Resolving and hashing -------------------------------------------------------------


def resolve_function(dotted_path: str) -> FormulaFunction:
    module_name, _, attribute = dotted_path.rpartition('.')
    if not module_name:
        raise FormulaValidationError(f"'{dotted_path}' is not a dotted path")
    try:
        module = importlib.import_module(module_name)
    except ImportError as error:
        raise FormulaValidationError(f"cannot import '{module_name}': {error}") from error
    function = getattr(module, attribute, None)
    if not isinstance(function, FormulaFunction):
        raise FormulaValidationError(f"'{dotted_path}' is not a FormulaFunction")
    return function


# 100 and 100.0 are the same parameter, however the YAML happens to spell it.
def _normalized(value):
    if isinstance(value, bool):
        return value
    if isinstance(value, int):
        return float(value)
    if isinstance(value, dict):
        result = {}
        for key in sorted(value):
            result[str(key)] = _normalized(value[key])
        return result
    if isinstance(value, (list, tuple)):
        result = []
        for item in value:
            result.append(_normalized(item))
        return result
    return value


# Identifies the behaviour of a formula: which code, which version of it, which params.
# It deliberately ignores the id, parent, author, notes and the formatting of the source.
def formula_hash(function_name: str, code_version: str, params: dict) -> str:
    identity = {
        'function': function_name,
        'code_version': code_version,
        'params': _normalized(params),
    }
    return sha256_hex(canonical_json(identity))


def make_spec(
    formula_id: str,
    function: str,
    params: dict,
    parent_id: str | None = None,
    author: str | None = None,
    notes: str | None = None,
) -> FormulaSpec:
    resolved = resolve_function(function)
    return FormulaSpec(
        formula_id,
        function,
        resolved.code_version,
        params,
        parent_id,
        author,
        notes,
        formula_hash(resolved.name, resolved.code_version, params),
    )


# ---- Loading from YAML -----------------------------------------------------------------


def load_spec(path: str) -> FormulaSpec:
    with open(path) as handle:
        raw = yaml.safe_load(handle)
    if not isinstance(raw, dict):
        raise FormulaValidationError(f'{path}: expected a mapping')
    for field in sorted(raw):
        if field not in _YAML_FIELDS:
            raise FormulaValidationError(f"{path}: unknown field '{field}'")
    for field in _YAML_REQUIRED:
        if field not in raw:
            raise FormulaValidationError(f"{path}: missing field '{field}'")
    if not isinstance(raw['params'], dict):
        raise FormulaValidationError(f"{path}: 'params' must be a mapping")
    stem = posixpath.splitext(posixpath.basename(path))[0]
    if raw['id'] != stem:
        raise FormulaValidationError(
            f"{path}: id '{raw['id']}' does not match the file name"
        )
    notes = raw.get('notes')
    if notes is not None:
        notes = str(notes).strip()
    return make_spec(
        raw['id'],
        raw['function'],
        raw['params'],
        raw.get('parent'),
        raw.get('author'),
        notes,
    )


def load_all(directory: str) -> list[FormulaSpec]:
    specs = []
    for name in sorted(os.listdir(directory)):
        if name.endswith('.yaml'):
            specs.append(load_spec(posixpath.join(directory, name)))
    specs.sort(key=_spec_id)
    return specs


def _spec_id(spec: FormulaSpec) -> str:
    return spec.formula_id


# ---- Validation ------------------------------------------------------------------------


def _is_number(value) -> bool:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return False
    return math.isfinite(value)


def _validate_params(spec: FormulaSpec):
    params = spec.params
    prefix = f"formula '{spec.formula_id}'"
    try:
        canonical_json(params)
    except (TypeError, ValueError) as error:
        raise FormulaValidationError(f'{prefix}: params are not JSON: {error}') from error
    if 'weights' in params:
        weights = params['weights']
        if not isinstance(weights, dict) or not weights:
            raise FormulaValidationError(
                f"{prefix}: 'weights' must be a non-empty mapping"
            )
        for metric in sorted(weights, key=str):
            if not isinstance(metric, str):
                raise FormulaValidationError(
                    f'{prefix}: metric name {metric!r} is not text'
                )
            if not _is_number(weights[metric]):
                raise FormulaValidationError(
                    f"{prefix}: weight for '{metric}' is not a number: "
                    f'{weights[metric]!r}'
                )
    if 'scale' in params and not _is_number(params['scale']):
        raise FormulaValidationError(f"{prefix}: 'scale' is not a number")
    for key in _POSITIVE_PARAMS:
        if key in params and (not _is_number(params[key]) or params[key] <= 0):
            raise FormulaValidationError(f"{prefix}: '{key}' must be positive")
    if 'median_share' in params:
        share = params['median_share']
        if not _is_number(share) or share < 0 or share > 1:
            raise FormulaValidationError(f"{prefix}: 'median_share' must be in [0, 1]")
    for key in _PER_METRIC_PARAMS:
        if key not in params:
            continue
        values = params[key]
        if not isinstance(values, dict):
            raise FormulaValidationError(f"{prefix}: '{key}' must be a mapping")
        for metric in sorted(values, key=str):
            if metric not in params.get('weights', {}):
                raise FormulaValidationError(
                    f"{prefix}: '{key}' names '{metric}', which has no weight"
                )
            if not _is_number(values[metric]) or values[metric] <= 0:
                raise FormulaValidationError(
                    f"{prefix}: '{key}' for '{metric}' must be positive"
                )


# Runs the function on made-up inputs for a few ticks, so a missing or unusable
# parameter is rejected at registration and not at the second live tick.
def _trial_run(spec: FormulaSpec, function: FormulaFunction, required: frozenset):
    prefix = f"formula '{spec.formula_id}'"
    state = {}
    for step in range(3):
        as_of = _TRIAL_START + step * datetime.timedelta(minutes=15)
        observations = {}
        for metric in sorted(required):
            observations[metric] = Observation(
                None, None, None, 'trial', 'trial', metric, 10.0 + step, ObsStatus.OK,
                as_of, as_of, as_of, False, None,
            )  # fmt: skip
        snapshot = Snapshot('trial', as_of, observations)
        try:
            result = function.compute(snapshot, state, spec.params)
            state = json.loads(canonical_json(result.state))
        except Exception as error:
            raise FormulaValidationError(
                f'{prefix}: params do not fit {spec.function}: {error!r}'
            ) from error
        if not _is_number(result.value):
            raise FormulaValidationError(
                f'{prefix}: {spec.function} returned {result.value!r} on trial inputs'
            )


# Raises FormulaValidationError. Returns the resolved function. The parent check needs
# the store and is done in register().
def validate_spec(spec: FormulaSpec, config: Config | None = None) -> FormulaFunction:
    prefix = f"formula '{spec.formula_id}'"
    if not isinstance(spec.formula_id, str) or not spec.formula_id:
        raise FormulaValidationError('formula id must be non-empty text')
    function = resolve_function(spec.function)
    if spec.code_version != function.code_version:
        raise FormulaValidationError(
            f"{prefix}: spec has code_version '{spec.code_version}' but {spec.function} "
            f"is at '{function.code_version}'"
        )
    expected_hash = formula_hash(function.name, spec.code_version, spec.params)
    if spec.formula_hash != expected_hash:
        raise FormulaValidationError(f'{prefix}: formula_hash does not match its content')
    _validate_params(spec)
    try:
        required = function.required_metrics(spec.params)
    except (KeyError, TypeError) as error:
        raise FormulaValidationError(
            f'{prefix}: params do not fit {spec.function}: {error!r}'
        ) from error
    _trial_run(spec, function, required)
    if config is not None:
        known = config.metric_sources()
        for metric in sorted(required):
            if metric not in known:
                raise FormulaValidationError(
                    f"{prefix}: metric '{metric}' is not produced by any configured "
                    f'source'
                )
    return function


# ---- The formulas table ----------------------------------------------------------------


def _spec_from_row(row) -> FormulaSpec:
    return FormulaSpec(
        row[0], row[2], row[3], json.loads(row[4]), row[5], row[6], row[7], row[1]
    )


def _find_row(store: Store, formula_id: str):
    return store.conn.execute(
        f'SELECT {_FORMULA_COLUMNS} FROM formulas WHERE formula_id = ?', (formula_id,)
    ).fetchone()


# Dry run unless live=True: everything is validated and executed for real, inside a
# savepoint that is then rolled back, and the result says what would have happened.
def register(
    store: Store,
    spec: FormulaSpec,
    now: datetime.datetime,
    live: bool = False,
    config: Config | None = None,
) -> RegisterResult:
    validate_spec(spec, config)
    with store.transaction() as conn:
        existing = _find_row(store, spec.formula_id)
        if existing is not None:
            if existing[1] != spec.formula_hash:
                changes = format_diff(diff_specs(_spec_from_row(existing), spec))
                raise FormulaChangedError(
                    f"formula '{spec.formula_id}' is already registered with different "
                    f'content; a registered version can never change. Register the '
                    f'change under a new id.\n{changes}'
                )
            return RegisterResult('unchanged', live, _spec_from_row(existing))
        if spec.parent_id is not None and _find_row(store, spec.parent_id) is None:
            raise FormulaValidationError(
                f"formula '{spec.formula_id}': parent '{spec.parent_id}' is not "
                f'registered'
            )
        # A savepoint, so that a dry run also works inside a caller's open transaction.
        conn.execute('SAVEPOINT register_formula')
        conn.execute(
            f'INSERT INTO formulas ({_FORMULA_COLUMNS}) VALUES (?, ?, ?, ?, ?, ?, ?, '
            f'?, ?)',
            (
                spec.formula_id,
                spec.formula_hash,
                spec.function,
                spec.code_version,
                canonical_json(spec.params),
                spec.parent_id,
                spec.author,
                spec.notes,
                to_iso(now),
            ),
        )
        if not live:
            conn.execute('ROLLBACK TO register_formula')
        conn.execute('RELEASE register_formula')
    return RegisterResult('insert', live, spec)


def get_spec(store: Store, formula_id: str) -> FormulaSpec:
    row = _find_row(store, formula_id)
    if row is None:
        raise FormulaNotFoundError(f"formula '{formula_id}' is not registered")
    return _spec_from_row(row)


def list_specs(store: Store) -> list[FormulaSpec]:
    rows = store.conn.execute(
        f'SELECT {_FORMULA_COLUMNS} FROM formulas ORDER BY formula_id'
    ).fetchall()
    specs = []
    for row in rows:
        specs.append(_spec_from_row(row))
    return specs


# The formula itself first, then its parent, and so on back to the root.
def lineage(store: Store, formula_id: str) -> list[FormulaSpec]:
    chain = []
    seen = set()
    current = formula_id
    while current is not None:
        if current in seen:
            raise FormulaError(f"formula lineage of '{formula_id}' contains a cycle")
        seen.add(current)
        spec = get_spec(store, current)
        chain.append(spec)
        current = spec.parent_id
    return chain


# ---- Diff ------------------------------------------------------------------------------


def _flatten(prefix: str, value, out: dict):
    if isinstance(value, dict) and value:
        for key in sorted(value, key=str):
            if prefix:
                _flatten(f'{prefix}.{key}', value[key], out)
            else:
                _flatten(str(key), value[key], out)
    else:
        out[prefix] = value


def _same(old, new) -> bool:
    return canonical_json(_normalized(old)) == canonical_json(_normalized(new))


# What changes going from a to b. 'function' and 'code_version' are None when equal,
# otherwise {'old', 'new'}. 'params' maps a dotted param path (for example
# 'weights.reddit_posts') to {'change': 'added' | 'removed' | 'changed', 'old', 'new'}.
def diff_specs(a: FormulaSpec, b: FormulaSpec) -> dict:
    function = None
    if a.function != b.function:
        function = {'old': a.function, 'new': b.function}
    code_version = None
    if a.code_version != b.code_version:
        code_version = {'old': a.code_version, 'new': b.code_version}
    flat_a = {}
    flat_b = {}
    _flatten('', a.params, flat_a)
    _flatten('', b.params, flat_b)
    params = {}
    for key in sorted(set(flat_a) | set(flat_b)):
        old = flat_a.get(key, _MISSING)
        new = flat_b.get(key, _MISSING)
        if old is _MISSING:
            params[key] = {'change': 'added', 'old': None, 'new': new}
        elif new is _MISSING:
            params[key] = {'change': 'removed', 'old': old, 'new': None}
        elif not _same(old, new):
            params[key] = {'change': 'changed', 'old': old, 'new': new}
    return {
        'from': a.formula_id,
        'to': b.formula_id,
        'same_hash': a.formula_hash == b.formula_hash,
        'function': function,
        'code_version': code_version,
        'params': params,
    }


def format_diff(diff: dict) -> str:
    lines = [f'{diff["from"]} -> {diff["to"]}']
    if diff['function'] is not None:
        lines.append(
            f'  function: {diff["function"]["old"]} -> {diff["function"]["new"]}'
        )
    if diff['code_version'] is not None:
        change = diff['code_version']
        lines.append(f'  code_version: {change["old"]} -> {change["new"]}')
    for key in sorted(diff['params']):
        change = diff['params'][key]
        if change['change'] == 'added':
            lines.append(f'  {key}: (absent) -> {change["new"]}')
        elif change['change'] == 'removed':
            lines.append(f'  {key}: {change["old"]} -> (removed)')
        else:
            lines.append(f'  {key}: {change["old"]} -> {change["new"]}')
    if len(lines) == 1:
        lines.append('  no change in function, code_version or params')
    return '\n'.join(lines)


# ---- Code pins -------------------------------------------------------------------------
#
# code_version is bumped by hand, so it can be forgotten. The pin file records, for each
# FormulaFunction, its code_version and a hash of the parsed source of its compute and
# required_metrics functions plus every module-level definition they use. Reformatting
# does not change the hash; a change in logic does, and then the pin test fails until
# code_version is bumped and the pin is updated.


def formula_functions() -> dict[str, FormulaFunction]:
    found = {}
    for module_name in FORMULA_MODULES:
        module = importlib.import_module(module_name)
        for attribute in sorted(vars(module)):
            value = getattr(module, attribute)
            if isinstance(value, FormulaFunction):
                found[f'{module_name}.{attribute}'] = value
    return found


def _top_level_definitions(tree: ast.Module) -> dict[str, ast.AST]:
    definitions = {}
    for node in tree.body:
        if isinstance(node, (ast.FunctionDef, ast.ClassDef)):
            definitions[node.name] = node
        elif isinstance(node, ast.Assign):
            for target in node.targets:
                if isinstance(target, ast.Name):
                    definitions[target.id] = node
    return definitions


def ast_hash(function: FormulaFunction) -> str:
    module = inspect.getmodule(function.compute)
    definitions = _top_level_definitions(ast.parse(inspect.getsource(module)))
    pending = [function.compute.__name__, function.required_metrics.__name__]
    reached = set()
    while pending:
        name = pending.pop()
        if name in reached or name not in definitions:
            continue
        reached.add(name)
        for node in ast.walk(definitions[name]):
            if isinstance(node, ast.Name):
                pending.append(node.id)
    dumps = []
    for name in sorted(reached):
        # The FormulaFunction objects themselves hold code_version, which is pinned
        # separately.
        if isinstance(getattr(module, name, None), FormulaFunction):
            continue
        dumps.append(ast.dump(definitions[name]))
    return sha256_hex('\n'.join(dumps))


def current_pins() -> dict[str, dict]:
    pins = {}
    functions = formula_functions()
    for path in sorted(functions):
        function = functions[path]
        pins[path] = {
            'code_version': function.code_version,
            'ast_hash': ast_hash(function),
        }
    return pins


def read_pins(path: str = PINS_PATH) -> dict[str, dict]:
    with open(path) as handle:
        return json.load(handle)


def write_pins(path: str = PINS_PATH):
    with open(path, 'w') as handle:
        handle.write(json.dumps(current_pins(), indent=2, sort_keys=True) + '\n')


# One message per problem. Empty when the pin file matches the code.
def check_pins(path: str = PINS_PATH) -> list[str]:
    pinned = read_pins(path)
    current = current_pins()
    command = 'uv run python3 -m attention_index.registry --write'
    problems = []
    for name in sorted(set(pinned) | set(current)):
        if name not in pinned:
            problems.append(f'{name} has no pin. Add it with: {command}')
        elif name not in current:
            problems.append(
                f'{name} is pinned but no longer exists. Update the pins with: {command}'
            )
        elif pinned[name]['ast_hash'] != current[name]['ast_hash']:
            if pinned[name]['code_version'] == current[name]['code_version']:
                problems.append(
                    f'The code of {name} changed but its code_version is still '
                    f"'{current[name]['code_version']}'. Registered formulas would "
                    f'silently change behaviour. Bump code_version in its '
                    f'FormulaFunction, then run: {command}'
                )
            else:
                problems.append(
                    f'The code and code_version of {name} changed but the pin was not '
                    f'updated. Run: {command}'
                )
        elif pinned[name]['code_version'] != current[name]['code_version']:
            problems.append(
                f'code_version of {name} changed without a code change. Revert it, or '
                f'update the pin with: {command}'
            )
    return problems


def _parse_args(argv: list[str]):
    parser = argparse.ArgumentParser(
        prog='attention_index.registry',
        description='Check formula code pins, or rewrite them with --write.',
    )
    parser.add_argument('--write', action='store_true', help='rewrite formula_pins.json')
    return parser.parse_args(argv[1:])


def _main(args) -> int:
    if args.write:
        write_pins()
        print(f'wrote {PINS_PATH}')
        return 0
    problems = check_pins()
    for problem in problems:
        print(problem)
    if problems:
        return 1
    print('formula pins match the code')
    return 0


if __name__ == '__main__':
    initialize_logging()
    args0 = _parse_args(sys.argv)
    sys.exit(_main(args0))

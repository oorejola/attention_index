import argparse
import importlib
import json
import math
import posixpath
import sys

from attention_index import app
from attention_index.config import Config, load_config
from attention_index.freshness import format_freshness, freshness
from attention_index.store import Store
from attention_index.util.logging import initialize_logging
from attention_index.util.timeutil import from_iso

# Checks a database and its feeds after (or during) a run as separate processes, and
# exits non-zero if anything is wrong:
#
#     uv run python3 -m scripts.check_run --db out/real.db --feed published_real \
#         --config config/live --sources sources_stream.yaml
#
# Check 5 recomputes every official value without the engine: raw payload -> metric
# through the adapter's parser, then the formula written out here. The pipeline is
# compared with a second implementation, not with itself.

_TOLERANCE = 1e-9


def _parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description='Check the outputs of a run')
    parser.add_argument('--db', required=True)
    parser.add_argument('--feed', required=True, help='Feed directory')
    parser.add_argument('--config', default='config')
    parser.add_argument('--sources', default='sources.yaml')
    parser.add_argument(
        '--running',
        action='store_true',
        help='The run is still going: the newest tick may be incomplete',
    )
    return parser.parse_args(argv[1:])


def _runs(store: Store, mode: str) -> list[int]:
    rows = store.conn.execute(
        'SELECT run_id FROM runs WHERE mode = ? ORDER BY run_id', (mode,)
    ).fetchall()
    result = []
    for row in rows:
        result.append(row[0])
    return result


# Every tick of a run is one interval after the last and has a value for each artist.
def _check_grid(store: Store, config: Config, running: bool) -> list[str]:
    problems = []
    artists = len(config.artists)
    for mode in ('LIVE', 'SHADOW'):
        for run_id in _runs(store, mode):
            rows = store.conn.execute(
                'SELECT tick_at, COUNT(*) FROM index_values WHERE run_id = ? '
                'AND revision = 0 GROUP BY tick_at ORDER BY tick_at',
                (run_id,),
            ).fetchall()
            if running and rows:
                rows = rows[:-1]
            for index, row in enumerate(rows):
                if row[1] != artists:
                    problems.append(
                        f'run {run_id} {row[0]}: {row[1]} of {artists} artists'
                    )
                if index == 0:
                    continue
                gap = from_iso(row[0]) - from_iso(rows[index - 1][0])
                if gap.total_seconds() != config.publish_interval_seconds:
                    problems.append(f'run {run_id}: gap of {gap} before {row[0]}')
    return problems


def _check_replay(store: Store, config: Config) -> list[str]:
    problems = []
    for result in app.verify(store, config):
        if result.replay_mismatches or result.snapshot_mismatches:
            problems.append(
                f'run {result.run_id}: {result.replay_mismatches} replay and '
                f'{result.snapshot_mismatches} snapshot mismatches'
            )
    return problems


def _feed_ids(path: str) -> list[int]:
    ids = []
    with open(path) as handle:
        for line in handle:
            ids.append(json.loads(line)['value_id'])
    return ids


# Each feed holds exactly the stored values of its kind of run, in the stored order.
def _check_feeds(store: Store, feed: str, running: bool) -> list[str]:
    problems = []
    feeds = (
        ('LIVE', posixpath.join(feed, 'ticks.jsonl')),
        ('INDICATIVE', posixpath.join(feed, 'indicative', 'ticks.jsonl')),
    )
    for mode, path in feeds:
        rows = store.conn.execute(
            'SELECT v.value_id FROM index_values v JOIN runs r ON r.run_id = v.run_id '
            'WHERE r.mode = ? ORDER BY v.value_id',
            (mode,),
        ).fetchall()
        stored = []
        for row in rows:
            stored.append(row[0])
        if not stored and not posixpath.exists(path):
            continue
        sent = _feed_ids(path)
        if running:
            # Feed and database are read at slightly different moments.
            common = min(len(sent), len(stored))
            sent = sent[:common]
            stored = stored[:common]
        if sent != stored:
            problems.append(f'{path}: {len(sent)} lines, {len(stored)} stored values')
    return problems


def _check_no_double_collection(store: Store) -> list[str]:
    problems = []
    # Two responses for one attempt are allowed: a suspicious zero is fetched again.
    twice = store.conn.execute(
        'SELECT COUNT(*) FROM (SELECT 1 FROM raw_responses WHERE job_id IS NOT NULL '
        'GROUP BY job_id, attempt HAVING COUNT(*) > 2)'
    ).fetchone()[0]
    if twice:
        problems.append(f'{twice} job attempts were fetched more than twice')
    repeated = store.conn.execute(
        'SELECT COUNT(*) FROM (SELECT 1 FROM observations WHERE job_id IS NOT NULL '
        'GROUP BY job_id, metric HAVING COUNT(*) > 1)'
    ).fetchone()[0]
    if repeated:
        problems.append(f'{repeated} jobs wrote a metric more than once')
    return problems


def _metric_from_raw(config: Config, source_id: str, metric: str, payload: dict):
    # The stream stores the count it wrote; a polled source stores the API's answer.
    if 'window_posts' in payload:
        return payload['window_posts']
    module_name = config.source(source_id).adapter.rpartition('.')[0]
    module = importlib.import_module(module_name)
    if not hasattr(module, 'metrics_from_payload'):
        return None
    return module.metrics_from_payload(payload)[metric]


# Official and indicative values, recomputed from raw payloads without the engine.
def _check_independently(store: Store, config: Config) -> list[str]:
    problems = []
    formulas = {}
    for formula_id, function, config_json in store.conn.execute(
        'SELECT formula_id, function, config_json FROM formulas'
    ).fetchall():
        formulas[formula_id] = (function, json.loads(config_json))

    values = store.conn.execute(
        'SELECT v.value_id, v.artist, v.tick_at, v.formula_id, v.value '
        'FROM index_values v JOIN runs r ON r.run_id = v.run_id '
        "WHERE r.mode IN ('LIVE', 'INDICATIVE') AND v.value IS NOT NULL "
        'ORDER BY v.value_id'
    ).fetchall()
    parsed = {}
    for value_id, artist, tick_at, formula_id, value in values:
        function, params = formulas[formula_id]
        if not function.endswith('.WEIGHTED_LOG'):
            continue
        inputs = store.conn.execute(
            'SELECT i.metric, i.value, o.value, o.source, o.obs_id, p.payload_json '
            'FROM index_inputs i JOIN observations o ON o.obs_id = i.obs_id '
            'LEFT JOIN raw_responses p ON p.raw_id = o.raw_id WHERE i.value_id = ?',
            (value_id,),
        ).fetchall()
        total = 0.0
        for metric, used, stored, source_id, obs_id, payload_json in inputs:
            if used != stored:
                problems.append(
                    f'value {value_id}: {metric} used {used}, stored {stored}'
                )
            if obs_id not in parsed:
                parsed[obs_id] = _metric_from_raw(
                    config, source_id, metric, json.loads(payload_json)
                )
            if parsed[obs_id] is not None and parsed[obs_id] != stored:
                problems.append(
                    f'observation {obs_id}: {metric} stored {stored}, '
                    f'raw payload gives {parsed[obs_id]}'
                )
            total += params['weights'][metric] * math.log(1.0 + used)
        expected = params['scale'] * total
        if len(inputs) != len(params['weights']):
            problems.append(f'value {value_id}: {len(inputs)} inputs recorded')
        elif abs(expected - value) > _TOLERANCE:
            problems.append(
                f'value {value_id} ({artist} {tick_at}): published {value}, '
                f'recomputed {expected}'
            )
    return problems


# What was known when: no value used an input that was not yet available, and rows
# were stamped in the order they were committed.
def _check_availability(store: Store) -> list[str]:
    problems = []
    early = store.conn.execute(
        'SELECT COUNT(*) FROM index_inputs i JOIN index_values v ON v.value_id = '
        'i.value_id JOIN observations o ON o.obs_id = i.obs_id '
        'WHERE o.available_at >= v.tick_at OR o.window_end > v.tick_at'
    ).fetchone()[0]
    if early:
        problems.append(f'{early} inputs were not available before their tick')
    rows = store.conn.execute(
        "SELECT obs_id, available_at FROM observations WHERE status IN ('OK', "
        "'TRUNCATED') AND estimated_availability = 0 ORDER BY obs_id"
    ).fetchall()
    for index in range(1, len(rows)):
        if rows[index][1] < rows[index - 1][1]:
            problems.append(
                f'observation {rows[index][0]} is stamped {rows[index][1]}, earlier '
                f'than the row committed before it ({rows[index - 1][1]})'
            )
    return problems


def _print_summary(store: Store):
    print('\nSummary')
    for mode, status, count in store.conn.execute(
        'SELECT r.mode, v.status, COUNT(*) FROM index_values v JOIN runs r '
        'ON r.run_id = v.run_id GROUP BY r.mode, v.status ORDER BY r.mode, v.status'
    ).fetchall():
        print(f'  values   {mode:<10} {status:<9} {count}')
    for status, count, attempts in store.conn.execute(
        'SELECT status, COUNT(*), SUM(attempts) FROM jobs GROUP BY status ORDER BY status'
    ).fetchall():
        print(f'  jobs     {status:<10} {count} ({attempts} attempts)')
    for source, artist, scheduled_at, status, attempts, error in store.conn.execute(
        'SELECT source, artist, scheduled_at, status, attempts, last_error FROM jobs '
        "WHERE attempts > 1 OR status = 'FAILED' OR last_error IS NOT NULL "
        'ORDER BY job_id'
    ).fetchall():
        print(
            f'  job      {source}/{artist} {scheduled_at} {status} x{attempts}: {error}'
        )
    for at, process, text in store.conn.execute(
        'SELECT at, process, text FROM alerts ORDER BY rowid'
    ).fetchall():
        print(f'  alert    {at} {process}: {text[:120]}')
    late = store.conn.execute(
        "SELECT COUNT(*), MAX(strftime('%s', v.published_at) - strftime('%s', v.tick_at))"
        " FROM index_values v JOIN runs r ON r.run_id = v.run_id WHERE r.mode = 'LIVE'"
    ).fetchone()
    print(f'  official values: {late[0]}, published at most {late[1]}s after tick time')
    print()
    print(format_freshness(freshness(store)))


def _main(args: argparse.Namespace) -> int:
    config = load_config(args.config, args.sources)
    store = Store(args.db)
    checks = (
        (
            '1 every tick present once for every artist',
            _check_grid(store, config, args.running),
        ),
        ('2 replay reproduces every value', _check_replay(store, config)),
        ('3 feeds equal the database', _check_feeds(store, args.feed, args.running)),
        ('4 nothing collected twice', _check_no_double_collection(store)),
        ('5 values recomputed from raw payloads', _check_independently(store, config)),
        ('6 inputs available before their tick', _check_availability(store)),
    )
    failed = 0
    for name, problems in checks:
        if not problems:
            print(f'PASS  {name}')
            continue
        failed += 1
        print(f'FAIL  {name}')
        for problem in problems[:10]:
            print(f'        {problem}')
        if len(problems) > 10:
            print(f'        and {len(problems) - 10} more')
    _print_summary(store)
    store.close()
    if failed:
        return 1
    return 0


if __name__ == '__main__':
    initialize_logging()
    args0 = _parse_args(sys.argv)
    sys.exit(_main(args0))

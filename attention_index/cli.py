import argparse
import datetime
import json
import os
import posixpath
import sys

from attention_index import app, registry, runs
from attention_index.adapters.base import load_adapter
from attention_index.alerts import LogAlerts
from attention_index.collector import backfill
from attention_index.config import load_config
from attention_index.coordination import StoreAlerts, open_clock, save_clock
from attention_index.faults import load_fault_plan
from attention_index.freshness import format_freshness, freshness
from attention_index.interfaces import SourceError
from attention_index.metrics import compare_runs, format_comparison
from attention_index.models import USABLE_STATUSES
from attention_index.ratelimit import OpenGate
from attention_index.replay import explain
from attention_index.runtime import Clock
from attention_index.status import format_status
from attention_index.store import Store
from attention_index.supervisor import ChildSpec, Supervisor
from attention_index.util.logging import initialize_logging, label_logging
from attention_index.util.timeutil import from_iso, to_iso

_DEFAULT_START = '2026-12-01T00:00:00Z'

# A profile is a set of defaults. `synthetic` is the seeded simulation; `live` is the
# free real sources. Any of the four can still be overridden one by one.
_PROFILES = {
    'synthetic': {
        'config': 'config',
        'sources': 'sources.yaml',
        'formulas': 'formulas',
        'formula': 'baseline_v1',
        'db': 'out/index.db',
        'feed': 'published',
    },
    'live': {
        'config': 'config/live',
        'sources': 'sources.yaml',
        'formulas': 'formulas/live',
        'formula': 'live_v1',
        'db': 'out/live.db',
        'feed': 'published_live',
    },
    # The live sources with Bluesky read from its stream, and a fast indicative value.
    'stream': {
        'config': 'config/live',
        'sources': 'sources_stream.yaml',
        'formulas': 'formulas/live',
        'formula': 'live_v1',
        'db': 'out/live_stream.db',
        'feed': 'published_stream',
    },
}


def _parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog='index')
    parser.add_argument(
        '--profile',
        choices=sorted(_PROFILES),
        default='synthetic',
        help='Sets the defaults for --config, --formulas, --db and the feed directory',
    )
    parser.add_argument('--db', help='SQLite database path')
    parser.add_argument('--config', help='Config directory')
    parser.add_argument('--sources', help='Sources file inside the config directory')
    parser.add_argument('--formulas', help='Formula directory')
    commands = parser.add_subparsers(dest='command', required=True)

    run = commands.add_parser('run', help='Run the pipeline on simulated time')
    run.add_argument('--start', default=_DEFAULT_START)
    run.add_argument('--days', type=float, default=7.0)
    run.add_argument('--formula', default='baseline_v1', help='Initial live formula')
    run.add_argument('--shadow', action='append', default=[], help='Shadow formula id')
    run.add_argument('--faults', help='Fault plan YAML')
    run.add_argument('--feed', help='Feed output directory')
    run.add_argument('--fresh', action='store_true', help='Delete the database and feed')

    replay = commands.add_parser('replay', help='Recompute and check published values')
    replay.add_argument('--run', type=int, action='append', help='Run id (default: all)')

    backtest = commands.add_parser('backtest', help='Compute formulas over stored data')
    backtest.add_argument('formula', nargs='+')
    backtest.add_argument('--from', dest='start', required=True)
    backtest.add_argument('--to', dest='end', required=True)

    compare = commands.add_parser('compare', help='Compare two runs')
    compare.add_argument('run_a', type=int)
    compare.add_argument('run_b', type=int)
    compare.add_argument('--jump-at', help='Time of a real jump, to measure response lag')
    compare.add_argument('--json', action='store_true')

    diff = commands.add_parser('diff', help='Show what changed between two formulas')
    diff.add_argument('formula_a')
    diff.add_argument('formula_b')

    register = commands.add_parser('register', help='Register a formula version')
    register.add_argument('path', help='Formula YAML file')
    register.add_argument('--live', action='store_true', help='Commit (default: dry run)')

    promote = commands.add_parser('promote', help='Make a formula live from a set time')
    promote.add_argument('formula')
    promote.add_argument('--effective-at', required=True)
    promote.add_argument('--notes')
    promote.add_argument('--live', action='store_true', help='Commit (default: dry run)')

    explain_cmd = commands.add_parser('explain', help='Trace one value to its raw inputs')
    explain_cmd.add_argument('artist')
    explain_cmd.add_argument('tick')
    explain_cmd.add_argument('--run', type=int, help='Run id (default: the live run)')
    explain_cmd.add_argument(
        '--payload', action='store_true', help='Include raw payloads'
    )

    commands.add_parser('runs', help='List runs, formulas and promotions')

    up = commands.add_parser(
        'up', help='Run collectors and a publisher as separate processes'
    )
    up.add_argument('--hours', type=float, default=1.0, help='Clock hours to run')
    up.add_argument('--collectors', type=int, default=1)
    up.add_argument(
        '--speed', type=float, default=1.0, help='Clock seconds per real second'
    )
    up.add_argument('--start', help='Clock time to start at (accelerated runs only)')
    up.add_argument('--formula', help='Initial live formula')
    up.add_argument('--shadow', action='append', default=[], help='Shadow formula id')
    up.add_argument('--faults', help='Fault plan YAML')
    up.add_argument('--feed', help='Feed output directory')
    up.add_argument('--fresh', action='store_true', help='Delete the database and feed')

    collect = commands.add_parser('collect', help='Run one collector process')
    collect.add_argument('--name', default='collector-1')
    collect.add_argument('--source', action='append', default=[], help='Only these')
    collect.add_argument('--until', help='Clock time to stop at')
    collect.add_argument('--faults', help='Fault plan YAML')

    publish = commands.add_parser('publish', help='Run one publisher process')
    publish.add_argument('--name', default='publisher-1')
    publish.add_argument('--until', help='Clock time to stop at')
    publish.add_argument('--formula', help='Initial live formula')
    publish.add_argument(
        '--shadow', action='append', default=[], help='Shadow formula id'
    )
    publish.add_argument('--feed', help='Feed output directory')

    commands.add_parser('status', help='Show processes, leases, jobs and latest ticks')

    fresh = commands.add_parser(
        'freshness', help='Report how old inputs are at each tick'
    )
    fresh.add_argument('--run', type=int, help='Run id (default: latest live run)')

    probe = commands.add_parser(
        'probe', help='Fetch each source once and print the result'
    )
    probe.add_argument('--source', help='Source id (default: all)')
    probe.add_argument('--artist', help='Artist id (default: all)')

    live = commands.add_parser('live', help='Run the pipeline on the real clock')
    live.add_argument('--hours', type=float, default=2.0)
    live.add_argument(
        '--once', action='store_true', help='Collect once, publish one tick'
    )
    live.add_argument('--formula', help='Initial live formula')
    live.add_argument('--feed', help='Feed output directory')

    fill = commands.add_parser('backfill', help='Write past observations (estimated)')
    fill.add_argument('--from', dest='start', required=True)
    fill.add_argument('--to', dest='end', required=True)
    fill.add_argument('--lag', type=int, default=120, help='Assumed arrival lag, seconds')

    return parser.parse_args(argv[1:])


def _open_store(path: str) -> Store:
    directory = posixpath.dirname(path)
    if directory:
        os.makedirs(directory, exist_ok=True)
    return Store(path)


def _remove_if_exists(path: str):
    if posixpath.exists(path):
        os.remove(path)


def _run(args, config) -> int:
    if args.fresh:
        for suffix in ('', '-wal', '-shm', '-journal'):
            _remove_if_exists(args.db + suffix)
        for name in ('ticks.jsonl', 'latest.json'):
            _remove_if_exists(posixpath.join(args.feed, name))
    store = _open_store(args.db)
    start = from_iso(args.start)
    end = start + datetime.timedelta(days=args.days)
    fault_plan = None
    if args.faults:
        fault_plan = load_fault_plan(args.faults)
    alerts = LogAlerts()
    summary = app.simulate(
        store,
        config,
        start,
        end,
        args.formula,
        alerts,
        formula_dir=args.formulas,
        shadow_ids=args.shadow,
        feed_dir=args.feed,
        fault_plan=fault_plan,
    )
    counts = store.conn.execute(
        'SELECT v.status, COUNT(*) FROM index_values v JOIN runs r ON r.run_id = '
        'v.run_id '
        "WHERE r.mode = 'LIVE' GROUP BY v.status ORDER BY v.status"
    ).fetchall()
    jobs = store.conn.execute(
        'SELECT status, COUNT(*) FROM jobs GROUP BY status ORDER BY status'
    ).fetchall()
    print(f'simulated {to_iso(summary.start)} to {to_iso(summary.end)} (synthetic data)')
    print(
        f'live runs: {list(summary.live_run_ids)}  shadow runs: '
        f'{list(summary.shadow_run_ids)}'
    )
    print(f'jobs by status: {dict(jobs)}')
    print(f'live ticks by status: {dict(counts)}')
    print(f'alerts raised: {len(summary.alerts)}')
    print(f'feed: {posixpath.join(args.feed, "ticks.jsonl")}')
    store.close()
    return 0


def _replay(args, config) -> int:
    store = _open_store(args.db)
    results = app.verify(store, config, args.run)
    failed = 0
    for result in results:
        record = runs.get_run(store, result.run_id)
        problems = result.replay_mismatches + result.snapshot_mismatches
        failed += problems
        print(
            f'run {result.run_id} {record.mode.value:<8} {record.formula_id:<20} '
            f'values checked: {result.values_checked:>5}  '
            f'replay mismatches: {result.replay_mismatches}  '
            f'snapshot mismatches: {result.snapshot_mismatches}'
        )
        for mismatch in result.mismatches[:10]:
            print(
                f'  {mismatch.kind} value {mismatch.value_id} {mismatch.artist} '
                f'{to_iso(mismatch.tick_at)}: {mismatch.detail}'
            )
    store.close()
    if failed:
        return 1
    return 0


def _backtest(args, config) -> int:
    store = _open_store(args.db)
    run_ids = app.backtest(
        store, config, args.formula, from_iso(args.start), from_iso(args.end), LogAlerts()
    )
    for formula_id, run_id in zip(args.formula, run_ids):
        print(f'{formula_id}: backtest run {run_id}')
    store.close()
    return 0


def _compare(args, config) -> int:
    store = _open_store(args.db)
    jump_at = None
    if args.jump_at:
        jump_at = from_iso(args.jump_at)
    artists = []
    for artist in config.artists:
        artists.append(artist.artist_id)
    result = compare_runs(store, args.run_a, args.run_b, artists, jump_at=jump_at)
    if args.json:
        print(json.dumps(result, indent=2, sort_keys=True))
    else:
        print(format_comparison(result))
    store.close()
    return 0


def _diff(args, config) -> int:
    specs = {}
    for spec in registry.load_all(args.formulas):
        specs[spec.formula_id] = spec
    for formula_id in (args.formula_a, args.formula_b):
        if formula_id not in specs:
            print(f"unknown formula '{formula_id}' in {args.formulas}", file=sys.stderr)
            return 2
    print(
        registry.format_diff(
            registry.diff_specs(specs[args.formula_a], specs[args.formula_b])
        )
    )
    return 0


def _register(args, config) -> int:
    store = _open_store(args.db)
    spec = registry.load_spec(args.path)
    result = registry.register(
        store, spec, Clock().wall_time(), live=args.live, config=config
    )
    mode = 'DRY RUN, nothing written (pass --live to commit)'
    if result.live:
        mode = 'committed'
    print(f'{spec.formula_id} hash {spec.formula_hash[:12]}: {result.action} [{mode}]')
    store.close()
    return 0


def _promote(args, config) -> int:
    store = _open_store(args.db)
    result = app.promote(
        store,
        config,
        args.formula,
        from_iso(args.effective_at),
        Clock().wall_time(),
        live=args.live,
        notes=args.notes,
    )
    mode = 'DRY RUN, nothing written (pass --live to commit)'
    if result.live:
        mode = 'committed'
    print(f'{result.formula_id} live from {to_iso(result.effective_at)} [{mode}]')
    print('level change if the switch happened at the latest published tick:')
    for artist in sorted(result.level_jump):
        jump = result.level_jump[artist]
        if jump is None:
            print(f'  {artist:<16} n/a')
        else:
            print(f'  {artist:<16} {jump:+.2f}')
    store.close()
    return 0


def _strip_payloads(trace):
    if isinstance(trace, dict):
        result = {}
        for key in trace:
            if key == 'payload':
                result[key] = '(omitted; pass --payload to include)'
            else:
                result[key] = _strip_payloads(trace[key])
        return result
    if isinstance(trace, list):
        result = []
        for item in trace:
            result.append(_strip_payloads(item))
        return result
    return trace


def _explain(args, config) -> int:
    store = _open_store(args.db)
    tick_at = from_iso(args.tick)
    sql = (
        'SELECT v.value_id FROM index_values v JOIN runs r ON r.run_id = v.run_id '
        'WHERE v.artist = ? AND v.tick_at = ? '
    )
    params = [args.artist, to_iso(tick_at)]
    if args.run is not None:
        sql += 'AND v.run_id = ? '
        params.append(args.run)
    else:
        sql += "AND r.mode = 'LIVE' "
    sql += 'ORDER BY v.revision DESC, v.value_id DESC LIMIT 1'
    row = store.conn.execute(sql, params).fetchone()
    if row is None:
        print('no published value for that artist and tick', file=sys.stderr)
        store.close()
        return 2
    trace = explain(store, row[0])
    if not args.payload:
        trace = _strip_payloads(trace)
    print(json.dumps(trace, indent=2, sort_keys=True))
    store.close()
    return 0


def _runs(args, config) -> int:
    store = _open_store(args.db)
    print('formulas:')
    for spec in registry.list_specs(store):
        parent = spec.parent_id
        if parent is None:
            parent = '-'
        print(f'  {spec.formula_id:<20} hash {spec.formula_hash[:12]}  parent {parent}')
    print('promotions:')
    for promotion in app.list_promotions(store):
        print(f'  {promotion["formula_id"]:<20} live from {promotion["effective_at"]}')
    print('runs:')
    for record in runs.list_runs(store):
        count = store.conn.execute(
            'SELECT COUNT(*) FROM index_values WHERE run_id = ?', (record.run_id,)
        ).fetchone()[0]
        print(
            f'  {record.run_id:>3} {record.mode.value:<8} {record.formula_id:<20} '
            f'values {count:>5}'
        )
    store.close()
    return 0


def _backfill(args, config) -> int:
    store = _open_store(args.db)
    written = backfill(store, config, from_iso(args.start), from_iso(args.end), args.lag)
    print(f'{written} collection slots written with estimated availability')
    store.close()
    return 0


def _until(args) -> datetime.datetime | None:
    if args.until is None:
        return None
    return from_iso(args.until)


def _collect(args, config) -> int:
    label_logging(args.name)
    store = _open_store(args.db)
    clock = open_clock(store)
    fault_plan = None
    if args.faults:
        fault_plan = load_fault_plan(args.faults)
    app.run_collector(
        store,
        config,
        clock,
        StoreAlerts(store, clock, args.name),
        args.name,
        until=_until(args),
        fault_plan=fault_plan,
        source_ids=args.source,
        sleep_seconds=_loop_sleep(clock, 0.2),
    )
    store.close()
    return 0


def _publish(args, config) -> int:
    label_logging(args.name)
    store = _open_store(args.db)
    clock = open_clock(store)
    start = clock.wall_time()
    app.register_all(store, config, args.formulas, start)
    app.ensure_initial_promotion(store, config, _formula(args), start)
    app.run_publisher(
        store,
        config,
        clock,
        StoreAlerts(store, clock, args.name),
        args.name,
        until=_until(args),
        feed_dir=args.feed,
        shadow_ids=args.shadow,
        sleep_seconds=_loop_sleep(clock, 0.1),
    )
    store.close()
    return 0


def _formula(args) -> str:
    if args.formula is not None:
        return args.formula
    return _PROFILES[args.profile]['formula']


# An accelerated clock needs a shorter pause between loop turns, or a whole tick
# interval of clock time could pass inside one pause.
def _loop_sleep(clock: Clock, seconds: float) -> float:
    return max(0.002, seconds / clock.speed)


def _child_command(args, command: str, name: str, until: str) -> list[str]:
    return [
        sys.executable,
        '-m',
        'attention_index.cli',
        '--profile',
        args.profile,
        '--db',
        args.db,
        '--config',
        args.config,
        '--sources',
        args.sources,
        '--formulas',
        args.formulas,
        command,
        '--name',
        name,
        '--until',
        until,
    ]


def _up(args, config) -> int:
    if args.fresh:
        for suffix in ('', '-wal', '-shm', '-journal'):
            _remove_if_exists(args.db + suffix)
        for name in ('ticks.jsonl', 'latest.json'):
            _remove_if_exists(posixpath.join(args.feed, name))
            _remove_if_exists(posixpath.join(args.feed, 'indicative', name))
    store = _open_store(args.db)

    # Everything shared is set up here, once, before any process starts: the clock all
    # of them will read, the formulas, and which formula is live.
    real_origin = Clock().system_time()
    clock_origin = real_origin.replace(microsecond=0)
    if args.speed != 1.0:
        clock_origin = from_iso(_DEFAULT_START)
        if args.start is not None:
            clock_origin = from_iso(args.start)
    latest = store.conn.execute('SELECT MAX(available_at) FROM observations').fetchone()[
        0
    ]
    if latest is not None and from_iso(latest) > clock_origin:
        print(
            f'{args.db} holds data up to {latest}, later than this run would start. '
            'Pass --fresh or use another --db.'
        )
        store.close()
        return 2
    save_clock(store, args.speed, real_origin, clock_origin)
    clock = open_clock(store)
    start = clock.wall_time()
    end = start + datetime.timedelta(hours=args.hours)
    app.register_all(store, config, args.formulas, start)
    app.ensure_initial_promotion(store, config, _formula(args), start)
    store.close()

    until = to_iso(end)
    specs = []
    for number in range(1, args.collectors + 1):
        name = f'collector-{number}'
        command = _child_command(args, 'collect', name, until)
        if args.faults:
            command.extend(['--faults', args.faults])
        specs.append(ChildSpec(name, tuple(command)))
    command = _child_command(args, 'publish', 'publisher-1', until)
    command.extend(['--feed', args.feed, '--formula', _formula(args)])
    for shadow in args.shadow:
        command.extend(['--shadow', shadow])
    specs.append(ChildSpec('publisher-1', tuple(command)))

    supervisor = Supervisor(specs)
    code = supervisor.run()

    store = _open_store(args.db)
    print(f'ran {to_iso(start)} to {until} with {args.collectors} collector(s)')
    for report in supervisor.reports():
        print(f'  {report.name:<14} restarts: {report.restarts}')
    _print_live_summary(store)
    store.close()
    return code


def _status(args, config) -> int:
    store = _open_store(args.db)
    print(format_status(store, open_clock(store)))
    store.close()
    return 0


def _print_live_summary(store: Store):
    counts = store.conn.execute(
        'SELECT v.status, COUNT(*) FROM index_values v JOIN runs r ON r.run_id = '
        'v.run_id '
        "WHERE r.mode = 'LIVE' GROUP BY v.status ORDER BY v.status"
    ).fetchall()
    jobs = store.conn.execute(
        'SELECT status, COUNT(*) FROM jobs GROUP BY status ORDER BY status'
    ).fetchall()
    print(f'jobs by status: {dict(jobs)}')
    print(f'live ticks by status (all time): {dict(counts)}')
    rows = store.conn.execute(
        'SELECT v.artist, v.tick_at, v.value, v.status, v.flags_json FROM index_values v '
        "JOIN runs r ON r.run_id = v.run_id WHERE r.mode = 'LIVE' AND v.tick_at = "
        '(SELECT MAX(v2.tick_at) FROM index_values v2 JOIN runs r2 ON r2.run_id = '
        'v2.run_id '
        "WHERE r2.mode = 'LIVE') ORDER BY v.artist"
    ).fetchall()
    for artist, tick_at, value, status, flags in rows:
        shown = 'no value'
        if value is not None:
            shown = f'{value:.2f}'
        print(f'  {artist:<15} {tick_at}  {shown:>9}  {status}  {flags}')


def _freshness(args, config) -> int:
    store = _open_store(args.db)
    print(format_freshness(freshness(store, args.run)))
    store.close()
    return 0


def _probe(args, config) -> int:
    now = Clock().wall_time()
    gate = OpenGate()
    failures = 0
    for source in config.sources:
        if args.source and source.source_id != args.source:
            continue
        if source.mode == 'stream':
            print(
                f'{source.source_id:<10} is a stream; it has nothing to fetch on demand'
            )
            continue
        adapter = load_adapter(source, config.artists, config.seed)
        for artist in config.artists:
            if args.artist and artist.artist_id != args.artist:
                continue
            label = f'{source.source_id:<10} {artist.artist_id:<15}'
            try:
                result = adapter.fetch(artist.artist_id, now, gate)
            except SourceError as error:
                failures += 1
                print(f'{label} ERROR    {type(error).__name__}: {error}')
                continue
            if result.status not in USABLE_STATUSES:
                failures += 1
            window = ''
            if result.window_end is not None:
                window = f'  data up to {to_iso(result.window_end)}'
            print(
                f'{label} {result.status.value:<8} '
                f'{result.latency.total_seconds():>5.2f}s  {result.metrics}{window}'
            )
            if result.detail:
                print(f'{"":<26} note: {result.detail}')
    if failures:
        return 1
    return 0


def _live(args, config) -> int:
    store = _open_store(args.db)
    alerts = LogAlerts()
    summary = app.run_live(
        store,
        config,
        args.hours,
        _formula(args),
        alerts,
        args.formulas,
        feed_dir=args.feed,
        once=args.once,
    )
    print(f'live run {to_iso(summary.start)} to {to_iso(summary.end)} (real data)')
    print(f'alerts raised: {len(summary.alerts)}')
    _print_live_summary(store)
    store.close()
    return 0


_COMMANDS = {
    'run': _run,
    'replay': _replay,
    'backtest': _backtest,
    'compare': _compare,
    'diff': _diff,
    'register': _register,
    'promote': _promote,
    'explain': _explain,
    'runs': _runs,
    'backfill': _backfill,
    'probe': _probe,
    'freshness': _freshness,
    'up': _up,
    'collect': _collect,
    'publish': _publish,
    'status': _status,
    'live': _live,
}


def _apply_profile(args: argparse.Namespace):
    defaults = _PROFILES[args.profile]
    for name in ('config', 'sources', 'formulas', 'db'):
        if getattr(args, name) is None:
            setattr(args, name, defaults[name])
    if hasattr(args, 'feed') and args.feed is None:
        args.feed = defaults['feed']


def _main(args: argparse.Namespace) -> int:
    _apply_profile(args)
    config = load_config(args.config, args.sources)
    return _COMMANDS[args.command](args, config)


def main():
    initialize_logging()
    args0 = _parse_args(sys.argv)
    sys.exit(_main(args0))


if __name__ == '__main__':
    main()

import datetime
import json

import pytest

from attention_index import app, formulas, registry, runs
from attention_index.adapters.base import load_adapter
from attention_index.alerts import LogAlerts
from attention_index.destination import JsonlDestination
from attention_index.interfaces import FetchResult, FormulaFunction
from attention_index.models import FormulaResult, ObsStatus, RunMode
from attention_index.ratelimit import SourceGate, SourceStates
from attention_index.runtime import Clock
from attention_index.scheduler import create_job
from attention_index.snapshot import snapshot
from attention_index.util.timeutil import to_iso, utc
from attention_index.worker import Worker
from tests.helpers import add_observation
from tests.test_publish_support import (
    ARTIST,
    LOG_SPEC,
    WEIGHTED_LOG,
    add_fresh_inputs,
    make_publisher,
    minutes,
)

# Each test here reproduces a defect found in an independent review. All are fixed, and
# these tests keep them fixed.

T = utc(2026, 12, 1, 12, 0)
RUN = 1
OTHER_RUN = 2


# Returns the given results one after the other, whatever is asked.
class _ScriptedAdapter:
    def __init__(self, results: list[FetchResult]):
        self._results = list(results)
        self._calls = 0

    @property
    def calls(self) -> int:
        return self._calls

    def fetch(self, artist, now, gate) -> FetchResult:
        result = self._results[self._calls]
        self._calls += 1
        return result


def _reddit_result(
    posts: int, upvotes: int, comments: int, latency_seconds: int = 2
) -> FetchResult:
    metrics = {
        'reddit_posts': posts,
        'reddit_upvotes': upvotes,
        'reddit_comments': comments,
    }
    return FetchResult(
        ObsStatus.OK,
        metrics,
        {'endpoint': 'search'},
        {'metrics': metrics},
        datetime.timedelta(seconds=latency_seconds),
        None,
    )


def _worker_with_reddit_adapter(store, config, clock, adapter) -> Worker:
    adapters = {}
    gates = {}
    for source in config.sources:
        adapters[source.source_id] = load_adapter(source, config.artists, config.seed)
        gates[source.source_id] = SourceGate(store, source, clock)
    adapters['reddit'] = adapter
    return Worker(store, config, clock, LogAlerts(), adapters, gates, SourceStates(store))


# worker.py, Worker._complete: the re-fetch is checked for suspicious zeros on its own,
# not against the zeros of the first response. A zero that appears only in the re-fetch
# was read once, yet it is stored as OK with the note 'confirmed by a re-fetch'.
def test_zero_that_appears_only_in_the_re_fetch_is_stored_as_confirmed(store, config):
    artist = 'charli_xcx'
    for metric in ('reddit_posts', 'reddit_upvotes', 'reddit_comments'):
        add_observation(store, artist, metric, 500, T - minutes(15), source='reddit')
    # First response: posts read 0. Re-fetch: posts are back, upvotes read 0.
    adapter = _ScriptedAdapter([_reddit_result(0, 900, 80), _reddit_result(140, 0, 80)])
    clock = Clock(T)
    worker = _worker_with_reddit_adapter(store, config, clock, adapter)
    job_id = create_job(store, config.source('reddit'), artist, T, T)

    worker.cycle()

    assert adapter.calls == 2
    rows = store.conn.execute(
        'SELECT metric, value, status, detail FROM observations WHERE job_id = ? '
        'ORDER BY metric',
        (job_id,),
    ).fetchall()
    assert len(rows) == 3
    for metric, value, status, detail in rows:
        # No metric read zero twice, so no zero may be stored as a usable number.
        assert not (status == 'OK' and value == 0.0), f'{metric}: {detail}'


# worker.py, Worker._complete: available_at is the fetch time plus the latency of the
# last response only. When a suspicious zero is fetched again, the time the first
# response took is dropped, so the row claims to have been available before both
# fetches could have finished, and a tick that falls in between uses it.
def test_re_fetched_observation_is_available_before_both_fetches_finished(store, config):
    artist = 'charli_xcx'
    slot = utc(2026, 12, 1, 12, 12)
    tick = utc(2026, 12, 1, 12, 15)
    previous = {}
    for metric in ('reddit_posts', 'reddit_upvotes', 'reddit_comments'):
        previous[metric] = add_observation(
            store, artist, metric, 500, slot - minutes(15), source='reddit'
        )
    # Each response takes 100 seconds, so the job has its answer at 12:15:20.
    adapter = _ScriptedAdapter(
        [_reddit_result(0, 0, 0, 100), _reddit_result(140, 900, 80, 100)]
    )
    worker = _worker_with_reddit_adapter(store, config, Clock(slot), adapter)
    create_job(store, config.source('reddit'), artist, slot, slot)

    worker.cycle()

    assert adapter.calls == 2
    seen = snapshot(store, artist, tick).observations['reddit_posts']
    assert seen.obs_id == previous['reddit_posts'].obs_id


# destination.py, JsonlDestination._remember: latest.json takes whatever record was
# written last. A revision of an old tick replaces the newest value of that artist.
def test_revision_of_an_old_tick_replaces_the_newest_value_in_latest_json(
    store, config, tmp_path
):
    add_fresh_inputs(store, ARTIST, T)
    add_fresh_inputs(store, ARTIST, T + minutes(15))
    feed = JsonlDestination(str(tmp_path))
    publisher, _ = make_publisher(store, config, [feed])
    first = publisher.publish_tick(RUN, LOG_SPEC, WEIGHTED_LOG, T)[0]
    publisher.publish_tick(RUN, LOG_SPEC, WEIGHTED_LOG, T + minutes(15))

    publisher.revise(first.value_id, 'correction', T + minutes(20))

    with open(feed.latest_path) as handle:
        latest = json.load(handle)
    assert latest[ARTIST]['tick_at'] == to_iso(T + minutes(15))
    # The same after a restart, when latest is rebuilt from ticks.jsonl.
    reloaded = JsonlDestination(str(tmp_path))
    add_fresh_inputs(store, 'charli_xcx', T + minutes(30))
    restarted, _ = make_publisher(store, config, [reloaded])
    restarted.publish_tick(RUN, LOG_SPEC, WEIGHTED_LOG, T + minutes(30))
    with open(reloaded.latest_path) as handle:
        latest = json.load(handle)
    assert latest[ARTIST]['tick_at'] != to_iso(T)


# publisher.py, Publisher.catch_up: run_ticks only ever catches up its own run, and the
# feed's high-water mark is one value_id for all runs. Rows of the previous live run that
# missed the feed are skipped for good once the new live run has written.
def test_crash_before_a_promotion_leaves_a_permanent_hole_in_the_feed(
    store, config, tmp_path
):
    add_fresh_inputs(store, ARTIST, T)
    add_fresh_inputs(store, ARTIST, T + minutes(15))
    directory = str(tmp_path)
    # The process dies after the database commit of tick T, before any feed write.
    crashed, _ = make_publisher(store, config, [])
    crashed.run_ticks(RUN, LOG_SPEC, WEIGHTED_LOG, [T], write_feeds=False)

    # It restarts, and the next tick belongs to a newly promoted formula's run.
    feed = JsonlDestination(directory)
    restarted, _ = make_publisher(store, config, [feed])
    restarted.publish_tick(OTHER_RUN, LOG_SPEC, WEIGHTED_LOG, T + minutes(15))
    restarted.catch_up()

    value_ids = []
    with open(feed.ticks_path) as handle:
        for line in handle:
            value_ids.append(json.loads(line)['value_id'])
    assert value_ids == [1, 2, 3, 4, 5, 6]


# destination.py, JsonlDestination._load_existing: a process that dies while appending
# leaves half a line at the end of ticks.jsonl. The feed then cannot be opened at all.
def test_half_written_feed_line_stops_the_publisher_from_restarting(
    store, config, tmp_path
):
    add_fresh_inputs(store, ARTIST, T)
    add_fresh_inputs(store, ARTIST, T + minutes(15))
    directory = str(tmp_path)
    feed = JsonlDestination(directory)
    publisher, _ = make_publisher(store, config, [feed])
    publisher.publish_tick(RUN, LOG_SPEC, WEIGHTED_LOG, T)
    with open(feed.ticks_path) as handle:
        complete = handle.read()
    lines = complete.splitlines()
    # The third record was cut off in the middle of the write.
    with open(feed.ticks_path, 'w') as handle:
        handle.write(lines[0] + '\n' + lines[1] + '\n' + lines[2][:40])

    restarted, _ = make_publisher(store, config, [JsonlDestination(directory)])
    restarted.publish_tick(RUN, LOG_SPEC, WEIGHTED_LOG, T + minutes(15))

    value_ids = []
    with open(feed.ticks_path) as handle:
        for line in handle:
            value_ids.append(json.loads(line)['value_id'])
    assert value_ids == [1, 2, 3, 4, 5, 6]


_SHIPPED_WEIGHTED_LOG = formulas.WEIGHTED_LOG


def _doubled(snapshot, prev_state, params) -> FormulaResult:
    result = _SHIPPED_WEIGHTED_LOG.compute(snapshot, prev_state, params)
    return FormulaResult(2.0 * result.value, result.components, result.state)


# app.py, backtest (also App._run_for, _level_jump and Publisher.revise): a registered
# spec is paired with whatever code its dotted path resolves to today. Only register()
# compares code_version. After a code change with the required version bump, values of
# the old formula id are computed by the new code and stored under the old hash.
def test_registered_formula_runs_changed_code_under_its_old_hash(
    store, config, monkeypatch
):
    spec = registry.load_spec('formulas/prompt_v1.yaml')
    registry.register(store, spec, T, live=True, config=config)
    add_fresh_inputs(store, ARTIST, T)
    changed = FormulaFunction(
        _SHIPPED_WEIGHTED_LOG.name, '2', _doubled, _SHIPPED_WEIGHTED_LOG.required_metrics
    )
    monkeypatch.setattr(formulas, 'WEIGHTED_LOG', changed)

    # The stored spec says code_version 1 and the code is at 2: this must be refused.
    with pytest.raises(registry.FormulaError):
        app.backtest(store, config, ['prompt_v1'], T, T + minutes(15), LogAlerts())


# app.py, find_or_create_run: a live run is found by formula id and hash alone. After a
# change of the staleness thresholds the run carries on, and its stored policy no longer
# describes the ticks written to it, so replay cannot know which thresholds applied.
def test_run_continues_under_changed_thresholds_with_the_old_policy_recorded(
    store, config
):
    spec = registry.load_spec('formulas/prompt_v1.yaml')
    registry.register(store, spec, T, live=True, config=config)
    first = app.find_or_create_run(store, config, spec, RunMode.LIVE, T, T)

    sources = []
    for source in config.sources:
        if source.source_id == 'reddit':
            source = source._replace(halt_after_seconds=7200)
        sources.append(source)
    changed = config._replace(sources=tuple(sources))
    second = app.find_or_create_run(
        store, changed, spec, RunMode.LIVE, T + minutes(15), T + minutes(15)
    )

    policy = runs.get_run(store, second).policy
    assert policy['reddit']['halt_after_seconds'] == 7200
    assert runs.get_run(store, first).policy['reddit']['halt_after_seconds'] == 3600

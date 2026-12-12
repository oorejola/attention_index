import datetime
import math

from attention_index.alerts import LogAlerts
from attention_index.destination import SqliteDestination
from attention_index.interfaces import FormulaFunction, FormulaSpec
from attention_index.models import FormulaResult, Snapshot
from attention_index.publisher import Publisher
from attention_index.runtime import Clock
from attention_index.util.jsonutil import canonical_json, sha256_hex
from attention_index.util.timeutil import from_iso, to_iso, utc
from tests.helpers import add_observation

# Shared pieces for the test_publish_* files: two small formulas and a data seeder.
# This file holds no tests of its own.

ARTIST = 'bad_bunny'
OTHER_ARTIST = 'charli_xcx'
DAY0 = utc(2026, 12, 1)
WEIGHTS = {'youtube_views': 0.5, 'reddit_posts': 0.3, 'spotify_followers': 0.2}


def minutes(count: int) -> datetime.timedelta:
    return datetime.timedelta(minutes=count)


def hours(count: int) -> datetime.timedelta:
    return datetime.timedelta(hours=count)


def _required(params: dict) -> frozenset:
    return frozenset(params['weights'])


def _weighted_log(snapshot: Snapshot, params: dict) -> tuple[float, dict]:
    components = {}
    total = 0.0
    for metric in sorted(params['weights']):
        part = params['weights'][metric] * math.log(
            1 + snapshot.observations[metric].value
        )
        components[metric] = 100 * part
        total += part
    return 100 * total, components


def _compute_weighted_log(snapshot: Snapshot, prev_state: dict, params: dict):
    value, components = _weighted_log(snapshot, params)
    return FormulaResult(value, components, {})


# Smooths the weighted-log value with an EMA whose weight depends on the real time since
# the last computed tick. The last tick time is kept in state so tests can check it.
def _compute_ema(snapshot: Snapshot, prev_state: dict, params: dict):
    raw, components = _weighted_log(snapshot, params)
    elapsed = 0
    ema = raw
    if 'ema' in prev_state:
        last_tick = from_iso(prev_state['last_tick'])
        elapsed = int((snapshot.as_of - last_tick).total_seconds())
        alpha = 1 - math.exp(-elapsed * math.log(2) / params['half_life_seconds'])
        ema = prev_state['ema'] + alpha * (raw - prev_state['ema'])
    state = {
        'ema': ema,
        'last_tick': to_iso(snapshot.as_of),
        'elapsed_seconds': elapsed,
        'ticks': prev_state.get('ticks', 0) + 1,
    }
    return FormulaResult(ema, components, state)


WEIGHTED_LOG = FormulaFunction('weighted_log', '1', _compute_weighted_log, _required)
EMA = FormulaFunction('ema', '1', _compute_ema, _required)


def make_spec(formula_id: str, function: FormulaFunction, params: dict) -> FormulaSpec:
    formula_hash = sha256_hex(
        canonical_json([function.name, function.code_version, params])
    )
    return FormulaSpec(
        formula_id,
        'tests.test_publish_support.' + function.name.upper(),
        function.code_version,
        params,
        None,
        'tests',
        None,
        formula_hash,
    )


LOG_SPEC = make_spec('log_v1', WEIGHTED_LOG, {'weights': WEIGHTS})
EMA_SPEC = make_spec('ema_v1', EMA, {'weights': WEIGHTS, 'half_life_seconds': 3600})


def expected_log_value(youtube: float, reddit: float, spotify: float) -> float:
    total = 0.0
    values = {
        'youtube_views': youtube,
        'reddit_posts': reddit,
        'spotify_followers': spotify,
    }
    for metric in sorted(WEIGHTS):
        total += WEIGHTS[metric] * math.log(1 + values[metric])
    return 100 * total


def make_publisher(store, config, feeds=None, now=None):
    if feeds is None:
        feeds = []
    if now is None:
        now = DAY0 + datetime.timedelta(days=30)
    alerts = LogAlerts()
    destinations = [SqliteDestination(store)]
    destinations.extend(feeds)
    return Publisher(store, config, Clock(now), destinations, alerts), alerts


# Fresh values for all three metrics as seen from tick T: reddit measured 3 minutes
# before, youtube 5 minutes before, spotify 10 minutes before.
def add_fresh_inputs(store, artist, tick_at, youtube=5000, reddit=40, spotify=1000000):
    return {
        'youtube_views': add_observation(
            store, artist, 'youtube_views', youtube, tick_at - minutes(5)
        ),
        'reddit_posts': add_observation(
            store, artist, 'reddit_posts', reddit, tick_at - minutes(3)
        ),
        'spotify_followers': add_observation(
            store, artist, 'spotify_followers', spotify, tick_at - minutes(10)
        ),
    }


def _in_gap(moment, gaps) -> bool:
    for gap_start, gap_end in gaps:
        if gap_start <= moment < gap_end:
            return True
    return False


# Two days of collections on the real cadences, with deterministic values and holes:
#   - spotify first arrives at 06:00 on day 0, so the first ticks are NOT_READY
#   - reddit misses single collections (CARRIED) and a 3 hour stretch (HALTED)
#   - youtube misses two hourly collections (CARRIED)
# Returns the publish ticks covering the two days.
def seed_two_days(store, artist, scale=1):
    end = DAY0 + datetime.timedelta(days=2)
    reddit_gaps = (
        (DAY0 + hours(9), DAY0 + hours(9) + minutes(15)),
        (DAY0 + hours(14), DAY0 + hours(17)),
        (DAY0 + hours(30), DAY0 + hours(30) + minutes(30)),
    )
    youtube_gaps = ((DAY0 + hours(20), DAY0 + hours(22)),)

    index = 0
    slot = DAY0
    while slot < end:
        if not _in_gap(slot, reddit_gaps):
            value = scale * (30 + (index * 37) % 23)
            add_observation(store, artist, 'reddit_posts', value, slot - minutes(3))
        index += 1
        slot += minutes(15)

    index = 0
    slot = DAY0
    while slot < end:
        if not _in_gap(slot, youtube_gaps):
            value = scale * (4000 + (index * 911) % 1700)
            add_observation(store, artist, 'youtube_views', value, slot - minutes(5))
        index += 1
        slot += hours(1)

    add_observation(store, artist, 'spotify_followers', scale * 1000000, DAY0 + hours(6))
    add_observation(
        store,
        artist,
        'spotify_followers',
        scale * 1000400,
        DAY0 + hours(24) - minutes(10),
    )

    ticks = []
    tick_at = DAY0
    while tick_at < end:
        ticks.append(tick_at)
        tick_at += minutes(15)
    return ticks

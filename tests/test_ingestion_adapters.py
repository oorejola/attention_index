import datetime
import json
import math

import pytest

from attention_index.adapters.base import load_adapter, validate_metrics
from attention_index.interfaces import QuotaExhausted, RateLimited
from attention_index.models import ObsStatus
from attention_index.ratelimit import OpenGate, SourceGate, quota_window_start
from attention_index.runtime import Clock
from attention_index.util.timeutil import from_iso, utc
from tests.test_ingestion_common import (
    at,
    query,
    run_until,
    start_harness,
    with_source,
)

NOW = utc(2026, 12, 2, 12, 55)


class _CountingGate:
    def __init__(self):
        self._calls = []

    @property
    def calls(self) -> list[str]:
        return list(self._calls)

    def acquire(self, kind: str):
        self._calls.append(kind)


def _adapter(config, source_id: str, seed: int | None = None):
    if seed is None:
        seed = config.seed
    return load_adapter(config.source(source_id), config.artists, seed)


def test_adapters_are_a_pure_function_of_seed_artist_and_time(config):
    for source in config.sources:
        first = _adapter(config, source.source_id)
        second = _adapter(config, source.source_id)
        other_seed = _adapter(config, source.source_id, config.seed + 1)
        for artist in config.artists:
            result = first.fetch(artist.artist_id, NOW, OpenGate())
            # Same instance again, after a fetch at another time: no state is carried.
            first.fetch(artist.artist_id, NOW + datetime.timedelta(hours=5), OpenGate())
            assert first.fetch(artist.artist_id, NOW, OpenGate()) == result
            assert second.fetch(artist.artist_id, NOW, OpenGate()) == result
            different = other_seed.fetch(artist.artist_id, NOW, OpenGate())
            assert different.payload != result.payload
            assert different.metrics != result.metrics


def test_payload_recomputes_to_the_metrics_and_matches_the_schema(config):
    for source in config.sources:
        adapter = _adapter(config, source.source_id)
        for artist in config.artists:
            result = adapter.fetch(artist.artist_id, NOW, OpenGate())
            assert result.status in (ObsStatus.OK, ObsStatus.TRUNCATED)
            assert validate_metrics(source.metrics, result.metrics) is None
            # Through JSON, as it would come back out of raw_responses.
            payload = json.loads(json.dumps(result.payload))
            assert adapter.metrics_from_payload(payload) == result.metrics


def test_stored_raw_payloads_recompute_to_the_stored_observations(store, config):
    harness = start_harness(store, config)
    run_until(harness, at(2))
    checked = 0
    for source in config.sources:
        adapter = _adapter(config, source.source_id)
        rows = query(
            store,
            'SELECT o.metric, o.value, r.payload_json FROM observations o '
            'JOIN raw_responses r ON r.raw_id = o.raw_id WHERE o.source = ?',
            (source.source_id,),
        )
        for metric, value, payload_json in rows:
            recomputed = adapter.metrics_from_payload(json.loads(payload_json))
            assert float(recomputed[metric]) == value
            checked += 1
    # 8 Reddit slots * 9 rows + 2 YouTube slots * 12 rows. Spotify is not due yet.
    assert checked == 96


def test_youtube_pages_cost_one_search_each_and_a_page_limit_truncates(config):
    gate = _CountingGate()
    result = _adapter(config, 'youtube').fetch('bad_bunny', NOW, gate)
    assert gate.calls == ['search', 'stats']
    assert result.status == ObsStatus.TRUNCATED
    assert result.metrics['youtube_videos'] == 50
    assert result.payload['total_results'] > 50
    assert len(result.payload['videos']) == 50

    # An artist with fewer videos than one page is complete.
    small = _adapter(config, 'youtube').fetch('cameron_winter', NOW, _CountingGate())
    assert small.status == ObsStatus.OK
    assert small.metrics['youtube_videos'] == small.payload['total_results']

    # With enough pages everything is returned, and the capped total was a lower bound.
    wide = with_source(config, 'youtube', options={'page_size': 50, 'max_pages': 20})
    gate = _CountingGate()
    full = _adapter(wide, 'youtube').fetch('bad_bunny', NOW, gate)
    assert full.status == ObsStatus.OK
    assert full.metrics['youtube_videos'] == result.payload['total_results']
    assert gate.calls.count('search') == math.ceil(full.metrics['youtube_videos'] / 50)
    assert gate.calls.count('stats') == 1
    assert 0 < result.metrics['youtube_views'] < full.metrics['youtube_views']


def test_youtube_videos_keep_their_identity_and_only_grow(config):
    wide = with_source(config, 'youtube', options={'page_size': 50, 'max_pages': 20})
    adapter = _adapter(wide, 'youtube')
    before = adapter.fetch('charli_xcx', NOW, OpenGate())
    after = adapter.fetch('charli_xcx', NOW + datetime.timedelta(hours=1), OpenGate())
    earlier = {}
    for row in before.payload['videos']:
        earlier[row[0]] = row
    shared = 0
    for row in after.payload['videos']:
        if row[0] in earlier:
            shared += 1
            assert row[1] == earlier[row[0]][1]
            assert row[2] >= earlier[row[0]][2]
    assert shared > 50
    window_start = NOW - datetime.timedelta(days=1)
    for row in before.payload['videos']:
        published = from_iso(row[1])
        assert window_start < published <= NOW


def test_reddit_pages_until_no_continuation_token_and_the_cap_truncates(config):
    gate = _CountingGate()
    result = _adapter(config, 'reddit').fetch('bad_bunny', NOW, gate)
    posts = result.metrics['reddit_posts']
    assert result.status == ObsStatus.OK
    assert posts > 200
    assert gate.calls == ['listing'] * math.ceil(posts / 100)
    pages = result.payload['pages']
    assert pages[-1]['after'] is None
    for page in pages[:-1]:
        assert page['after'] is not None
        assert len(page['posts']) == 100

    capped = with_source(config, 'reddit', options={'page_size': 100, 'result_cap': 200})
    gate = _CountingGate()
    truncated = _adapter(capped, 'reddit').fetch('bad_bunny', NOW, gate)
    assert truncated.status == ObsStatus.TRUNCATED
    assert truncated.metrics['reddit_posts'] == 200
    assert gate.calls == ['listing', 'listing']


def test_breakout_event_multiplies_youtube_and_reddit_activity(config):
    # The event in config/artists.yaml runs from 2026-12-04T14:00Z for 18 hours.
    before = utc(2026, 12, 4, 12)
    during = utc(2026, 12, 5, 8)
    wide = with_source(config, 'youtube', options={'page_size': 50, 'max_pages': 50})
    reddit = _adapter(config, 'reddit')
    youtube = _adapter(wide, 'youtube')
    for adapter, metric in ((reddit, 'reddit_posts'), (youtube, 'youtube_videos')):
        quiet = adapter.fetch('charli_xcx', before, OpenGate()).metrics[metric]
        busy = adapter.fetch('charli_xcx', during, OpenGate()).metrics[metric]
        assert busy > 2 * quiet
        # An artist without an event stays level.
        calm_a = adapter.fetch('bad_bunny', before, OpenGate()).metrics[metric]
        calm_b = adapter.fetch('bad_bunny', during, OpenGate()).metrics[metric]
        assert calm_b < 1.5 * calm_a


def test_spotify_followers_grow_at_the_configured_rate(config):
    adapter = _adapter(config, 'spotify')
    for artist in config.artists:
        day1 = adapter.fetch(artist.artist_id, utc(2026, 12, 1, 23, 50), OpenGate())
        day7 = adapter.fetch(artist.artist_id, utc(2026, 12, 7, 23, 50), OpenGate())
        growth = artist.synthetic['spotify_daily_growth']
        ratio = day7.metrics['spotify_followers'] / day1.metrics['spotify_followers']
        assert ratio == pytest.approx((1 + growth) ** 6, rel=0.001)
        assert day1.payload['followers']['total'] == day1.metrics['spotify_followers']


def test_validate_metrics_rejects_missing_wrong_type_negative_and_nan():
    declared = {'a': 'int', 'b': 'float'}
    assert validate_metrics(declared, {'a': 1, 'b': 2.5}) is None
    assert validate_metrics(declared, {'a': 0, 'b': 3, 'extra': 'ignored'}) is None
    assert 'missing' in validate_metrics(declared, {'a': 1})
    assert 'type str' in validate_metrics(declared, {'a': '1', 'b': 2.5})
    assert 'type float' in validate_metrics(declared, {'a': 1.0, 'b': 2.5})
    assert 'type bool' in validate_metrics(declared, {'a': True, 'b': 2.5})
    assert 'type NoneType' in validate_metrics(declared, {'a': None, 'b': 2.5})
    assert 'negative' in validate_metrics(declared, {'a': -1, 'b': 2.5})
    assert 'finite' in validate_metrics(declared, {'a': 1, 'b': float('nan')})
    assert 'finite' in validate_metrics(declared, {'a': 1, 'b': float('inf')})


def test_token_bucket_is_shared_persisted_and_refills_with_the_clock(store, config):
    youtube = config.source('youtube')
    clock = Clock(at(9))
    gate = SourceGate(store, youtube, clock)
    for _ in range(youtube.rate_per_minute):
        gate.acquire('stats')
    with pytest.raises(RateLimited) as caught:
        gate.acquire('stats')
    assert caught.value.retry_after_seconds == 1

    # A second gate on the same database sees the same empty bucket.
    other = SourceGate(store, youtube, clock)
    with pytest.raises(RateLimited):
        other.acquire('stats')

    # Reddit has its own bucket.
    SourceGate(store, config.source('reddit'), clock).acquire('listing')

    clock.measure_time(at(9, 0, 2))
    other.acquire('stats')
    other.acquire('stats')
    with pytest.raises(RateLimited):
        gate.acquire('stats')
    # Refused calls are not counted against the daily quota.
    assert gate.quota_usage() == {'search': 0, 'stats': youtube.rate_per_minute + 2}


def test_daily_quota_is_checked_before_the_call_and_resets_at_the_reset_hour(
    store, config
):
    limited = with_source(config, 'youtube', quotas={'search': 2, 'stats': 100})
    youtube = limited.source('youtube')
    clock = Clock(at(7, 30))
    gate = SourceGate(store, youtube, clock)
    assert quota_window_start(clock.now, 8) == utc(2026, 11, 30, 8)
    gate.acquire('search')
    gate.acquire('search')
    with pytest.raises(QuotaExhausted) as caught:
        gate.acquire('search')
    assert caught.value.reset_at == at(8)
    # Other kinds have their own budget.
    gate.acquire('stats')
    assert gate.quota_usage() == {'search': 2, 'stats': 1}

    clock.measure_time(at(8))
    gate.acquire('search')
    assert gate.quota_usage() == {'search': 1, 'stats': 0}

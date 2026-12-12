import datetime
import json
import posixpath

import pytest

from attention_index.adapters.base import load_adapter, validate_metrics
from attention_index.adapters.http import HttpClient, HttpResponse
from attention_index.adapters.youtube_rss import YouTubeRss, metrics_from_payload
from attention_index.config import load_config
from attention_index.interfaces import PermanentError, RateLimited, TransientError
from attention_index.models import ObsStatus
from attention_index.util.timeutil import utc

_FIXTURES = posixpath.join(posixpath.dirname(__file__), 'fixtures')
_FEED_URL = 'https://www.youtube.com/feeds/videos.xml?channel_id=UCmBA_wu8xGg1OfOkfW13Q0Q'
# The four entries of the fixture, added by hand.
_VIEWS = 1224368 + 53922455 + 19639845 + 179057340
_RATINGS = 59075 + 288322 + 284138 + 1243240
NOW = utc(2026, 12, 12, 13, 0)


class _CountingGate:
    def __init__(self):
        self._calls = []

    @property
    def calls(self) -> list[str]:
        return list(self._calls)

    def acquire(self, kind: str):
        self._calls.append(kind)


class _FakeTransport:
    def __init__(self, body: bytes, status: int = 200, headers: dict | None = None):
        if headers is None:
            headers = {}
        self._body = body
        self._status = status
        self._headers = headers
        self._urls = []
        self._user_agents = []

    @property
    def urls(self) -> list[str]:
        return list(self._urls)

    @property
    def user_agents(self) -> list[str]:
        return list(self._user_agents)

    def __call__(self, url: str, headers: dict, timeout_seconds: float) -> HttpResponse:
        self._urls.append(url)
        self._user_agents.append(headers['User-Agent'])
        return HttpResponse(self._status, self._headers, self._body, 0.25)


def _fixture(name: str) -> bytes:
    with open(posixpath.join(_FIXTURES, name), 'rb') as handle:
        return handle.read()


def _adapter(transport) -> YouTubeRss:
    config = load_config('config/live')
    client = HttpClient(transport=transport)
    return YouTubeRss(config.source('youtube'), config.artists, config.seed, client)


def _fetch(body: bytes, now: datetime.datetime = NOW):
    transport = _FakeTransport(body)
    gate = _CountingGate()
    result = _adapter(transport).fetch('bad_bunny', now, gate)
    return result, transport, gate


def _feed_bytes() -> bytes:
    return _fixture('youtube_rss_bad_bunny.xml')


def test_metrics_match_hand_computed_values():
    result, transport, _ = _fetch(_feed_bytes())
    assert result.status == ObsStatus.OK
    assert result.detail is None
    assert result.window_end is None
    assert result.metrics == {
        'youtube_channel_views': _VIEWS,
        'youtube_channel_ratings': _RATINGS,
        'youtube_uploads_24h': 0,
    }
    assert transport.urls == [_FEED_URL]
    assert transport.user_agents == ['attention-index-prototype/0.1']
    assert result.request == {
        'url': 'https://www.youtube.com/feeds/videos.xml',
        'params': {'channel_id': 'UCmBA_wu8xGg1OfOkfW13Q0Q'},
    }


def test_metrics_satisfy_declared_schema():
    config = load_config('config/live')
    result, _, _ = _fetch(_feed_bytes())
    assert validate_metrics(config.source('youtube').metrics, result.metrics) is None
    assert sorted(result.metrics) == sorted(config.source('youtube').metrics)
    for value in result.metrics.values():
        assert type(value) is int


def test_payload_holds_entries_and_round_trips():
    result, _, _ = _fetch(_feed_bytes())
    entries = result.payload['entries']
    assert len(entries) == 4
    assert entries[0] == {
        'video_id': 'QeaX_VTQg_w',
        'title': 'Super Bowl LX. Bay Area. Feb 8. #AppleMusicHalftime',
        'published': '2025-09-29T02:05:53Z',
        'updated': '2026-11-30T09:14:28Z',
        'views': 1224368,
        'ratings': 59075,
    }
    assert result.payload['fetched_at'] == '2026-12-12T13:00:00Z'
    assert metrics_from_payload(result.payload) == result.metrics
    stored = json.loads(json.dumps(result.payload))
    assert metrics_from_payload(stored) == result.metrics
    adapter = _adapter(_FakeTransport(b''))
    assert adapter.metrics_from_payload(stored) == result.metrics


def test_gate_acquired_once_per_call():
    result, transport, gate = _fetch(_feed_bytes())
    assert gate.calls == ['feed']
    assert len(transport.urls) == 1
    assert result.latency == datetime.timedelta(seconds=0.25)


def test_gate_refusal_prevents_the_call():
    class _ClosedGate:
        def acquire(self, kind: str):
            raise RateLimited(30)

    transport = _FakeTransport(_feed_bytes())
    with pytest.raises(RateLimited):
        _adapter(transport).fetch('bad_bunny', NOW, _ClosedGate())
    assert transport.urls == []


# The newest entry was published 2025-09-29T02:05:53Z, the next 2025-08-23T18:00:02Z.
@pytest.mark.parametrize(
    'now, expected',
    [
        (utc(2025, 9, 29, 12, 0), 1),
        (utc(2025, 9, 29, 2, 5, 53), 1),
        # Not published yet at this moment.
        (utc(2025, 9, 29, 2, 5, 52), 0),
        (utc(2025, 9, 30, 2, 5, 52), 1),
        # Exactly 24 hours old is outside the window.
        (utc(2025, 9, 30, 2, 5, 53), 0),
        (utc(2025, 8, 24, 0, 0), 1),
        (utc(2026, 12, 12, 13, 0), 0),
    ],
)
def test_uploads_24h_depends_on_now(now, expected):
    result, _, _ = _fetch(_feed_bytes(), now)
    assert result.metrics['youtube_uploads_24h'] == expected
    assert result.metrics['youtube_channel_views'] == _VIEWS
    assert metrics_from_payload(result.payload) == result.metrics


def test_two_uploads_in_window():
    body = _feed_bytes().replace(
        b'<published>2025-08-23T18:00:02+00:00</published>',
        b'<published>2025-09-28T20:00:00-04:00</published>',
    )
    result, _, _ = _fetch(body, utc(2025, 9, 29, 12, 0))
    assert result.payload['entries'][1]['published'] == '2025-09-29T00:00:00Z'
    assert result.metrics['youtube_uploads_24h'] == 2


def _assert_invalid(result, detail_part: str):
    assert result.status == ObsStatus.INVALID
    assert result.metrics == {}
    assert detail_part in result.detail
    assert 'unparsed_body' in result.payload
    assert result.window_end is None
    assert result.latency == datetime.timedelta(seconds=0.25)


def test_malformed_xml_is_invalid():
    result, _, gate = _fetch(b'<feed><entry></feed')
    _assert_invalid(result, 'not XML')
    assert gate.calls == ['feed']


def test_html_block_page_is_invalid():
    result, _, _ = _fetch(b'<html><body>Sorry, unusual traffic</body></html>')
    _assert_invalid(result, 'root element is html')
    assert 'unusual traffic' in result.payload['unparsed_body']


# The real answer for channel UCmU3DZhJ08_W6hh7Pf3zurw on 2026-12-12: a feed header
# and no entries.
def test_feed_without_entries_is_invalid():
    result, _, _ = _fetch(_fixture('youtube_rss_charli_xcx_empty.xml'))
    _assert_invalid(result, 'feed has no entries')


def test_entry_missing_statistics_is_invalid():
    body = _feed_bytes().replace(b'<media:statistics views="53922455"/>', b'')
    assert body != _feed_bytes()
    result, _, _ = _fetch(body)
    _assert_invalid(result, 'entry 1 has no media:group/media:community/media:statistics')


def test_entry_missing_star_rating_is_invalid():
    body = _feed_bytes().replace(
        b'<media:starRating count="59075" average="5.00" min="1" max="5"/>', b''
    )
    result, _, _ = _fetch(body)
    _assert_invalid(result, 'entry 0 has no media:group/media:community/media:starRating')


def test_entry_missing_community_is_invalid():
    body = _feed_bytes()
    start = body.index(b'<media:community>')
    end = body.index(b'</media:community>') + len(b'</media:community>')
    result, _, _ = _fetch(body[:start] + body[end:])
    _assert_invalid(result, 'entry 0 has no')


def test_non_numeric_views_is_invalid():
    body = _feed_bytes().replace(b'views="1224368"', b'views="1.2M"')
    result, _, _ = _fetch(body)
    _assert_invalid(result, "views='1.2M'")


def test_unreadable_published_is_invalid():
    body = _feed_bytes().replace(
        b'<published>2025-09-29T02:05:53+00:00</published>',
        b'<published>yesterday</published>',
    )
    result, _, _ = _fetch(body)
    _assert_invalid(result, "atom:published='yesterday'")


def test_429_raises_rate_limited():
    transport = _FakeTransport(b'slow down', 429, {'retry-after': '120'})
    gate = _CountingGate()
    with pytest.raises(RateLimited) as raised:
        _adapter(transport).fetch('bad_bunny', NOW, gate)
    assert raised.value.retry_after_seconds == 120
    assert gate.calls == ['feed']


def test_503_raises_transient_error():
    transport = _FakeTransport(b'unavailable', 503)
    with pytest.raises(TransientError):
        _adapter(transport).fetch('bad_bunny', NOW, _CountingGate())


def test_404_raises_permanent_error():
    transport = _FakeTransport(b'not found', 404)
    with pytest.raises(PermanentError):
        _adapter(transport).fetch('bad_bunny', NOW, _CountingGate())


def test_unknown_artist_raises_before_any_call():
    transport = _FakeTransport(_feed_bytes())
    gate = _CountingGate()
    with pytest.raises(PermanentError):
        _adapter(transport).fetch('nobody', NOW, gate)
    assert gate.calls == []
    assert transport.urls == []


def test_loads_through_load_adapter():
    config = load_config('config/live')
    adapter = load_adapter(config.source('youtube'), config.artists, config.seed)
    assert isinstance(adapter, YouTubeRss)
    assert adapter.source.source_id == 'youtube'

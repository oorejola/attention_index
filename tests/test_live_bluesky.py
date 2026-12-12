import datetime
import json
import posixpath
import urllib.parse

import pytest

from attention_index.adapters.base import load_adapter, validate_metrics
from attention_index.adapters.bluesky import (
    SEARCH_URL,
    Bluesky,
    metrics_from_payload,
    parse_created_at,
)
from attention_index.adapters.http import HttpClient, HttpResponse
from attention_index.config import load_config
from attention_index.interfaces import PermanentError, RateLimited, TransientError
from attention_index.models import ObsStatus
from attention_index.util.timeutil import UTC, utc

NOW = utc(2026, 12, 12, 18, 40)
FIXTURE = posixpath.join('tests', 'fixtures', 'bluesky_search_charli_xcx.json')
ZERO = {
    'bluesky_posts': 0,
    'bluesky_likes': 0,
    'bluesky_reposts': 0,
    'bluesky_replies': 0,
}


class _CountingGate:
    def __init__(self):
        self._calls = []

    @property
    def calls(self) -> list[str]:
        return list(self._calls)

    def acquire(self, kind: str):
        self._calls.append(kind)


# Answers each call with the next prepared item. An exception instance is raised.
class _FakeTransport:
    def __init__(self, answers: list):
        self._answers = list(answers)
        self._urls = []
        self._headers = []

    @property
    def urls(self) -> list[str]:
        return list(self._urls)

    @property
    def headers(self) -> list[dict]:
        return list(self._headers)

    @property
    def params(self) -> list[dict]:
        result = []
        for url in self._urls:
            query = urllib.parse.urlsplit(url).query
            result.append(dict(urllib.parse.parse_qsl(query)))
        return result

    def __call__(self, url: str, headers: dict, timeout_seconds: float) -> HttpResponse:
        self._urls.append(url)
        self._headers.append(dict(headers))
        if not self._answers:
            raise AssertionError(f'unexpected call {len(self._urls)}: {url}')
        answer = self._answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer


def _response(body, elapsed: float = 0.25, status: int = 200, headers=None):
    if headers is None:
        headers = {}
    if isinstance(body, bytes):
        raw = body
    else:
        raw = json.dumps(body).encode('utf-8')
    return HttpResponse(status, headers, raw, elapsed)


def _stamp(moment: datetime.datetime) -> str:
    return moment.astimezone(UTC).strftime('%Y-%m-%dT%H:%M:%S.%f')[:-3] + 'Z'


def _post(name: str, created, likes: int = 1, reposts: int = 0, replies: int = 0):
    if isinstance(created, datetime.datetime):
        created = _stamp(created)
    return {
        'uri': f'at://did:plc:test/app.bsky.feed.post/{name}',
        'cid': f'cid-{name}',
        'record': {'$type': 'app.bsky.feed.post', 'createdAt': created, 'text': 'x'},
        'likeCount': likes,
        'repostCount': reposts,
        'replyCount': replies,
        'quoteCount': 0,
    }


def _page(posts: list, cursor: str | None = None) -> dict:
    body = {'posts': posts}
    if cursor is not None:
        body['cursor'] = cursor
    return body


def _ago(**kwargs) -> datetime.datetime:
    return NOW - datetime.timedelta(**kwargs)


def _live_config():
    return load_config('config/live')


def _adapter(answers: list, max_pages: int | None = None):
    config = _live_config()
    source = config.source('bluesky')
    if max_pages is not None:
        options = dict(source.options)
        options['max_pages'] = max_pages
        source = source._replace(options=options)
    transport = _FakeTransport(answers)
    adapter = Bluesky(
        source, config.artists, config.seed, HttpClient(transport=transport)
    )
    return adapter, transport


def _fetch(answers: list, max_pages: int | None = None):
    adapter, transport = _adapter(answers, max_pages)
    gate = _CountingGate()
    result = adapter.fetch('charli_xcx', NOW, gate)
    return result, transport, gate


def _uris(result) -> list[str]:
    names = []
    for post in result.payload['posts']:
        names.append(post['uri'].rsplit('/', 1)[1])
    return names


def _fixture_body() -> bytes:
    with open(FIXTURE, 'rb') as handle:
        return handle.read()


# ---- Fixture ---------------------------------------------------------------------------


def test_fixture_gives_hand_computed_metrics():
    result, transport, gate = _fetch([_response(_fixture_body())])
    # Six of the eight saved posts are newer than 2026-12-11T18:40Z.
    # likes 0+0+0+0+31+31, reposts 1+4, replies 1+4.
    assert result.status == ObsStatus.OK
    assert result.detail is None
    assert result.metrics == {
        'bluesky_posts': 6,
        'bluesky_likes': 62,
        'bluesky_reposts': 5,
        'bluesky_replies': 5,
    }
    assert result.payload['pages_read'] == 1
    assert result.payload['stopped'] == 'window_start'
    assert result.payload['posts_seen'] == 8
    assert gate.calls == ['search']
    assert len(transport.urls) == 1


def test_fixture_payload_is_compact_and_round_trips():
    result, _, _ = _fetch([_response(_fixture_body())])
    assert sorted(result.payload) == ['pages_read', 'posts', 'posts_seen', 'stopped']
    for post in result.payload['posts']:
        assert sorted(post) == ['created_at', 'likes', 'replies', 'reposts', 'uri']
    stored = json.loads(json.dumps(result.payload))
    assert stored == result.payload
    assert metrics_from_payload(stored) == result.metrics
    adapter, _ = _adapter([])
    assert adapter.metrics_from_payload(stored) == result.metrics


def test_metrics_match_declared_schema():
    result, _, _ = _fetch([_response(_fixture_body())])
    declared = _live_config().source('bluesky').metrics
    assert sorted(result.metrics) == sorted(declared)
    assert validate_metrics(declared, result.metrics) is None
    for value in result.metrics.values():
        assert type(value) is int


def test_request_and_first_call_params():
    result, transport, _ = _fetch([_response(_fixture_body())])
    assert transport.urls[0].startswith(SEARCH_URL + '?')
    assert transport.params[0] == {'q': '"charli xcx"', 'sort': 'latest', 'limit': '100'}
    assert transport.headers[0]['User-Agent'] == 'attention-index-prototype/0.1'
    assert result.request == {
        'endpoint': SEARCH_URL,
        'q': '"charli xcx"',
        'sort': 'latest',
        'limit': 100,
        'max_pages': 5,
        'created_after': '2026-12-11T18:40:00Z',
        'created_until': '2026-12-12T18:40:00Z',
    }
    json.dumps(result.request)


# ---- Paging ----------------------------------------------------------------------------


def test_paging_stops_at_24_hour_boundary():
    pages = [
        _response(_page([_post('a', _ago(hours=1)), _post('b', _ago(hours=5))], 'c1')),
        _response(_page([_post('c', _ago(hours=20)), _post('d', _ago(hours=25))], 'c2')),
        _response(_page([_post('e', _ago(hours=30))], 'c3')),
    ]
    result, transport, gate = _fetch(pages)
    assert result.status == ObsStatus.OK
    assert _uris(result) == ['a', 'b', 'c']
    assert result.metrics['bluesky_posts'] == 3
    assert result.payload['pages_read'] == 2
    assert result.payload['stopped'] == 'window_start'
    assert len(transport.urls) == 2
    assert gate.calls == ['search', 'search']


def test_paging_stops_at_missing_cursor():
    pages = [
        _response(_page([_post('a', _ago(hours=1))], 'c1')),
        _response(_page([_post('b', _ago(hours=2))])),
    ]
    result, transport, gate = _fetch(pages)
    assert result.status == ObsStatus.OK
    assert _uris(result) == ['a', 'b']
    assert result.payload['pages_read'] == 2
    assert result.payload['stopped'] == 'no_cursor'
    assert len(transport.urls) == 2
    assert gate.calls == ['search', 'search']


def test_paging_stops_at_empty_page_even_with_cursor():
    pages = [
        _response(_page([_post('a', _ago(hours=1))], 'c1')),
        _response(_page([], 'c2')),
    ]
    result, transport, _ = _fetch(pages)
    assert result.status == ObsStatus.OK
    assert result.metrics['bluesky_posts'] == 1
    assert result.payload['stopped'] == 'empty_page'
    assert len(transport.urls) == 2


def test_max_pages_gives_truncated():
    pages = []
    for number in range(5):
        posts = [_post(f'p{number}', _ago(minutes=number + 1), likes=2, replies=1)]
        pages.append(_response(_page(posts, f'c{number + 1}')))
    result, transport, gate = _fetch(pages)
    assert result.status == ObsStatus.TRUNCATED
    assert 'max_pages' in result.detail
    assert result.metrics == {
        'bluesky_posts': 5,
        'bluesky_likes': 10,
        'bluesky_reposts': 0,
        'bluesky_replies': 5,
    }
    assert result.payload['pages_read'] == 5
    assert result.payload['stopped'] == 'max_pages'
    assert len(transport.urls) == 5
    assert gate.calls == ['search'] * 5


def test_max_pages_comes_from_options():
    pages = [
        _response(_page([_post('a', _ago(hours=1))], 'c1')),
        _response(_page([_post('b', _ago(hours=2))], 'c2')),
    ]
    result, transport, _ = _fetch(pages, max_pages=2)
    assert result.status == ObsStatus.TRUNCATED
    assert result.request['max_pages'] == 2
    assert len(transport.urls) == 2


def test_boundary_on_last_allowed_page_is_ok_not_truncated():
    pages = [
        _response(_page([_post('a', _ago(hours=1))], 'c1')),
        _response(_page([_post('b', _ago(hours=2)), _post('c', _ago(hours=26))], 'c2')),
    ]
    result, _, _ = _fetch(pages, max_pages=2)
    assert result.status == ObsStatus.OK
    assert result.payload['stopped'] == 'window_start'


def test_no_cursor_on_last_allowed_page_is_ok_not_truncated():
    pages = [
        _response(_page([_post('a', _ago(hours=1))], 'c1')),
        _response(_page([_post('b', _ago(hours=2))])),
    ]
    result, _, _ = _fetch(pages, max_pages=2)
    assert result.status == ObsStatus.OK
    assert result.payload['stopped'] == 'no_cursor'


def test_cursor_of_page_n_is_sent_with_page_n_plus_1():
    pages = [
        _response(_page([_post('a', _ago(hours=1))], 'cursor-one')),
        _response(_page([_post('b', _ago(hours=2))], 'cursor/two+=')),
        _response(_page([_post('c', _ago(hours=3))])),
    ]
    _, transport, _ = _fetch(pages)
    params = transport.params
    assert len(params) == 3
    assert 'cursor' not in params[0]
    assert params[1]['cursor'] == 'cursor-one'
    assert params[2]['cursor'] == 'cursor/two+='
    for item in params:
        assert item['q'] == '"charli xcx"'
        assert item['sort'] == 'latest'
        assert item['limit'] == '100'


def test_duplicates_across_pages_are_counted_once():
    shared = _post('b', _ago(hours=2), likes=7, reposts=2, replies=3)
    pages = [
        _response(_page([_post('a', _ago(hours=1), likes=1), shared], 'c1')),
        _response(_page([shared, _post('c', _ago(hours=3), likes=10)])),
    ]
    result, _, _ = _fetch(pages)
    assert result.status == ObsStatus.OK
    assert _uris(result) == ['a', 'b', 'c']
    assert result.metrics == {
        'bluesky_posts': 3,
        'bluesky_likes': 18,
        'bluesky_reposts': 2,
        'bluesky_replies': 3,
    }
    assert result.payload['posts_seen'] == 4


# ---- Window edges ----------------------------------------------------------------------


def test_post_exactly_at_now_is_counted():
    result, _, _ = _fetch([_response(_page([_post('edge', NOW, likes=4)]))])
    assert result.metrics['bluesky_posts'] == 1
    assert result.metrics['bluesky_likes'] == 4


def test_post_exactly_24_hours_old_is_not_counted_and_ends_paging():
    posts = [
        _post('inside', _ago(hours=24) + datetime.timedelta(milliseconds=1)),
        _post('edge', _ago(hours=24)),
    ]
    result, transport, _ = _fetch([_response(_page(posts, 'c1'))])
    assert result.status == ObsStatus.OK
    assert _uris(result) == ['inside']
    assert result.payload['stopped'] == 'window_start'
    assert len(transport.urls) == 1


def test_future_posts_are_ignored_and_do_not_end_paging():
    pages = [
        _response(
            _page(
                [
                    _post('far', NOW + datetime.timedelta(days=400), likes=99),
                    _post('near', NOW + datetime.timedelta(milliseconds=1), likes=99),
                    _post('a', _ago(minutes=1), likes=3),
                ],
                'c1',
            )
        ),
        _response(_page([_post('b', _ago(hours=2), likes=2)])),
    ]
    result, transport, _ = _fetch(pages)
    assert result.status == ObsStatus.OK
    assert _uris(result) == ['a', 'b']
    assert result.metrics['bluesky_posts'] == 2
    assert result.metrics['bluesky_likes'] == 5
    assert len(transport.urls) == 2


def test_zero_posts_is_ok_with_zeros():
    result, _, gate = _fetch([_response(_page([]))])
    assert result.status == ObsStatus.OK
    assert result.metrics == ZERO
    assert result.payload['posts'] == []
    assert result.payload['pages_read'] == 1
    assert gate.calls == ['search']


def test_only_old_posts_is_ok_with_zeros():
    result, _, _ = _fetch([_response(_page([_post('old', _ago(days=3))], 'c1'))])
    assert result.status == ObsStatus.OK
    assert result.metrics == ZERO


# ---- Invalid bodies --------------------------------------------------------------------


def test_missing_posts_is_invalid():
    result, _, gate = _fetch([_response({'cursor': 'c1', 'hitsTotal': 3}, elapsed=0.5)])
    assert result.status == ObsStatus.INVALID
    assert result.metrics == {}
    assert 'posts' in result.detail
    assert 'hitsTotal' in result.payload['unparsed_body']
    assert result.latency == datetime.timedelta(seconds=0.5)
    assert gate.calls == ['search']


@pytest.mark.parametrize(
    'body',
    [b'<html>busy</html>', b'', b'[]', b'{"posts": null}', b'{"posts": {"a": 1}}'],
)
def test_unparseable_or_misshapen_body_is_invalid(body):
    result, _, _ = _fetch([_response(body)])
    assert result.status == ObsStatus.INVALID
    assert result.metrics == {}


def test_bad_created_at_is_invalid_not_skipped():
    result, _, _ = _fetch([_response(_page([_post('a', 'yesterday')]))])
    assert result.status == ObsStatus.INVALID
    assert 'createdAt' in result.detail


def test_missing_count_on_counted_post_is_invalid_not_zero():
    post = _post('a', _ago(hours=1))
    del post['likeCount']
    result, _, _ = _fetch([_response(_page([post]))])
    assert result.status == ObsStatus.INVALID
    assert result.metrics == {}
    assert 'likeCount' in result.detail


def test_invalid_second_page_is_invalid_with_summed_latency():
    pages = [
        _response(_page([_post('a', _ago(hours=1))], 'c1'), elapsed=0.4),
        _response(b'not json', elapsed=0.6),
    ]
    result, _, _ = _fetch(pages)
    assert result.status == ObsStatus.INVALID
    assert result.metrics == {}
    assert result.detail.startswith('page 2')
    assert result.latency == datetime.timedelta(seconds=1.0)


# ---- Errors ----------------------------------------------------------------------------


def test_transient_failure_on_page_2_gives_partial():
    pages = [
        _response(_page([_post('a', _ago(hours=1), likes=3)], 'c1'), elapsed=0.5),
        TransientError('no response from api.bsky.app: timed out'),
    ]
    result, transport, gate = _fetch(pages)
    assert result.status == ObsStatus.PARTIAL
    assert 'timed out' in result.detail
    assert result.payload['pages_read'] == 1
    assert result.payload['stopped'] == 'transient_error'
    assert _uris(result) == ['a']
    assert metrics_from_payload(result.payload) == result.metrics
    assert result.latency == datetime.timedelta(seconds=0.5)
    assert len(transport.urls) == 2
    assert gate.calls == ['search', 'search']


def test_503_on_page_2_gives_partial():
    pages = [
        _response(_page([_post('a', _ago(hours=1))], 'c1')),
        _response(b'unavailable', status=503),
    ]
    result, _, _ = _fetch(pages)
    assert result.status == ObsStatus.PARTIAL
    assert '503' in result.detail


def test_transient_failure_on_page_1_raises():
    adapter, _ = _adapter([TransientError('no response')])
    gate = _CountingGate()
    with pytest.raises(TransientError):
        adapter.fetch('charli_xcx', NOW, gate)
    assert gate.calls == ['search']


def test_503_on_page_1_raises_transient():
    adapter, _ = _adapter([_response(b'unavailable', status=503)])
    with pytest.raises(TransientError):
        adapter.fetch('charli_xcx', NOW, _CountingGate())


def test_429_raises_rate_limited_on_any_page():
    limited = _response(b'slow down', status=429, headers={'retry-after': '17'})
    adapter, _ = _adapter([limited])
    with pytest.raises(RateLimited) as first:
        adapter.fetch('charli_xcx', NOW, _CountingGate())
    assert first.value.retry_after_seconds == 17

    pages = [_response(_page([_post('a', _ago(hours=1))], 'c1')), limited]
    adapter, _ = _adapter(pages)
    with pytest.raises(RateLimited):
        adapter.fetch('charli_xcx', NOW, _CountingGate())


def test_permanent_error_raises_on_any_page():
    denied = _response(b'{"error":"InvalidRequest"}', status=400)
    adapter, _ = _adapter([denied])
    with pytest.raises(PermanentError):
        adapter.fetch('charli_xcx', NOW, _CountingGate())

    pages = [_response(_page([_post('a', _ago(hours=1))], 'c1')), denied]
    adapter, _ = _adapter(pages)
    with pytest.raises(PermanentError):
        adapter.fetch('charli_xcx', NOW, _CountingGate())


def test_gate_refusal_stops_before_the_call():
    class _ClosedGate:
        def acquire(self, kind: str):
            raise RateLimited(30)

    adapter, transport = _adapter([])
    with pytest.raises(RateLimited):
        adapter.fetch('charli_xcx', NOW, _ClosedGate())
    assert transport.urls == []


def test_unknown_artist_is_permanent_error():
    adapter, transport = _adapter([])
    with pytest.raises(PermanentError):
        adapter.fetch('nobody', NOW, _CountingGate())
    assert transport.urls == []


def test_latency_is_sum_of_elapsed_seconds():
    pages = [
        _response(_page([_post('a', _ago(hours=1))], 'c1'), elapsed=0.25),
        _response(_page([_post('b', _ago(hours=2))], 'c2'), elapsed=0.5),
        _response(_page([_post('c', _ago(hours=3))]), elapsed=1.0),
    ]
    result, _, _ = _fetch(pages)
    assert result.latency == datetime.timedelta(seconds=1.75)


# ---- Timestamps ------------------------------------------------------------------------


@pytest.mark.parametrize(
    'text, expected',
    [
        ('2026-12-12T10:43:36Z', utc(2026, 12, 12, 10, 43, 36)),
        (
            '2026-12-12T10:43:36.5Z',
            utc(2026, 12, 12, 10, 43, 36).replace(microsecond=500000),
        ),
        (
            '2026-12-12T18:31:32.228Z',
            utc(2026, 12, 12, 18, 31, 32).replace(microsecond=228000),
        ),
        (
            '2026-12-12T14:27:20.161880Z',
            utc(2026, 12, 12, 14, 27, 20).replace(microsecond=161880),
        ),
        (
            '2026-12-12T10:20:09.909508100Z',
            utc(2026, 12, 12, 10, 20, 9).replace(microsecond=909508),
        ),
        ('2026-12-11T13:47:31+00:00', utc(2026, 12, 11, 13, 47, 31)),
        ('2026-12-12T12:00:00+02:00', utc(2026, 12, 12, 10)),
        (
            '2026-12-12T12:00:00.250-05:30',
            utc(2026, 12, 12, 17, 30).replace(microsecond=250000),
        ),
        ('2026-12-12T12:00:00+0100', utc(2026, 12, 12, 11)),
        ('2026-12-12t12:00:00z', utc(2026, 12, 12, 12)),
    ],
)
def test_created_at_parses(text, expected):
    parsed = parse_created_at(text)
    assert parsed == expected
    assert parsed.utcoffset() == datetime.timedelta(0)


@pytest.mark.parametrize(
    'text',
    [
        '',
        'yesterday',
        '2026-12-12',
        '2026-12-12T12:00:00',
        '2026-13-40T12:00:00Z',
        None,
        5,
    ],
)
def test_created_at_rejects(text):
    assert parse_created_at(text) is None


def test_offset_timestamps_are_compared_in_utc():
    posts = [
        # 17:40Z, inside the window although the local date reads as tomorrow.
        _post('east', '2026-12-13T03:40:00+10:00', likes=1),
        # 18:39:59.5Z on the day before is half a second too old.
        _post('west', '2026-12-11T10:39:59.500-08:00', likes=1),
    ]
    result, _, _ = _fetch([_response(_page(posts))])
    assert _uris(result) == ['east']
    assert result.payload['posts'][0]['created_at'] == '2026-12-13T03:40:00+10:00'
    assert result.payload['stopped'] == 'window_start'


# ---- Loading ---------------------------------------------------------------------------


def test_loads_through_load_adapter():
    config = _live_config()
    adapter = load_adapter(config.source('bluesky'), config.artists, config.seed)
    assert isinstance(adapter, Bluesky)
    assert adapter.page_size == 100
    assert adapter.max_pages == 5

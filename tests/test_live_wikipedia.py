import datetime
import json
import posixpath

import pytest

from attention_index.adapters.base import load_adapter, validate_metrics
from attention_index.adapters.http import HttpClient, HttpResponse
from attention_index.adapters.wikipedia import (
    Wikipedia,
    latest_common_day,
    metrics_from_payload,
)
from attention_index.config import load_config
from attention_index.interfaces import PermanentError, RateLimited, TransientError
from attention_index.models import ObsStatus
from attention_index.util.timeutil import utc

_FIXTURES = posixpath.join(posixpath.dirname(__file__), 'fixtures')
_BASE = 'https://wikimedia.org/api/rest_v1/metrics/pageviews/per-article/en.wikipedia'
_TAIL = '/user/Charli_XCX/daily/20261208/20261212'
_URLS = [
    _BASE + '/all-access' + _TAIL,
    _BASE + '/mobile-web' + _TAIL,
    _BASE + '/desktop' + _TAIL,
]
_ELAPSED = {'all-access': 0.5, 'mobile-web': 0.25, 'desktop': 0.125}
NOW = utc(2026, 12, 12, 13, 0)


class _CountingGate:
    def __init__(self):
        self._calls = []

    @property
    def calls(self) -> list[str]:
        return list(self._calls)

    def acquire(self, kind: str):
        self._calls.append(kind)


def _access_of(url: str) -> str:
    return url[len(_BASE) + 1 :].split('/')[0]


# Answers each access type from its own body and records the URLs asked for.
class _FakeTransport:
    def __init__(self, bodies: dict[str, bytes], statuses: dict[str, int] | None = None):
        if statuses is None:
            statuses = {}
        self._bodies = bodies
        self._statuses = statuses
        self._urls = []

    @property
    def urls(self) -> list[str]:
        return list(self._urls)

    def __call__(self, url: str, headers: dict, timeout_seconds: float) -> HttpResponse:
        self._urls.append(url)
        access = _access_of(url)
        status = self._statuses.get(access, 200)
        return HttpResponse(status, {}, self._bodies[access], _ELAPSED[access])


def _fixture(name: str) -> bytes:
    with open(posixpath.join(_FIXTURES, name), 'rb') as handle:
        return handle.read()


def _bodies() -> dict[str, bytes]:
    return {
        'all-access': _fixture('wikipedia_all_access.json'),
        'mobile-web': _fixture('wikipedia_mobile_web.json'),
        'desktop': _fixture('wikipedia_desktop.json'),
    }


# The same body without its newest `count` days.
def _without_latest(body: bytes, count: int) -> bytes:
    parsed = json.loads(body)
    parsed['items'] = parsed['items'][: len(parsed['items']) - count]
    return json.dumps(parsed).encode('utf-8')


def _adapter(transport) -> Wikipedia:
    config = load_config('config/live')
    client = HttpClient(transport=transport)
    return Wikipedia(config.source('wikipedia'), config.artists, config.seed, client)


def _fetch(bodies: dict[str, bytes], now: datetime.datetime = NOW):
    transport = _FakeTransport(bodies)
    gate = _CountingGate()
    result = _adapter(transport).fetch('charli_xcx', now, gate)
    return result, transport, gate


def test_metrics_match_fixture_values():
    result, transport, _ = _fetch(_bodies())
    assert result.status == ObsStatus.OK
    assert result.detail is None
    # 2026-12-11 is the newest day in all three fixtures.
    assert result.metrics == {
        'wikipedia_views': 5486,
        'wikipedia_views_mobile': 3804,
        'wikipedia_views_desktop': 1467,
    }
    assert result.window_end == utc(2026, 12, 12)
    assert transport.urls == _URLS
    assert result.request == {
        'urls': _URLS,
        'title': 'Charli_XCX',
        'agent': 'user',
        'start': '20261208',
        'end': '20261212',
    }


def test_metrics_satisfy_declared_schema():
    config = load_config('config/live')
    result, _, _ = _fetch(_bodies())
    assert validate_metrics(config.source('wikipedia').metrics, result.metrics) is None
    assert sorted(result.metrics) == sorted(config.source('wikipedia').metrics)
    for value in result.metrics.values():
        assert type(value) is int


def test_payload_round_trips():
    result, _, _ = _fetch(_bodies())
    assert sorted(result.payload['days']) == ['all-access', 'desktop', 'mobile-web']
    assert result.payload['days']['desktop'] == [
        {'day': '20261208', 'views': 1621},
        {'day': '20261209', 'views': 1524},
        {'day': '20261210', 'views': 1644},
        {'day': '20261211', 'views': 1467},
    ]
    assert metrics_from_payload(result.payload) == result.metrics
    stored = json.loads(json.dumps(result.payload))
    assert metrics_from_payload(stored) == result.metrics
    assert latest_common_day(stored) == '20261211'
    adapter = _adapter(_FakeTransport({}))
    assert adapter.metrics_from_payload(stored) == result.metrics


def test_gate_acquired_once_per_call_and_latency_is_summed():
    result, transport, gate = _fetch(_bodies())
    assert gate.calls == ['pageviews', 'pageviews', 'pageviews']
    assert len(transport.urls) == 3
    assert result.latency == datetime.timedelta(seconds=0.875)


def test_range_is_five_days_ending_at_utc_date_of_now():
    # 23:30 at UTC-5 on Dec 31 is already Jan 1 in UTC.
    zone = datetime.timezone(datetime.timedelta(hours=-5))
    now = datetime.datetime(2026, 12, 31, 23, 30, tzinfo=zone)
    result, transport, _ = _fetch(_bodies(), now)
    assert result.request['start'] == '20261228'
    assert result.request['end'] == '20270101'
    for url in transport.urls:
        assert url.endswith('/daily/20261228/20270101')


@pytest.mark.parametrize('lagging', ['all-access', 'mobile-web', 'desktop'])
def test_one_access_type_a_day_behind(lagging):
    bodies = _bodies()
    bodies[lagging] = _without_latest(bodies[lagging], 1)
    result, _, _ = _fetch(bodies)
    assert result.status == ObsStatus.OK
    # Falls back to 2026-12-10, the newest day all three have.
    assert result.metrics == {
        'wikipedia_views': 5985,
        'wikipedia_views_mobile': 4096,
        'wikipedia_views_desktop': 1644,
    }
    assert result.window_end == utc(2026, 12, 11)
    assert metrics_from_payload(result.payload) == result.metrics


def test_access_types_lagging_by_different_amounts():
    bodies = _bodies()
    bodies['mobile-web'] = _without_latest(bodies['mobile-web'], 1)
    bodies['desktop'] = _without_latest(bodies['desktop'], 2)
    result, _, _ = _fetch(bodies)
    assert result.metrics == {
        'wikipedia_views': 5583,
        'wikipedia_views_mobile': 3859,
        'wikipedia_views_desktop': 1524,
    }
    assert result.window_end == utc(2026, 12, 10)


def test_window_end_crosses_month_boundary():
    body = json.dumps({'items': [{'timestamp': '2026113000', 'views': 7}]}).encode()
    bodies = {'all-access': body, 'mobile-web': body, 'desktop': body}
    result, _, _ = _fetch(bodies, utc(2026, 12, 2, 6, 0))
    assert result.metrics['wikipedia_views'] == 7
    assert result.window_end == utc(2026, 12, 1)


def test_no_common_day_is_invalid():
    bodies = _bodies()
    only_old = json.loads(bodies['desktop'])
    only_old['items'] = only_old['items'][:1]
    only_new = json.loads(bodies['mobile-web'])
    only_new['items'] = only_new['items'][3:]
    bodies['desktop'] = json.dumps(only_old).encode()
    bodies['mobile-web'] = json.dumps(only_new).encode()
    result, _, gate = _fetch(bodies)
    assert result.status == ObsStatus.INVALID
    assert result.metrics == {}
    assert result.window_end is None
    assert result.detail == 'no day is common to all access types'
    assert gate.calls == ['pageviews', 'pageviews', 'pageviews']
    assert result.latency == datetime.timedelta(seconds=0.875)
    # What each access type did return is kept for investigation.
    assert result.payload['days']['desktop'] == [{'day': '20261208', 'views': 1621}]


def _assert_invalid(result, detail: str, calls_made: int, gate, transport):
    assert result.status == ObsStatus.INVALID
    assert result.metrics == {}
    assert result.detail == detail
    assert result.window_end is None
    assert 'unparsed_body' in result.payload
    assert len(gate.calls) == calls_made
    assert len(transport.urls) == calls_made


def test_non_json_is_invalid():
    bodies = _bodies()
    bodies['mobile-web'] = b'<html>upstream error</html>'
    result, transport, gate = _fetch(bodies)
    _assert_invalid(result, 'mobile-web: response is not JSON', 2, gate, transport)
    assert result.payload['unparsed_body'] == '<html>upstream error</html>'
    # Only the two calls that were made count.
    assert result.latency == datetime.timedelta(seconds=0.75)


def test_empty_items_is_invalid():
    bodies = _bodies()
    bodies['all-access'] = b'{"items": []}'
    result, transport, gate = _fetch(bodies)
    _assert_invalid(result, 'all-access: items list is empty', 1, gate, transport)
    assert result.latency == datetime.timedelta(seconds=0.5)


def test_missing_items_is_invalid():
    bodies = _bodies()
    bodies['desktop'] = b'{"detail": "something else"}'
    result, transport, gate = _fetch(bodies)
    _assert_invalid(result, 'desktop: response has no items list', 3, gate, transport)


@pytest.mark.parametrize(
    'item, detail',
    [
        ({'timestamp': '2026121100'}, 'all-access: item for 20261211 has views None'),
        (
            {'timestamp': '2026121100', 'views': '5486'},
            "all-access: item for 20261211 has views '5486'",
        ),
        (
            {'timestamp': '2026121100', 'views': -1},
            'all-access: item for 20261211 has views -1',
        ),
        ({'views': 5486}, 'all-access: item has timestamp None'),
        (
            {'timestamp': 'yesterday!', 'views': 5486},
            "all-access: item has timestamp 'yesterday!'",
        ),
    ],
)
def test_item_missing_fields_is_invalid(item, detail):
    bodies = _bodies()
    bodies['all-access'] = json.dumps({'items': [item]}).encode()
    result, transport, gate = _fetch(bodies)
    _assert_invalid(result, detail, 1, gate, transport)


def test_429_raises_rate_limited():
    transport = _FakeTransport(_bodies(), {'mobile-web': 429})
    gate = _CountingGate()
    with pytest.raises(RateLimited) as raised:
        _adapter(transport).fetch('charli_xcx', NOW, gate)
    assert raised.value.retry_after_seconds == 60
    assert gate.calls == ['pageviews', 'pageviews']


def test_503_raises_transient_error():
    transport = _FakeTransport(_bodies(), {'all-access': 503})
    gate = _CountingGate()
    with pytest.raises(TransientError):
        _adapter(transport).fetch('charli_xcx', NOW, gate)
    assert gate.calls == ['pageviews']


def test_404_for_range_without_data_raises_permanent_error():
    transport = _FakeTransport(_bodies(), {'all-access': 404})
    with pytest.raises(PermanentError):
        _adapter(transport).fetch('charli_xcx', NOW, _CountingGate())


def test_gate_refusal_stops_further_calls():
    class _OneCallGate:
        def __init__(self):
            self._count = 0

        def acquire(self, kind: str):
            self._count += 1
            if self._count > 1:
                raise RateLimited(30)

    transport = _FakeTransport(_bodies())
    with pytest.raises(RateLimited):
        _adapter(transport).fetch('charli_xcx', NOW, _OneCallGate())
    assert transport.urls == _URLS[:1]


def test_title_is_percent_encoded():
    config = load_config('config/live')
    artist = config.artists[0]._replace(artist_id='x', ids={'wikipedia_title': 'AC/DC'})
    transport = _FakeTransport(_bodies())
    client = HttpClient(transport=transport)
    adapter = Wikipedia(config.source('wikipedia'), (artist,), config.seed, client)
    adapter.fetch('x', NOW, _CountingGate())
    assert transport.urls[0] == _BASE + '/all-access/user/AC%2FDC/daily/20261208/20261212'


def test_loads_through_load_adapter():
    config = load_config('config/live')
    adapter = load_adapter(config.source('wikipedia'), config.artists, config.seed)
    assert isinstance(adapter, Wikipedia)
    assert adapter.source.source_id == 'wikipedia'

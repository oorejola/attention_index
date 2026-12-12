import datetime
import json
import posixpath

import pytest

from attention_index.adapters.base import load_adapter, validate_metrics
from attention_index.adapters.deezer import Deezer, metrics_from_payload
from attention_index.adapters.http import HttpClient, HttpResponse
from attention_index.config import load_config
from attention_index.interfaces import PermanentError, RateLimited, TransientError
from attention_index.models import ObsStatus
from attention_index.util.timeutil import utc

NOW = utc(2026, 12, 12, 18, 40)
FIXTURES = posixpath.join('tests', 'fixtures')
ARTIST_FIXTURE = posixpath.join(FIXTURES, 'deezer_artist_1462230.json')
ERROR_FIXTURE = posixpath.join(FIXTURES, 'deezer_error_no_data.json')


class _CountingGate:
    def __init__(self):
        self._calls = []

    @property
    def calls(self) -> list[str]:
        return list(self._calls)

    def acquire(self, kind: str):
        self._calls.append(kind)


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


def _read(path: str) -> bytes:
    with open(path, 'rb') as handle:
        return handle.read()


def _adapter(answers: list):
    config = load_config('config/live')
    transport = _FakeTransport(answers)
    client = HttpClient(transport=transport)
    adapter = Deezer(config.source('deezer'), config.artists, config.seed, client)
    return adapter, transport


def _fetch(answers: list, artist: str = 'charli_xcx'):
    adapter, transport = _adapter(answers)
    gate = _CountingGate()
    result = adapter.fetch(artist, NOW, gate)
    return result, transport, gate


def test_fixture_gives_fan_count():
    result, transport, gate = _fetch([_response(_read(ARTIST_FIXTURE), elapsed=0.75)])
    assert result.status == ObsStatus.OK
    assert result.detail is None
    assert result.metrics == {'deezer_fans': 1907964}
    assert result.payload == {
        'id': 1462230,
        'name': 'Charli xcx',
        'nb_fan': 1907964,
        'nb_album': 115,
    }
    assert result.request == {
        'endpoint': 'https://api.deezer.com/artist/1462230',
        'deezer_artist': 1462230,
    }
    assert result.latency == datetime.timedelta(seconds=0.75)
    assert result.window_end is None
    assert transport.urls == ['https://api.deezer.com/artist/1462230']
    assert transport.headers[0]['User-Agent'] == 'attention-index-prototype/0.1'
    assert gate.calls == ['artist']


def test_each_artist_uses_its_own_id():
    body = {'id': 10583405, 'name': 'Bad Bunny', 'nb_fan': 12, 'nb_album': 3}
    result, transport, _ = _fetch([_response(body)], artist='bad_bunny')
    assert transport.urls == ['https://api.deezer.com/artist/10583405']
    assert result.metrics == {'deezer_fans': 12}


def test_metrics_from_payload_round_trip():
    result, _, _ = _fetch([_response(_read(ARTIST_FIXTURE))])
    stored = json.loads(json.dumps(result.payload))
    assert stored == result.payload
    assert metrics_from_payload(stored) == result.metrics
    adapter, _ = _adapter([])
    assert adapter.metrics_from_payload(stored) == result.metrics


def test_metrics_match_declared_schema():
    result, _, _ = _fetch([_response(_read(ARTIST_FIXTURE))])
    declared = load_config('config/live').source('deezer').metrics
    assert sorted(result.metrics) == sorted(declared)
    assert validate_metrics(declared, result.metrics) is None
    assert type(result.metrics['deezer_fans']) is int


def test_zero_fans_is_a_valid_zero():
    body = {'id': 1, 'name': 'New', 'nb_fan': 0, 'nb_album': 0}
    result, _, _ = _fetch([_response(body)])
    assert result.status == ObsStatus.OK
    assert result.metrics == {'deezer_fans': 0}


def test_error_code_4_raises_rate_limited():
    body = {'error': {'type': 'Exception', 'message': 'Quota limit exceeded', 'code': 4}}
    adapter, transport = _adapter([_response(body)])
    gate = _CountingGate()
    with pytest.raises(RateLimited) as raised:
        adapter.fetch('charli_xcx', NOW, gate)
    assert raised.value.retry_after_seconds == 5
    assert gate.calls == ['artist']
    assert len(transport.urls) == 1


def test_other_error_body_is_invalid_with_message():
    result, _, gate = _fetch([_response(_read(ERROR_FIXTURE), elapsed=0.5)])
    assert result.status == ObsStatus.INVALID
    assert result.metrics == {}
    assert 'no data' in result.detail
    assert '800' in result.detail
    assert 'DataException' in result.payload['unparsed_body']
    assert result.latency == datetime.timedelta(seconds=0.5)
    assert gate.calls == ['artist']


@pytest.mark.parametrize('error', ['broken', None, [], {'message': 'odd'}, {'code': '4'}])
def test_misshapen_error_body_is_invalid(error):
    result, _, _ = _fetch([_response({'error': error})])
    assert result.status == ObsStatus.INVALID
    assert result.metrics == {}


@pytest.mark.parametrize('fans', ['1907964', 1907964.0, None, True, -1, [1]])
def test_non_integer_fan_count_is_invalid(fans):
    body = {'id': 1462230, 'name': 'Charli xcx', 'nb_fan': fans, 'nb_album': 115}
    result, _, _ = _fetch([_response(body)])
    assert result.status == ObsStatus.INVALID
    assert result.metrics == {}
    assert 'nb_fan' in result.detail


def test_missing_fan_count_is_invalid():
    body = {'id': 1462230, 'name': 'Charli xcx', 'nb_album': 115}
    result, _, _ = _fetch([_response(body)])
    assert result.status == ObsStatus.INVALID
    assert result.metrics == {}
    assert 'nb_fan' in result.detail


@pytest.mark.parametrize('body', [b'<html>maintenance</html>', b'', b'[]', b'12'])
def test_unparseable_body_is_invalid(body):
    result, _, _ = _fetch([_response(body)])
    assert result.status == ObsStatus.INVALID
    assert result.metrics == {}


def test_429_raises_rate_limited():
    adapter, _ = _adapter([_response(b'', status=429, headers={'retry-after': '9'})])
    with pytest.raises(RateLimited) as raised:
        adapter.fetch('charli_xcx', NOW, _CountingGate())
    assert raised.value.retry_after_seconds == 9


def test_503_raises_transient():
    adapter, _ = _adapter([_response(b'', status=503)])
    with pytest.raises(TransientError):
        adapter.fetch('charli_xcx', NOW, _CountingGate())


def test_no_response_raises_transient():
    adapter, _ = _adapter([TransientError('no response from api.deezer.com')])
    with pytest.raises(TransientError):
        adapter.fetch('charli_xcx', NOW, _CountingGate())


def test_403_raises_permanent():
    adapter, _ = _adapter([_response(b'', status=403)])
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


def test_loads_through_load_adapter():
    config = load_config('config/live')
    adapter = load_adapter(config.source('deezer'), config.artists, config.seed)
    assert isinstance(adapter, Deezer)

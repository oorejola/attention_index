import json
import time
import typing
import urllib.error
import urllib.parse
import urllib.request

from attention_index.interfaces import PermanentError, RateLimited, TransientError

# Generic on purpose: it identifies the kind of client and nothing about who runs it.
DEFAULT_USER_AGENT = 'attention-index-prototype/0.1'
_DEFAULT_RETRY_AFTER_SECONDS = 60


class HttpResponse(typing.NamedTuple):
    status: int
    headers: dict[str, str]
    body: bytes
    elapsed_seconds: float

    def text(self) -> str:
        return self.body.decode('utf-8', errors='replace')

    # Raises ValueError when the body is not JSON. Adapters turn that into an INVALID
    # result, since the source answered but not in the agreed shape.
    def json(self):
        return json.loads(self.text())


# transport(url, headers, timeout_seconds) -> HttpResponse for any HTTP status.
# It raises TransientError when no response arrives at all.
Transport = typing.Callable[[str, dict, float], HttpResponse]


def _lower_keys(headers) -> dict[str, str]:
    result = {}
    for key, value in headers.items():
        result[key.lower()] = value
    return result


def urllib_transport(url: str, headers: dict, timeout_seconds: float) -> HttpResponse:
    request = urllib.request.Request(url, headers=headers)
    # A duration, not a time of day: the pipeline's notion of "now" still comes only
    # from the injected Clock.
    started = time.monotonic()
    try:
        with urllib.request.urlopen(request, timeout=timeout_seconds) as response:
            body = response.read()
            return HttpResponse(
                response.status,
                _lower_keys(response.headers),
                body,
                time.monotonic() - started,
            )
    except urllib.error.HTTPError as error:
        body = error.read()
        return HttpResponse(
            error.code, _lower_keys(error.headers), body, time.monotonic() - started
        )
    except (
        urllib.error.URLError,
        socket.timeout,
        TimeoutError,
        ConnectionError,
    ) as error:
        raise TransientError(f'no response from {_host(url)}: {error}') from error


def _host(url: str) -> str:
    return urllib.parse.urlsplit(url).netloc


def _retry_after_seconds(headers: dict[str, str]) -> int:
    raw = headers.get('retry-after')
    if raw is None:
        return _DEFAULT_RETRY_AFTER_SECONDS
    try:
        seconds = int(float(raw))
    except ValueError:
        return _DEFAULT_RETRY_AFTER_SECONDS
    if seconds < 1:
        return _DEFAULT_RETRY_AFTER_SECONDS
    return seconds


# The one place live adapters talk to the network. It turns HTTP outcomes into the error
# types the worker already knows how to handle:
#   no response, 408, 5xx -> TransientError (retry with backoff)
#   429                   -> RateLimited    (pause the source)
#   any other 4xx         -> PermanentError (fail the job, alert)
class HttpClient:
    def __init__(
        self,
        transport: Transport | None = None,
        user_agent: str = DEFAULT_USER_AGENT,
        timeout_seconds: float = 20.0,
    ):
        if transport is None:
            transport = urllib_transport
        self._transport = transport
        self._user_agent = user_agent
        self._timeout_seconds = timeout_seconds

    def get(
        self, url: str, params: dict | None = None, headers: dict | None = None
    ) -> HttpResponse:
        if params:
            url = url + '?' + urllib.parse.urlencode(params)
        all_headers = {'User-Agent': self._user_agent, 'Accept': '*/*'}
        if headers:
            all_headers.update(headers)
        response = self._transport(url, all_headers, self._timeout_seconds)
        status = response.status
        if 200 <= status < 300:
            return response
        host = _host(url)
        if status == 429:
            raise RateLimited(_retry_after_seconds(response.headers))
        if status == 408 or status >= 500:
            raise TransientError(f'{host} answered {status}')
        raise PermanentError(f'{host} answered {status}')

import datetime

from attention_index.adapters.base import artist_source_id, invalid_result
from attention_index.adapters.http import HttpClient
from attention_index.config import ArtistConfig, SourceConfig
from attention_index.interfaces import CallGate, FetchResult, RateLimited
from attention_index.models import ObsStatus

# Public artist endpoint of the Deezer API. No key is needed.
# Reads `ids.deezer_artist` of the artist.
ARTIST_URL = 'https://api.deezer.com/artist'

# Deezer reports errors with HTTP 200 and an `error` object. Code 4 is the quota, which
# is counted over a window of 5 seconds.
_QUOTA_ERROR_CODE = 4
_QUOTA_RETRY_SECONDS = 5


def metrics_from_payload(payload: dict) -> dict[str, int]:
    return {'deezer_fans': payload['nb_fan']}


class Deezer:
    def __init__(
        self,
        source: SourceConfig,
        artists: tuple[ArtistConfig, ...],
        seed: int,
        client: HttpClient | None = None,
    ):
        if client is None:
            client = HttpClient()
        self._source = source
        self._artists = artists
        self._seed = seed
        self._client = client

    def metrics_from_payload(self, payload: dict) -> dict[str, int]:
        return metrics_from_payload(payload)

    def fetch(self, artist: str, now: datetime.datetime, gate: CallGate) -> FetchResult:
        deezer_id = artist_source_id(self._artists, artist, 'deezer_artist')
        url = f'{ARTIST_URL}/{deezer_id}'
        request = {'endpoint': url, 'deezer_artist': deezer_id}

        gate.acquire('artist')
        response = self._client.get(url)
        elapsed = response.elapsed_seconds

        try:
            body = response.json()
        except ValueError:
            return invalid_result(request, response.text(), 'body is not JSON', elapsed)
        if not isinstance(body, dict):
            detail = 'body is not a JSON object'
            return invalid_result(request, response.text(), detail, elapsed)

        if 'error' in body:
            error = body['error']
            code = None
            message = None
            error_type = None
            if isinstance(error, dict):
                code = error.get('code')
                message = error.get('message')
                error_type = error.get('type')
            if code == _QUOTA_ERROR_CODE and not isinstance(code, bool):
                raise RateLimited(_QUOTA_RETRY_SECONDS)
            detail = f'deezer error code {code} ({error_type}): {message}'
            return invalid_result(request, response.text(), detail, elapsed)

        fans = body.get('nb_fan')
        if isinstance(fans, bool) or not isinstance(fans, int):
            detail = f"'nb_fan' is missing or not an integer: {fans!r}"
            return invalid_result(request, response.text(), detail, elapsed)
        if fans < 0:
            detail = f"'nb_fan' is negative: {fans}"
            return invalid_result(request, response.text(), detail, elapsed)

        payload = {
            'id': body.get('id'),
            'name': body.get('name'),
            'nb_fan': fans,
            'nb_album': body.get('nb_album'),
        }
        metrics = metrics_from_payload(payload)
        latency = datetime.timedelta(seconds=elapsed)
        return FetchResult(ObsStatus.OK, metrics, request, payload, latency, None)

import datetime
import urllib.parse

from attention_index.adapters.base import artist_source_id, invalid_result
from attention_index.adapters.http import HttpClient
from attention_index.config import ArtistConfig, SourceConfig
from attention_index.interfaces import CallGate, FetchResult
from attention_index.models import ObsStatus
from attention_index.util.timeutil import UTC

BASE_URL = 'https://wikimedia.org/api/rest_v1/metrics/pageviews/per-article/en.wikipedia'

# access type -> metric name. Fetched in this order.
_ACCESS_METRICS = (
    ('all-access', 'wikipedia_views'),
    ('mobile-web', 'wikipedia_views_mobile'),
    ('desktop', 'wikipedia_views_desktop'),
)
_DAYS_REQUESTED = 5
_DAY_FORMAT = '%Y%m%d'


def pageviews_url(access: str, title: str, start: str, end: str) -> str:
    quoted = urllib.parse.quote(title, safe='')
    return f'{BASE_URL}/{access}/user/{quoted}/daily/{start}/{end}'


# The items of one response reduced to day (YYYYMMDD) and views, or a description of
# the first thing wrong with it.
def _parse_items(body) -> tuple[list[dict] | None, str | None]:
    if not isinstance(body, dict) or not isinstance(body.get('items'), list):
        return None, 'response has no items list'
    if len(body['items']) == 0:
        return None, 'items list is empty'
    days = []
    for item in body['items']:
        if not isinstance(item, dict):
            return None, 'item is not an object'
        timestamp = item.get('timestamp')
        views = item.get('views')
        if not isinstance(timestamp, str) or len(timestamp) < 8:
            return None, f'item has timestamp {timestamp!r}'
        day = timestamp[:8]
        try:
            datetime.datetime.strptime(day, _DAY_FORMAT)
        except ValueError:
            return None, f'item has timestamp {timestamp!r}'
        if isinstance(views, bool) or not isinstance(views, int) or views < 0:
            return None, f'item for {day} has views {views!r}'
        days.append({'day': day, 'views': views})
    return days, None


def _views_by_day(days: list[dict]) -> dict[str, int]:
    result = {}
    for entry in days:
        result[entry['day']] = entry['views']
    return result


# The newest day (YYYYMMDD) present for every access type, or None.
def latest_common_day(payload: dict) -> str | None:
    common = None
    for access, _ in _ACCESS_METRICS:
        present = set(_views_by_day(payload['days'][access]))
        if common is None:
            common = present
        else:
            common = common & present
    if not common:
        return None
    return max(common)


# The end of the day the metrics cover: 00:00 UTC of the following day.
def window_end_for_day(day: str) -> datetime.datetime:
    start = datetime.datetime.strptime(day, _DAY_FORMAT).replace(tzinfo=UTC)
    return start + datetime.timedelta(days=1)


# Derives the metrics from a stored payload alone.
def metrics_from_payload(payload: dict) -> dict[str, int]:
    day = latest_common_day(payload)
    if day is None:
        raise ValueError('no day is common to all access types')
    metrics = {}
    for access, metric in _ACCESS_METRICS:
        metrics[metric] = _views_by_day(payload['days'][access])[day]
    return metrics


# Reads artist ids key `wikipedia_title`. Three calls per fetch, gate kind `pageviews`.
class Wikipedia:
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

    @property
    def source(self) -> SourceConfig:
        return self._source

    def metrics_from_payload(self, payload: dict) -> dict[str, int]:
        return metrics_from_payload(payload)

    def fetch(self, artist: str, now: datetime.datetime, gate: CallGate) -> FetchResult:
        title = artist_source_id(self._artists, artist, 'wikipedia_title')
        end_date = now.astimezone(UTC).date()
        start_date = end_date - datetime.timedelta(days=_DAYS_REQUESTED - 1)
        start = start_date.strftime(_DAY_FORMAT)
        end = end_date.strftime(_DAY_FORMAT)
        urls = []
        for access, _ in _ACCESS_METRICS:
            urls.append(pageviews_url(access, title, start, end))
        request = {
            'urls': urls,
            'title': title,
            'agent': 'user',
            'start': start,
            'end': end,
        }

        elapsed = 0.0
        days = {}
        for index, (access, _) in enumerate(_ACCESS_METRICS):
            gate.acquire('pageviews')
            response = self._client.get(urls[index])
            elapsed += response.elapsed_seconds
            try:
                body = response.json()
            except ValueError:
                detail = f'{access}: response is not JSON'
                return invalid_result(request, response.text(), detail, elapsed)
            parsed, problem = _parse_items(body)
            if parsed is None:
                detail = f'{access}: {problem}'
                return invalid_result(request, response.text(), detail, elapsed)
            days[access] = parsed

        payload = {'days': days}
        day = latest_common_day(payload)
        if day is None:
            return FetchResult(
                ObsStatus.INVALID,
                {},
                request,
                payload,
                datetime.timedelta(seconds=elapsed),
                'no day is common to all access types',
            )
        return FetchResult(
            ObsStatus.OK,
            metrics_from_payload(payload),
            request,
            payload,
            datetime.timedelta(seconds=elapsed),
            None,
            window_end_for_day(day),
        )

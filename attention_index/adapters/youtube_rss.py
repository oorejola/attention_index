import datetime
from xml.etree import ElementTree

from attention_index.adapters.base import artist_source_id, invalid_result
from attention_index.adapters.http import HttpClient
from attention_index.config import ArtistConfig, SourceConfig
from attention_index.interfaces import CallGate, FetchResult
from attention_index.models import ObsStatus
from attention_index.util.timeutil import from_iso, to_iso

FEED_URL = 'https://www.youtube.com/feeds/videos.xml'

_NAMESPACES = {
    'atom': 'http://www.w3.org/2005/Atom',
    'yt': 'http://www.youtube.com/xml/schemas/2015',
    'media': 'http://search.yahoo.com/mrss/',
}
_UPLOAD_WINDOW = datetime.timedelta(hours=24)


# The feed parsed as XML but an entry is not in the shape the metrics need.
class _Malformed(Exception):
    pass


def _text(entry, path: str, index: int) -> str:
    element = entry.find(path, _NAMESPACES)
    if element is None or element.text is None or element.text.strip() == '':
        raise _Malformed(f'entry {index} has no {path}')
    return element.text.strip()


def _count(entry, path: str, attribute: str, index: int) -> int:
    element = entry.find(path, _NAMESPACES)
    if element is None:
        raise _Malformed(f'entry {index} has no {path}')
    raw = element.get(attribute)
    if raw is None:
        raise _Malformed(f'entry {index} has no {attribute} on {path}')
    try:
        value = int(raw)
    except ValueError:
        raise _Malformed(f'entry {index} has {attribute}={raw!r} on {path}') from None
    if value < 0:
        raise _Malformed(f'entry {index} has negative {attribute} on {path}')
    return value


# Feed timestamps carry an offset (2025-09-29T02:05:53+00:00). They are stored in the
# project's fixed-width UTC form.
def _timestamp(entry, path: str, index: int) -> str:
    raw = _text(entry, path, index)
    try:
        parsed = datetime.datetime.fromisoformat(raw)
    except ValueError:
        raise _Malformed(f'entry {index} has {path}={raw!r}') from None
    if parsed.tzinfo is None:
        raise _Malformed(f'entry {index} has {path}={raw!r} without a UTC offset')
    return to_iso(parsed)


def _parse_entries(root) -> list[dict]:
    entries = []
    for index, entry in enumerate(root.findall('atom:entry', _NAMESPACES)):
        community = 'media:group/media:community/'
        entries.append(
            {
                'video_id': _text(entry, 'yt:videoId', index),
                'title': _text(entry, 'atom:title', index),
                'published': _timestamp(entry, 'atom:published', index),
                'updated': _timestamp(entry, 'atom:updated', index),
                'views': _count(entry, community + 'media:statistics', 'views', index),
                'ratings': _count(entry, community + 'media:starRating', 'count', index),
            }
        )
    return entries


# Derives the metrics from a stored payload alone. `fetched_at` is the `now` of the
# fetch, which the 24 hour upload window is measured from.
def metrics_from_payload(payload: dict) -> dict[str, int]:
    now = from_iso(payload['fetched_at'])
    views = 0
    ratings = 0
    uploads = 0
    for entry in payload['entries']:
        views += entry['views']
        ratings += entry['ratings']
        published = from_iso(entry['published'])
        if now - _UPLOAD_WINDOW < published <= now:
            uploads += 1
    return {
        'youtube_channel_views': views,
        'youtube_channel_ratings': ratings,
        'youtube_uploads_24h': uploads,
    }


# Reads artist ids key `youtube_channel`. One call per fetch, gate kind `feed`.
class YouTubeRss:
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
        channel_id = artist_source_id(self._artists, artist, 'youtube_channel')
        params = {'channel_id': channel_id}
        request = {'url': FEED_URL, 'params': params}
        gate.acquire('feed')
        response = self._client.get(FEED_URL, params)
        elapsed = response.elapsed_seconds
        body = response.text()
        try:
            root = ElementTree.fromstring(response.body)
        except ElementTree.ParseError as error:
            return invalid_result(request, body, f'feed is not XML: {error}', elapsed)
        if root.tag != '{' + _NAMESPACES['atom'] + '}feed':
            return invalid_result(request, body, f'root element is {root.tag}', elapsed)
        try:
            entries = _parse_entries(root)
        except _Malformed as error:
            return invalid_result(request, body, str(error), elapsed)
        if len(entries) == 0:
            # More likely a block page or a stripped feed than a channel with no uploads.
            return invalid_result(request, body, 'feed has no entries', elapsed)
        payload = {'fetched_at': to_iso(now), 'entries': entries}
        return FetchResult(
            ObsStatus.OK,
            metrics_from_payload(payload),
            request,
            payload,
            datetime.timedelta(seconds=elapsed),
            None,
        )

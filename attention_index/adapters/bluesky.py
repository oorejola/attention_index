import datetime
import re

from attention_index.adapters.base import artist_source_id, invalid_result
from attention_index.adapters.http import HttpClient
from attention_index.config import ArtistConfig, SourceConfig
from attention_index.interfaces import CallGate, FetchResult, TransientError
from attention_index.models import ObsStatus
from attention_index.util.timeutil import UTC, to_iso

# Public post search of the Bluesky AppView. No key is needed.
# Reads `ids.bluesky_query` of the artist and `options.page_size` / `options.max_pages`.
SEARCH_URL = 'https://api.bsky.app/xrpc/app.bsky.feed.searchPosts'

_WINDOW = datetime.timedelta(hours=24)
_DEFAULT_PAGE_SIZE = 100
_DEFAULT_MAX_PAGES = 5

# Why paging ended. The first three mean the whole window was read.
STOP_WINDOW_START = 'window_start'
STOP_NO_CURSOR = 'no_cursor'
STOP_EMPTY_PAGE = 'empty_page'
STOP_MAX_PAGES = 'max_pages'
STOP_TRANSIENT_ERROR = 'transient_error'

# Clients write createdAt themselves, so the fraction has anywhere from 0 to 9 digits and
# the zone is either Z or an offset.
_TIMESTAMP = re.compile(
    r'^(\d{4})-(\d{2})-(\d{2})[Tt ](\d{2}):(\d{2}):(\d{2})(?:[.,](\d+))?'
    r'(?:([Zz])|([+-])(\d{2}):?(\d{2}))$'
)

_COUNT_FIELDS = (
    ('likes', 'likeCount'),
    ('reposts', 'repostCount'),
    ('replies', 'replyCount'),
)


# Returns None when the text is not a timestamp with a zone.
def parse_created_at(text) -> datetime.datetime | None:
    if not isinstance(text, str):
        return None
    match = _TIMESTAMP.match(text.strip())
    if match is None:
        return None
    microsecond = 0
    fraction = match.group(7)
    if fraction is not None:
        microsecond = int(fraction[:6].ljust(6, '0'))
    offset = datetime.timedelta(0)
    if match.group(8) is None:
        offset = datetime.timedelta(
            hours=int(match.group(10)), minutes=int(match.group(11))
        )
        if match.group(9) == '-':
            offset = -offset
    try:
        local = datetime.datetime(
            int(match.group(1)),
            int(match.group(2)),
            int(match.group(3)),
            int(match.group(4)),
            int(match.group(5)),
            int(match.group(6)),
            microsecond,
            tzinfo=UTC,
        )
        return local - offset
    except (ValueError, OverflowError):
        return None


def metrics_from_payload(payload: dict) -> dict[str, int]:
    posts = 0
    likes = 0
    reposts = 0
    replies = 0
    for post in payload.get('posts', []):
        posts += 1
        likes += post['likes']
        reposts += post['reposts']
        replies += post['replies']
    return {
        'bluesky_posts': posts,
        'bluesky_likes': likes,
        'bluesky_reposts': reposts,
        'bluesky_replies': replies,
    }


def _is_count(value) -> bool:
    if isinstance(value, bool) or not isinstance(value, int):
        return False
    return value >= 0


class Bluesky:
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
        self._page_size = int(source.options.get('page_size', _DEFAULT_PAGE_SIZE))
        self._max_pages = int(source.options.get('max_pages', _DEFAULT_MAX_PAGES))

    @property
    def page_size(self) -> int:
        return self._page_size

    @property
    def max_pages(self) -> int:
        return self._max_pages

    def metrics_from_payload(self, payload: dict) -> dict[str, int]:
        return metrics_from_payload(payload)

    def fetch(self, artist: str, now: datetime.datetime, gate: CallGate) -> FetchResult:
        query = artist_source_id(self._artists, artist, 'bluesky_query')
        window_start = now - _WINDOW
        request = {
            'endpoint': SEARCH_URL,
            'q': query,
            'sort': 'latest',
            'limit': self._page_size,
            'max_pages': self._max_pages,
            'created_after': to_iso(window_start),
            'created_until': to_iso(now),
        }

        counted = []
        seen_uris = set()
        posts_seen = 0
        pages_read = 0
        elapsed = 0.0
        cursor = None
        stopped = None
        error_text = None
        while stopped is None:
            params = {'q': query, 'sort': 'latest', 'limit': self._page_size}
            if cursor is not None:
                params['cursor'] = cursor
            try:
                gate.acquire('search')
                response = self._client.get(SEARCH_URL, params)
            except TransientError as error:
                # Nothing was read yet: the job retries. Later pages keep what was read.
                if pages_read == 0:
                    raise
                stopped = STOP_TRANSIENT_ERROR
                error_text = str(error)
                break
            elapsed += response.elapsed_seconds
            page_number = pages_read + 1

            try:
                body = response.json()
            except ValueError:
                detail = f'page {page_number}: body is not JSON'
                return invalid_result(request, response.text(), detail, elapsed)
            if not isinstance(body, dict) or not isinstance(body.get('posts'), list):
                detail = f"page {page_number}: no 'posts' list in the response"
                return invalid_result(request, response.text(), detail, elapsed)
            next_cursor = body.get('cursor')
            if next_cursor is not None and not isinstance(next_cursor, str):
                detail = f"page {page_number}: 'cursor' is not a string"
                return invalid_result(request, response.text(), detail, elapsed)

            reached_window_start = False
            for post in body['posts']:
                problem = None
                created = None
                uri = None
                if not isinstance(post, dict):
                    problem = 'post is not an object'
                else:
                    uri = post.get('uri')
                    record = post.get('record')
                    if not isinstance(uri, str) or not uri:
                        problem = "post without 'uri'"
                    elif not isinstance(record, dict):
                        problem = f"post {uri} has no 'record'"
                    else:
                        created = parse_created_at(record.get('createdAt'))
                        if created is None:
                            raw = record.get('createdAt')
                            problem = f'post {uri} has unreadable createdAt {raw!r}'
                if problem is not None:
                    detail = f'page {page_number}: {problem}'
                    return invalid_result(request, response.text(), detail, elapsed)

                posts_seen += 1
                if created <= window_start:
                    reached_window_start = True
                    continue
                # Clients set createdAt, so it can lie in the future.
                if created > now:
                    continue
                if uri in seen_uris:
                    continue
                entry = {'uri': uri, 'created_at': post['record']['createdAt']}
                for name, field in _COUNT_FIELDS:
                    value = post.get(field)
                    if not _is_count(value):
                        detail = f'page {page_number}: post {uri} has {field} {value!r}'
                        return invalid_result(request, response.text(), detail, elapsed)
                    entry[name] = value
                seen_uris.add(uri)
                counted.append(entry)

            pages_read = page_number
            if reached_window_start:
                stopped = STOP_WINDOW_START
            elif not body['posts']:
                stopped = STOP_EMPTY_PAGE
            elif not next_cursor:
                stopped = STOP_NO_CURSOR
            elif pages_read >= self._max_pages:
                stopped = STOP_MAX_PAGES
            cursor = next_cursor

        payload = {
            'posts': counted,
            'pages_read': pages_read,
            'posts_seen': posts_seen,
            'stopped': stopped,
        }
        metrics = metrics_from_payload(payload)
        latency = datetime.timedelta(seconds=elapsed)

        if stopped == STOP_TRANSIENT_ERROR:
            detail = f'paging stopped after {pages_read} page(s): {error_text}'
            return FetchResult(
                ObsStatus.PARTIAL, metrics, request, payload, latency, detail
            )
        # The window was not read to its start, so the counts are a lower bound.
        if stopped == STOP_MAX_PAGES:
            detail = f'max_pages of {self._max_pages} reached before the 24-hour boundary'
            return FetchResult(
                ObsStatus.TRUNCATED, metrics, request, payload, latency, detail
            )
        return FetchResult(ObsStatus.OK, metrics, request, payload, latency, None)

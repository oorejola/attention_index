import datetime
import math
import typing

from attention_index.adapters.base import seeded_random
from attention_index.config import ArtistConfig, SourceConfig
from attention_index.interfaces import CallGate, FetchResult, TransientError
from attention_index.models import ObsStatus
from attention_index.util.timeutil import UTC, from_iso, to_iso, utc

# Everything here is a pure function of (seed, artist, time). Items (videos, posts) are
# generated per epoch-aligned hour bucket from a stream seeded by the bucket, so the same
# item has the same id and publication time in every fetch that sees it, and only its
# counters grow with age.

_HOUR = 3600
_DAY = 86400
_SPOTIFY_ANCHOR = utc(2026, 12, 1)


class _Item(typing.NamedTuple):
    item_id: str
    created: int
    # Lognormal size of the item relative to the median item.
    quality: float
    ratio_a: float
    ratio_b: float


def _artist_index(artists: tuple[ArtistConfig, ...]) -> dict[str, ArtistConfig]:
    result = {}
    for artist in artists:
        result[artist.artist_id] = artist
    return result


def _event_start(raw) -> int:
    if isinstance(raw, datetime.datetime):
        if raw.tzinfo is None:
            raw = raw.replace(tzinfo=UTC)
        return int(raw.timestamp())
    return int(from_iso(raw).timestamp())


def _event_multiplier(synthetic: dict, epoch: int) -> float:
    multiplier = 1.0
    for event in synthetic.get('events', []):
        start = _event_start(event['start'])
        end = start + int(event['hours'] * _HOUR)
        if start <= epoch < end:
            multiplier *= float(event['multiplier'])
    return multiplier


# Activity peaks in the UTC evening and averages 1.0 over a day.
def _daily_cycle(epoch: int) -> float:
    hour = (epoch % _DAY) / _HOUR
    return 1.0 + 0.35 * math.sin(2.0 * math.pi * (hour - 14.0) / 24.0)


def _poisson(rng, mean: float) -> int:
    if mean <= 0.0:
        return 0
    if mean > 50.0:
        return max(0, round(rng.gauss(mean, math.sqrt(mean))))
    threshold = math.exp(-mean)
    count = 0
    product = rng.random()
    while product > threshold:
        count += 1
        product *= rng.random()
    return count


def _bucket_items(
    seed: int, stream: str, artist: ArtistConfig, per_day: float, bucket: int
) -> list[_Item]:
    rng = seeded_random(seed, stream, artist.artist_id, bucket)
    mean = (
        per_day
        / 24.0
        * _daily_cycle(bucket)
        * _event_multiplier(artist.synthetic, bucket)
    )
    count = _poisson(rng, mean)
    items = []
    for number in range(count):
        offset = rng.randrange(_HOUR)
        quality = rng.lognormvariate(0.0, 1.0)
        ratio_a = rng.random()
        ratio_b = rng.random()
        item_id = f'{stream}_{bucket // _HOUR}_{number}'
        items.append(_Item(item_id, bucket + offset, quality, ratio_a, ratio_b))
    return items


# Items created in the 24 hours before now: now - 24h < created <= now.
def _window_items(
    seed: int, stream: str, artist: ArtistConfig, per_day: float, now_epoch: int
) -> list[_Item]:
    window_start = now_epoch - _DAY
    items = []
    bucket = window_start - window_start % _HOUR
    while bucket <= now_epoch:
        for item in _bucket_items(seed, stream, artist, per_day, bucket):
            if window_start < item.created <= now_epoch:
                items.append(item)
        bucket += _HOUR
    return items


# Share of its first-day total that an item has gathered at a given age.
def _growth(age_seconds: int) -> float:
    return (age_seconds / _DAY) ** 0.6


def _latency(seed: int, stream: str, artist: str, now_epoch: int, calls: int):
    rng = seeded_random(seed, stream, 'latency', artist, now_epoch)
    return datetime.timedelta(seconds=calls * (1 + rng.randrange(3)))


class SyntheticYouTube:
    def __init__(
        self, source: SourceConfig, artists: tuple[ArtistConfig, ...], seed: int
    ):
        self._source = source
        self._artists = _artist_index(artists)
        self._seed = seed
        self._page_size = int(source.options.get('page_size', 50))
        self._max_pages = int(source.options.get('max_pages', 1))

    # Rows are [id, published_at, views, likes, comments].
    def _videos(self, artist: ArtistConfig, now_epoch: int) -> list[list]:
        per_day = float(artist.synthetic.get('youtube_videos_per_day', 0))
        median_views = float(artist.synthetic.get('youtube_views_per_video', 0))
        rows = []
        for item in _window_items(self._seed, 'yt', artist, per_day, now_epoch):
            views = int(median_views * item.quality * _growth(now_epoch - item.created))
            likes = int(views * (0.02 + 0.06 * item.ratio_a))
            comments = int(views * (0.002 + 0.008 * item.ratio_b))
            published = to_iso(datetime.datetime.fromtimestamp(item.created, tz=UTC))
            rows.append([item.item_id, published, views, likes, comments])
        # The search is ordered by view count, so a capped result keeps the largest
        # videos.
        rows.sort(key=_video_sort_key)
        return rows

    def metrics_from_payload(self, payload: dict) -> dict[str, int]:
        views = 0
        likes = 0
        comments = 0
        videos = 0
        for row in payload.get('videos', []):
            videos += 1
            views += row[2]
            likes += row[3]
            comments += row[4]
        return {
            'youtube_views': views,
            'youtube_videos': videos,
            'youtube_likes': likes,
            'youtube_comments': comments,
        }

    def fetch(self, artist: str, now: datetime.datetime, gate: CallGate) -> FetchResult:
        config = self._artists[artist]
        now_epoch = int(now.timestamp())
        videos = self._videos(config, now_epoch)
        total = len(videos)
        request = {
            'endpoint': 'search+videos',
            'q': list(config.keywords),
            'published_after': to_iso(now - datetime.timedelta(days=1)),
            'order': 'viewCount',
            'page_size': self._page_size,
            'max_pages': self._max_pages,
        }

        pages = []
        returned = []
        stopped_early = None
        page = 0
        while page < self._max_pages:
            try:
                gate.acquire('search')
            except TransientError as error:
                # Nothing to return if not even the first page arrived.
                if page == 0:
                    raise
                stopped_early = str(error)
                break
            chunk = videos[page * self._page_size : (page + 1) * self._page_size]
            ids = []
            for row in chunk:
                ids.append(row[0])
            token = None
            if (page + 1) * self._page_size < total:
                token = f'page_{page + 1}'
            pages.append({'page': page, 'ids': ids, 'next_page_token': token})
            returned.extend(chunk)
            page += 1
            if token is None:
                break

        gate.acquire('stats')
        payload = {'total_results': total, 'pages': pages, 'videos': returned}
        metrics = self.metrics_from_payload(payload)
        latency = _latency(self._seed, 'yt', artist, now_epoch, len(pages) + 1)

        if stopped_early is not None:
            detail = f'paging stopped after {len(pages)} page(s): {stopped_early}'
            return FetchResult(
                ObsStatus.PARTIAL, metrics, request, payload, latency, detail
            )
        if len(returned) < total:
            detail = f'{len(returned)} of {total} matching videos returned (page limit)'
            return FetchResult(
                ObsStatus.TRUNCATED, metrics, request, payload, latency, detail
            )
        return FetchResult(ObsStatus.OK, metrics, request, payload, latency, None)


def _video_sort_key(row: list):
    return (-row[2], row[0])


def _post_sort_key(row: list):
    return (-row[1], row[0])


class SyntheticReddit:
    def __init__(
        self, source: SourceConfig, artists: tuple[ArtistConfig, ...], seed: int
    ):
        self._source = source
        self._artists = _artist_index(artists)
        self._seed = seed
        self._page_size = int(source.options.get('page_size', 100))
        self._result_cap = int(source.options.get('result_cap', 1000))

    # Rows are [id, created_utc, upvotes, comments], newest first.
    def _posts(self, artist: ArtistConfig, now_epoch: int) -> list[list]:
        per_day = float(artist.synthetic.get('reddit_posts_per_day', 0))
        median_upvotes = float(artist.synthetic.get('reddit_upvotes_per_post', 40))
        rows = []
        for item in _window_items(self._seed, 'rd', artist, per_day, now_epoch):
            upvotes = int(
                median_upvotes * item.quality * _growth(now_epoch - item.created)
            )
            comments = int(upvotes * (0.05 + 0.25 * item.ratio_a))
            rows.append([item.item_id, item.created, upvotes, comments])
        rows.sort(key=_post_sort_key)
        return rows

    def metrics_from_payload(self, payload: dict) -> dict[str, int]:
        posts = 0
        upvotes = 0
        comments = 0
        for page in payload.get('pages', []):
            for row in page['posts']:
                posts += 1
                upvotes += row[2]
                comments += row[3]
        return {
            'reddit_posts': posts,
            'reddit_upvotes': upvotes,
            'reddit_comments': comments,
        }

    def fetch(self, artist: str, now: datetime.datetime, gate: CallGate) -> FetchResult:
        config = self._artists[artist]
        now_epoch = int(now.timestamp())
        # The search never returns more than result_cap posts, however many exist.
        posts = self._posts(config, now_epoch)[: self._result_cap]
        request = {
            'endpoint': 'search',
            'q': list(config.keywords),
            'created_after': now_epoch - _DAY,
            'sort': 'new',
            'page_size': self._page_size,
        }

        pages = []
        returned = 0
        stopped_early = None
        while True:
            try:
                gate.acquire('listing')
            except TransientError as error:
                if not pages:
                    raise
                stopped_early = str(error)
                break
            chunk = posts[returned : returned + self._page_size]
            returned += len(chunk)
            after = None
            if returned < len(posts):
                after = f't3_{chunk[-1][0]}'
            pages.append({'after': after, 'posts': chunk})
            if after is None:
                break

        payload = {'pages': pages}
        metrics = self.metrics_from_payload(payload)
        latency = _latency(self._seed, 'rd', artist, now_epoch, len(pages))

        if stopped_early is not None:
            detail = f'paging stopped after {len(pages)} page(s): {stopped_early}'
            return FetchResult(
                ObsStatus.PARTIAL, metrics, request, payload, latency, detail
            )
        # At the cap there is no way to tell how many more posts exist.
        if returned >= self._result_cap:
            detail = f'result cap of {self._result_cap} posts reached'
            return FetchResult(
                ObsStatus.TRUNCATED, metrics, request, payload, latency, detail
            )
        return FetchResult(ObsStatus.OK, metrics, request, payload, latency, None)


class SyntheticSpotify:
    def __init__(
        self, source: SourceConfig, artists: tuple[ArtistConfig, ...], seed: int
    ):
        self._source = source
        self._artists = _artist_index(artists)
        self._seed = seed

    def _followers(self, artist: ArtistConfig, now_epoch: int) -> int:
        base = float(artist.synthetic.get('spotify_followers', 0))
        growth = float(artist.synthetic.get('spotify_daily_growth', 0.0))
        days = (now_epoch - int(_SPOTIFY_ANCHOR.timestamp())) / _DAY
        rng = seeded_random(self._seed, 'sp', artist.artist_id, now_epoch // _DAY)
        noise = 1.0 + rng.gauss(0.0, 0.0001)
        return max(0, round(base * (1.0 + growth) ** days * noise))

    def metrics_from_payload(self, payload: dict) -> dict[str, int]:
        return {'spotify_followers': payload['followers']['total']}

    def fetch(self, artist: str, now: datetime.datetime, gate: CallGate) -> FetchResult:
        config = self._artists[artist]
        now_epoch = int(now.timestamp())
        request = {'endpoint': 'artists', 'id': artist}
        gate.acquire('artist')
        payload = {
            'id': artist,
            'name': config.name,
            'followers': {'total': self._followers(config, now_epoch)},
        }
        metrics = self.metrics_from_payload(payload)
        latency = _latency(self._seed, 'sp', artist, now_epoch, 1)
        return FetchResult(ObsStatus.OK, metrics, request, payload, latency, None)

import collections
import datetime
import json
import logging
import threading
import typing
import urllib.parse

from websockets.sync.client import connect

from attention_index.adapters.base import artist_source_id
from attention_index.adapters.bluesky import Bluesky, parse_created_at
from attention_index.adapters.http import DEFAULT_USER_AGENT
from attention_index.alerts import Alerts
from attention_index.config import ArtistConfig, SourceConfig
from attention_index.interfaces import FetchResult
from attention_index.models import ObsStatus
from attention_index.ratelimit import OpenGate
from attention_index.runtime import Clock, Runtime
from attention_index.scheduler import first_time_at_or_after
from attention_index.store import Store
from attention_index.util.timeutil import to_iso
from attention_index.worker import write_observations

_logger = logging.getLogger(__name__)

# The v2 public endpoint. No key is needed for the live stream.
DEFAULT_URL = (
    'wss://jetstream.us-east.bsky.network/xrpc/network.bsky.jetstream.subscribeEvents'
)
SUBPROTOCOL = 'xrpc.v1.json'
POST_COLLECTION = 'app.bsky.feed.post'
METRIC = 'bluesky_posts'

_WINDOW = datetime.timedelta(hours=24)
_DEFAULT_EMIT_SECONDS = 30
_DEFAULT_EMIT_LEAD_SECONDS = 5
_DEFAULT_STALL_SECONDS = 60
_RECONNECT_FIRST_SECONDS = 2.0
_RECONNECT_MAX_SECONDS = 30.0


class StreamPost(typing.NamedTuple):
    artist: str
    uri: str
    created_at: datetime.datetime


class ParsedMessage(typing.NamedTuple):
    seq: int
    time: datetime.datetime
    posts: tuple[StreamPost, ...]


# How far the stream has been read. `time` is the stream's own timestamp of the last
# event of any kind, matched or not, so it says how current the counts are.
class StreamPosition(typing.NamedTuple):
    seq: int | None
    time: datetime.datetime | None
    reconnects: int
    last_error: str | None


# '"bad bunny"' -> 'bad bunny'. The search API treats the quoted text as a phrase; the
# stream has no search, so the same phrase is matched here against the post text.
def phrase_of(query: str) -> str:
    return ' '.join(query.replace('"', ' ').lower().split())


def artist_phrases(artists: tuple[ArtistConfig, ...]) -> tuple[tuple[str, str], ...]:
    phrases = []
    for artist in artists:
        query = artist_source_id(artists, artist.artist_id, 'bluesky_query')
        phrases.append((artist.artist_id, phrase_of(str(query))))
    return tuple(phrases)


def matching_artists(text: str, phrases: tuple[tuple[str, str], ...]) -> list[str]:
    normal = ' '.join(text.lower().split())
    matched = []
    for artist, phrase in phrases:
        if phrase and phrase in normal:
            matched.append(artist)
    return matched


# One stream message. Returns None for anything that is not a well-formed event, so a
# malformed message cannot stop the reader. Events that are not new posts still return
# a ParsedMessage (with no posts), because they advance the stream position.
def parse_message(message, phrases: tuple[tuple[str, str], ...]) -> ParsedMessage | None:
    try:
        event = json.loads(message)
    except ValueError:
        return None
    if not isinstance(event, dict):
        return None
    payload = event.get('payload')
    if not isinstance(payload, dict):
        return None
    seq = payload.get('seq')
    time = parse_created_at(payload.get('time'))
    if not isinstance(seq, int) or isinstance(seq, bool) or time is None:
        return None
    posts = []
    record = payload.get('record')
    if (
        payload.get('operation') == 'create'
        and payload.get('collection') == POST_COLLECTION
        and isinstance(record, dict)
        and isinstance(record.get('text'), str)
    ):
        created_at = parse_created_at(record.get('createdAt'))
        did = payload.get('did')
        rkey = payload.get('rkey')
        if created_at is not None and isinstance(did, str) and isinstance(rkey, str):
            uri = f'at://{did}/{POST_COLLECTION}/{rkey}'
            for artist in matching_artists(record['text'], phrases):
                posts.append(StreamPost(artist, uri, created_at))
    return ParsedMessage(seq, time, tuple(posts))


def subscribe_url(base_url: str, cursor: int | None) -> str:
    params = [('collections', POST_COLLECTION), ('kinds', 'commit')]
    if cursor is not None:
        params.append(('cursor', str(cursor)))
    return base_url + '?' + urllib.parse.urlencode(params)


# Yields raw messages from one connection until it closes or fails.
def websocket_messages(url: str) -> typing.Iterator:
    with connect(
        url,
        subprotocols=[SUBPROTOCOL],
        user_agent_header=DEFAULT_USER_AGENT,
        max_size=2**22,
        open_timeout=20,
    ) as connection:
        while True:
            yield connection.recv(timeout=30)


# Reads the stream on its own thread and keeps the posts that mention an artist. The
# main loop collects them with drain(). After a dropped connection it resumes from the
# last sequence number it processed; the stream then repeats that event, which is
# harmless because posts are keyed by their address.
class StreamReader:
    def __init__(
        self,
        base_url: str,
        phrases: tuple[tuple[str, str], ...],
        messages: typing.Callable[[str], typing.Iterator] = websocket_messages,
    ):
        self._base_url = base_url
        self._phrases = phrases
        self._messages = messages
        self._lock = threading.Lock()
        self._stopped = threading.Event()
        self._thread = None
        self._posts = collections.deque()
        self._seq = None
        self._time = None
        self._reconnects = 0
        self._last_error = None

    def start(self):
        if self._thread is not None:
            return
        self._thread = threading.Thread(target=self._run, name='stream', daemon=True)
        self._thread.start()

    def stop(self):
        self._stopped.set()

    def drain(self) -> tuple[list[StreamPost], StreamPosition]:
        with self._lock:
            posts = list(self._posts)
            self._posts.clear()
            position = StreamPosition(
                self._seq, self._time, self._reconnects, self._last_error
            )
        return posts, position

    def _run(self):
        wait = _RECONNECT_FIRST_SECONDS
        while not self._stopped.is_set():
            received = self._read_once()
            if self._stopped.is_set():
                return
            if received:
                wait = _RECONNECT_FIRST_SECONDS
            with self._lock:
                self._reconnects += 1
            self._stopped.wait(wait)
            wait = min(wait * 2, _RECONNECT_MAX_SECONDS)

    # Reads one connection to its end. Returns True if any message arrived.
    def _read_once(self) -> bool:
        received = False
        with self._lock:
            cursor = self._seq
        try:
            for message in self._messages(subscribe_url(self._base_url, cursor)):
                if self._stopped.is_set():
                    return received
                parsed = parse_message(message, self._phrases)
                if parsed is None:
                    continue
                received = True
                with self._lock:
                    self._seq = parsed.seq
                    self._time = parsed.time
                    self._posts.extend(parsed.posts)
        except Exception as error:  # noqa: BLE001
            # Any failure of the connection is handled the same way: reconnect.
            with self._lock:
                self._last_error = f'{type(error).__name__}: {error}'
            _logger.warning('stream connection ended: %s', error)
        return received


# Posts inside (now - 24h, now]. A post dated in the future by its author is not counted
# until its time comes.
def count_window(posts: dict[str, datetime.datetime], now: datetime.datetime) -> int:
    count = 0
    for created_at in posts.values():
        if now - _WINDOW < created_at <= now:
            count += 1
    return count


# A source that is fed by a live stream instead of scheduled fetches. Every emit_seconds
# it writes the current 24-hour post count per artist as an ordinary observation, so
# snapshots, the formula, publishing and replay work exactly as for a polled source.
#
# The observation's window_end is the stream's own time of its last event. If the
# stream stalls or falls behind, the inputs simply grow older, and the usual CARRIED and
# HALTED thresholds apply without any special case.
class BlueskyStream:
    def __init__(
        self,
        source: SourceConfig,
        artists: tuple[ArtistConfig, ...],
        seed: int,
        store: Store,
        clock: Clock,
        alerts: Alerts,
        reader=None,
        seeder=None,
    ):
        self._source = source
        self._artists = artists
        self._store = store
        self._clock = clock
        self._alerts = alerts
        options = source.options
        self._url = str(options.get('url', DEFAULT_URL))
        self._emit_seconds = int(options.get('emit_seconds', _DEFAULT_EMIT_SECONDS))
        self._emit_lead = int(
            options.get('emit_lead_seconds', _DEFAULT_EMIT_LEAD_SECONDS)
        )
        self._stall_seconds = int(options.get('stall_seconds', _DEFAULT_STALL_SECONDS))
        self._owns_reader = reader is None
        if reader is None:
            reader = StreamReader(self._url, artist_phrases(artists))
        if seeder is None:
            # The search adapter fills in the 24 hours before the stream was joined.
            seeder = Bluesky(source, artists, seed)
        self._reader = reader
        self._seeder = seeder
        self._windows = {}
        self._seeded_at = {}
        self._seed_truncated = {}
        for artist in artists:
            self._windows[artist.artist_id] = {}
        self._stalled = False
        self._active = True

    @property
    def reader(self):
        return self._reader

    @property
    def source_id(self) -> str:
        return self._source.source_id

    @property
    def active(self) -> bool:
        return self._active

    # Start reading and writing. Called at attach, or when this process wins the
    # stream's lease.
    def activate(self):
        self._active = True
        self._reader.start()

    # Stop, and forget what was counted: when this process is activated again another
    # one has been counting in between, so the window is loaded afresh.
    def deactivate(self):
        self._active = False
        self._reader.stop()
        if self._owns_reader:
            self._reader = StreamReader(self._url, artist_phrases(self._artists))
        for artist in self._artists:
            self._windows[artist.artist_id] = {}
        self._seeded_at = {}
        self._seed_truncated = {}
        self._stalled = False

    def attach(
        self, runtime: Runtime, start_time: datetime.datetime, active: bool = True
    ):
        if active:
            self.activate()
        else:
            self._active = False
        first = first_time_at_or_after(self._emit_seconds, -self._emit_lead, start_time)
        runtime.scheduler.schedule_interval(
            self._emit, first, datetime.timedelta(seconds=self._emit_seconds)
        )

    def stop(self):
        self._reader.stop()

    def _seed(self, artist: str, now: datetime.datetime):
        try:
            result = self._seeder.fetch(artist, now, OpenGate())
        except Exception as error:  # noqa: BLE001
            self._alerts.send(
                f'{self._source.source_id}/{artist}: could not load the last 24 hours '
                f'({type(error).__name__}: {error})'
            )
            return
        with self._store.transaction():
            self._store.insert_raw_response(
                None,
                self._source.source_id,
                artist,
                1,
                now,
                result.request,
                result.payload,
            )
        if result.status not in (ObsStatus.OK, ObsStatus.TRUNCATED):
            self._alerts.send(
                f'{self._source.source_id}/{artist}: could not load the last 24 hours '
                f'({result.status.value}: {result.detail})'
            )
            return
        window = self._windows[artist]
        for post in result.payload['posts']:
            created_at = parse_created_at(post['created_at'])
            if created_at is not None:
                window.setdefault(post['uri'], created_at)
        self._seeded_at[artist] = now
        self._seed_truncated[artist] = result.status == ObsStatus.TRUNCATED

    def _note_stall(self, now: datetime.datetime, position: StreamPosition):
        behind = None
        if position.time is not None:
            behind = (now - position.time).total_seconds()
        stalled = behind is None or behind > self._stall_seconds
        if stalled and not self._stalled:
            shown = 'no event received yet'
            if behind is not None:
                shown = f'{behind:.0f}s behind'
            self._alerts.send(
                f'{self._source.source_id}: stream is not current ({shown}; '
                f'last error: {position.last_error})'
            )
        if not stalled and self._stalled:
            self._alerts.send(f'{self._source.source_id}: stream is current again')
        self._stalled = stalled

    def _emit(self, scheduled_time: datetime.datetime):
        if not self._active:
            return
        now = self._clock.now
        posts, position = self._reader.drain()
        # Load the earlier 24 hours first, so a post already known from there is not
        # recorded again as new.
        for artist_config in self._artists:
            if artist_config.artist_id not in self._seeded_at:
                self._seed(artist_config.artist_id, now)
        fresh = {}
        for post in posts:
            window = self._windows[post.artist]
            if post.uri not in window:
                window[post.uri] = post.created_at
                fresh.setdefault(post.artist, []).append(post)
        self._note_stall(now, position)

        for artist_config in self._artists:
            artist = artist_config.artist_id
            window = self._windows[artist]
            for uri in sorted(window):
                if window[uri] <= now - _WINDOW:
                    del window[uri]
            self._write(artist, scheduled_time, now, position, fresh.get(artist, []))

    def _write(
        self,
        artist: str,
        scheduled_time: datetime.datetime,
        now: datetime.datetime,
        position: StreamPosition,
        fresh: list[StreamPost],
    ):
        count = count_window(self._windows[artist], now)
        status = ObsStatus.OK
        detail = None
        seeded_at = self._seeded_at.get(artist)
        if position.time is None:
            status = ObsStatus.PARTIAL
            detail = 'the stream has not delivered an event yet'
        elif seeded_at is None:
            status = ObsStatus.PARTIAL
            detail = 'the last 24 hours have not been loaded yet'
        elif self._seed_truncated[artist] and now < seeded_at + _WINDOW:
            status = ObsStatus.TRUNCATED
            detail = 'the 24 hours before the stream was joined were only partly loaded'

        # The count is as current as the stream is.
        window_end = now
        if position.time is not None and position.time < now:
            window_end = position.time.replace(microsecond=0)

        new_posts = []
        for post in sorted(fresh):
            new_posts.append({'uri': post.uri, 'created_at': to_iso(post.created_at)})
        request = {
            'endpoint': self._url,
            'collections': POST_COLLECTION,
            'emit_seconds': self._emit_seconds,
        }
        payload = {
            'new_posts': new_posts,
            'window_posts': count,
            'stream_seq': position.seq,
            'stream_time': None,
            'reconnects': position.reconnects,
        }
        if position.time is not None:
            payload['stream_time'] = to_iso(position.time)
        metrics = {}
        if status in (ObsStatus.OK, ObsStatus.TRUNCATED):
            metrics = {METRIC: count}
        result = FetchResult(
            status, metrics, request, payload, datetime.timedelta(0), detail, window_end
        )
        with self._store.transaction():
            available_at = self._clock.stamp()
            raw_id = self._store.insert_raw_response(
                None, self._source.source_id, artist, 1, now, request, payload
            )
            write_observations(
                self._store,
                self._source,
                None,
                raw_id,
                artist,
                scheduled_time,
                window_end,
                available_at,
                result,
                False,
                [],
            )

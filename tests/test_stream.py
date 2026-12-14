import datetime
import json
import posixpath

from attention_index import app
from attention_index.adapters.bluesky_stream import (
    BlueskyStream,
    StreamPosition,
    StreamPost,
    StreamReader,
    count_window,
    matching_artists,
    parse_message,
    phrase_of,
    subscribe_url,
)
from attention_index.alerts import LogAlerts
from attention_index.config import load_config
from attention_index.interfaces import FetchResult, TransientError
from attention_index.models import ObsStatus, RunMode
from attention_index.runtime import Clock, Mode, Runtime
from attention_index.store import Store
from attention_index.util.timeutil import to_iso, utc

START = utc(2026, 12, 12, 9, 0, 0)
PHRASES = (('bad_bunny', 'bad bunny'), ('charli_xcx', 'charli xcx'))


def _message(seq: int, time: datetime.datetime, text: str, rkey: str | None = None):
    if rkey is None:
        rkey = f'k{seq}'
    stamp = time.strftime('%Y-%m-%dT%H:%M:%S.%fZ')
    return json.dumps(
        {
            '$type': 'message',
            'payload': {
                'did': 'did:plc:abc',
                'seq': seq,
                'time': stamp,
                'operation': 'create',
                'collection': 'app.bsky.feed.post',
                'rkey': rkey,
                'record': {'text': text, 'createdAt': stamp},
            },
        }
    )


def test_phrase_matching():
    assert phrase_of('"Bad  Bunny"') == 'bad bunny'
    assert matching_artists('I saw BAD\nbunny live', PHRASES) == ['bad_bunny']
    assert matching_artists('bad bunny and Charli XCX', PHRASES) == [
        'bad_bunny',
        'charli_xcx',
    ]
    assert matching_artists('a bad day for bunnies', PHRASES) == []


def test_parse_message_keeps_matching_new_posts_only():
    time = utc(2026, 12, 12, 9, 0, 5)
    parsed = parse_message(_message(7, time, 'Bad Bunny!'), PHRASES)
    assert parsed.seq == 7
    assert parsed.time == time
    assert parsed.posts == (
        StreamPost('bad_bunny', 'at://did:plc:abc/app.bsky.feed.post/k7', time),
    )
    # Unrelated posts and deletes still move the stream position forward.
    assert parse_message(_message(8, time, 'hello'), PHRASES).posts == ()
    delete = json.loads(_message(9, time, 'bad bunny'))
    delete['payload']['operation'] = 'delete'
    del delete['payload']['record']
    assert parse_message(json.dumps(delete), PHRASES).posts == ()
    # Malformed input is skipped, never raised.
    assert parse_message('not json', PHRASES) is None
    assert parse_message('{"payload": {"seq": "x"}}', PHRASES) is None
    assert parse_message('[1]', PHRASES) is None


def test_subscribe_url_carries_the_cursor():
    assert subscribe_url('wss://h/p', None) == (
        'wss://h/p?collections=app.bsky.feed.post&kinds=commit'
    )
    assert subscribe_url('wss://h/p', 42).endswith('&cursor=42')


def test_count_window_boundaries():
    now = utc(2026, 12, 12, 9, 0, 0)
    posts = {
        'in': now - datetime.timedelta(hours=1),
        'now': now,
        'edge': now - datetime.timedelta(hours=24),
        'future': now + datetime.timedelta(seconds=1),
    }
    assert count_window(posts, now) == 2


# A dropped connection is resumed from the last sequence number, and the event the
# stream then repeats is not counted twice.
def test_reader_resumes_from_cursor_without_double_counting():
    time = utc(2026, 12, 12, 9, 0, 0)
    urls = []
    reader_box = []

    def messages(url):
        urls.append(url)
        if len(urls) == 1:
            yield _message(1, time, 'bad bunny')
            yield _message(2, time, 'bad bunny')
            raise ConnectionError('dropped')
        yield _message(2, time, 'bad bunny')
        yield _message(3, time, 'charli xcx')
        reader_box[0].stop()
        yield _message(4, time, 'never read')

    reader = StreamReader('wss://h/p', PHRASES, messages)
    reader_box.append(reader)
    reader._stopped.wait = lambda seconds: None
    reader._run()
    posts, position = reader.drain()
    assert urls[0].endswith('kinds=commit')
    assert urls[1].endswith('cursor=2')
    assert position.seq == 3
    assert position.reconnects == 1
    assert 'dropped' in position.last_error

    # The window is keyed by post address, so the repeated event adds nothing.
    window = {}
    for post in posts:
        window[(post.artist, post.uri)] = post.created_at
    assert len(posts) == 4
    assert len(window) == 3
    assert reader.drain()[0] == []


class _ScriptedReader:
    def __init__(self):
        self._posts = []
        self._position = StreamPosition(None, None, 0, None)
        self.started = False

    def start(self):
        self.started = True

    def stop(self):
        return

    def feed(self, posts, seq, time):
        self._posts.extend(posts)
        self._position = StreamPosition(seq, time, 0, None)

    def drain(self):
        posts = self._posts
        self._posts = []
        return posts, self._position


class _Seeder:
    def __init__(self, posts, status=ObsStatus.OK, fail_times=0):
        self._posts = posts
        self._status = status
        self._fail_times = fail_times
        self.calls = 0

    def fetch(self, artist, now, gate):
        self.calls += 1
        if self._fail_times > 0:
            self._fail_times -= 1
            raise TransientError('search is down')
        posts = []
        for uri, created_at in self._posts.get(artist, []):
            posts.append({'uri': uri, 'created_at': to_iso(created_at)})
        payload = {'posts': posts}
        return FetchResult(
            self._status, {}, {'q': artist}, payload, datetime.timedelta(0), None
        )


class _World:
    def __init__(self, tmp_path, seeder):
        config = load_config('config/live', 'sources_stream.yaml')
        self.config = config
        self.store = Store(posixpath.join(str(tmp_path), 's.db'))
        self.clock = Clock(START)
        self.alerts = LogAlerts()
        self.reader = _ScriptedReader()
        self.stream = BlueskyStream(
            config.source('bluesky'),
            config.artists,
            config.seed,
            self.store,
            self.clock,
            self.alerts,
            self.reader,
            seeder,
        )

    def emit(self, at):
        self.clock.measure_time(at)
        self.stream._emit(at)

    def last(self, artist):
        return self.store.conn.execute(
            'SELECT value, status, window_end, available_at, detail FROM observations '
            'WHERE artist = ? ORDER BY obs_id DESC LIMIT 1',
            (artist,),
        ).fetchone()


def _post(artist, name, created_at):
    return StreamPost(artist, f'at://did/app.bsky.feed.post/{name}', created_at)


def test_stream_counts_seed_plus_new_posts_and_expires_old_ones(tmp_path):
    old = START - datetime.timedelta(hours=23, minutes=59, seconds=30)
    seeder = _Seeder(
        {
            'bad_bunny': [
                ('at://did/app.bsky.feed.post/s1', old),
                ('at://did/app.bsky.feed.post/s2', START - datetime.timedelta(hours=1)),
            ]
        }
    )
    world = _World(tmp_path, seeder)
    t1 = START + datetime.timedelta(seconds=25)
    world.reader.feed(
        [
            _post('bad_bunny', 'n1', START + datetime.timedelta(seconds=3)),
            # Already known from the seed: not counted again.
            _post('bad_bunny', 's2', START - datetime.timedelta(hours=1)),
        ],
        10,
        t1 - datetime.timedelta(seconds=1),
    )
    world.emit(t1)
    value, status, window_end, available_at, _ = world.last('bad_bunny')
    assert (value, status) == (3.0, 'OK')
    # The data is as current as the stream, one second behind the clock here.
    assert window_end == '2026-12-12T09:00:24Z'
    assert available_at == '2026-12-12T09:00:25Z'
    assert world.last('charli_xcx')[:2] == (0.0, 'OK')
    assert seeder.calls == 3

    # 30 seconds later the oldest seeded post has left the 24-hour window.
    t2 = t1 + datetime.timedelta(seconds=30)
    world.reader.feed([], 11, t2)
    world.emit(t2)
    assert world.last('bad_bunny')[:2] == (2.0, 'OK')
    assert seeder.calls == 3

    # Each emit stored what was new, so the count can be rebuilt from raw responses.
    rows = world.store.conn.execute(
        "SELECT payload_json FROM raw_responses WHERE artist = 'bad_bunny' ORDER BY "
        'raw_id'
    ).fetchall()
    assert len(json.loads(rows[0][0])['posts']) == 2
    assert len(json.loads(rows[1][0])['new_posts']) == 1
    assert json.loads(rows[2][0])['new_posts'] == []
    world.store.close()


def test_no_value_until_the_stream_and_the_seed_are_both_in(tmp_path):
    seeder = _Seeder({}, fail_times=3)
    world = _World(tmp_path, seeder)
    t1 = START + datetime.timedelta(seconds=25)
    world.emit(t1)
    value, status, _, _, detail = world.last('bad_bunny')
    assert (value, status) == (None, 'PARTIAL')
    assert 'not delivered' in detail

    t2 = t1 + datetime.timedelta(seconds=30)
    world.reader.feed([], 5, t2)
    world.emit(t2)
    assert world.last('bad_bunny')[:2] == (0.0, 'OK')
    world.store.close()


def test_truncated_seed_marks_the_count_as_a_lower_bound_for_a_day(tmp_path):
    seeder = _Seeder({}, status=ObsStatus.TRUNCATED)
    world = _World(tmp_path, seeder)
    t1 = START + datetime.timedelta(seconds=25)
    world.reader.feed([], 1, t1)
    world.emit(t1)
    assert world.last('bad_bunny')[1] == 'TRUNCATED'
    t2 = t1 + datetime.timedelta(hours=24)
    world.reader.feed([], 2, t2)
    world.emit(t2)
    assert world.last('bad_bunny')[1] == 'OK'
    world.store.close()


# A stream that stops delivering is not reported as fresh: window_end stays at the last
# event, one alert is raised, and one more when it recovers.
def test_stalled_stream_ages_and_alerts_once(tmp_path):
    world = _World(tmp_path, _Seeder({}))
    t1 = START + datetime.timedelta(seconds=25)
    world.reader.feed([], 1, t1)
    world.emit(t1)
    for step in range(1, 6):
        world.emit(t1 + datetime.timedelta(seconds=30 * step))
    _, status, window_end, available_at, _ = world.last('bad_bunny')
    assert status == 'OK'
    assert window_end == to_iso(t1)
    assert available_at == to_iso(t1 + datetime.timedelta(seconds=150))
    stalls = []
    for text in world.alerts.sent:
        if 'not current' in text:
            stalls.append(text)
    assert len(stalls) == 1

    t7 = t1 + datetime.timedelta(seconds=180)
    world.reader.feed([_post('bad_bunny', 'late', t7)], 2, t7)
    world.emit(t7)
    assert world.last('bad_bunny')[:3] == (1.0, 'OK', to_iso(t7))
    assert world.alerts.sent[-1].endswith('current again')
    world.store.close()


class _SteppingClock(Clock):
    def __init__(self, start, step_seconds):
        super().__init__(start)
        self._wall = start
        self._step = datetime.timedelta(seconds=step_seconds)

    def wall_time(self):
        self._wall += self._step
        return self._wall


# The whole pipeline with a stream source and the fast value switched on. The other
# three sources are replaced by the synthetic ones, so no network is used.
def test_stream_source_and_indicative_value_end_to_end(tmp_path, monkeypatch):
    store, feed, reader, config = _run_end_to_end(tmp_path, monkeypatch, None)
    assert reader.started
    by_mode = dict(
        store.conn.execute(
            'SELECT r.mode, COUNT(*) FROM index_values v JOIN runs r '
            'ON r.run_id = v.run_id GROUP BY r.mode'
        ).fetchall()
    )
    # Official ticks at 09:15 and 09:30; a fast value every minute from 09:08 on.
    assert by_mode[RunMode.LIVE.value] == 2 * 3
    assert by_mode[RunMode.INDICATIVE.value] == 30 * 3
    ages = store.conn.execute(
        "SELECT MAX(i.age_seconds) FROM index_inputs i WHERE i.metric = 'bluesky_posts'"
    ).fetchone()[0]
    assert ages <= 10

    # The two feeds are separate files, and both runs replay exactly.
    with open(posixpath.join(feed, 'ticks.jsonl')) as handle:
        assert len(handle.readlines()) == 6
    with open(posixpath.join(feed, 'indicative', 'ticks.jsonl')) as handle:
        assert len(handle.readlines()) == 90
    for result in app.verify(store, config):
        assert result.replay_mismatches == 0
        assert result.snapshot_mismatches == 0
    store.close()


# The stream delivers nothing from 09:12 to 09:16. Values in that gap are flagged as
# carried, never shown as fresh, and the count is right again afterwards.
def test_stream_outage_is_flagged_and_recovers_without_double_counting(
    tmp_path, monkeypatch
):
    gap = (utc(2026, 12, 1, 9, 12, 0), utc(2026, 12, 1, 9, 16, 0))
    store, _, _, config = _run_end_to_end(tmp_path, monkeypatch, gap)
    rows = store.conn.execute(
        'SELECT v.tick_at, v.status, v.flags_json FROM index_values v JOIN runs r '
        "ON r.run_id = v.run_id WHERE r.mode = 'INDICATIVE' AND v.artist = 'bad_bunny' "
        'ORDER BY v.tick_at'
    ).fetchall()
    statuses = {}
    for tick_at, status, flags in rows:
        statuses[tick_at[11:16]] = (status, flags)
    assert statuses['09:11'][0] == 'OK'
    assert statuses['09:12'][0] == 'OK'
    # More than 90 seconds without stream data: carried, and the flag names the input.
    assert statuses['09:14'][0] == 'CARRIED'
    assert 'bluesky_posts' in statuses['09:14'][1]
    assert statuses['09:16'][0] == 'CARRIED'
    assert statuses['09:17'][0] == 'OK'
    # The official 09:15 tick fell inside the gap and says so too.
    official = store.conn.execute(
        'SELECT v.status FROM index_values v JOIN runs r ON r.run_id = v.run_id '
        "WHERE r.mode = 'LIVE' AND v.artist = 'bad_bunny' AND v.tick_at = ?",
        ('2026-12-01T09:15:00Z',),
    ).fetchone()[0]
    assert official == 'CARRIED'

    # One post per emit was created, also during the gap; after recovery the stream
    # replays them, and each is counted exactly once.
    last = store.conn.execute(
        "SELECT value FROM observations WHERE artist = 'bad_bunny' AND "
        "metric = 'bluesky_posts' AND status = 'OK' ORDER BY obs_id DESC LIMIT 1"
    ).fetchone()[0]
    emits = store.conn.execute(
        "SELECT COUNT(*) FROM observations WHERE artist = 'bad_bunny' AND "
        "metric = 'bluesky_posts'"
    ).fetchone()[0]
    assert last == emits
    for result in app.verify(store, config):
        assert result.replay_mismatches == 0
    store.close()


def _run_end_to_end(tmp_path, monkeypatch, gap):
    config = load_config('config/live', 'sources_stream.yaml')
    synthetic = load_config('config')
    sources = [config.source('bluesky')]
    for source in synthetic.sources:
        if source.source_id != 'reddit':
            sources.append(source)
    config = config._replace(artists=_with_ids(synthetic, config), sources=tuple(sources))

    reader = _ScriptedReader()
    seeder = _Seeder({})

    def build(source, artists, seed, store, clock, alerts):
        stream = _LiveFed(source, artists, seed, store, clock, alerts, reader, seeder)
        stream.gap = gap
        return stream

    monkeypatch.setattr('attention_index.collector.load_stream', build)
    formulas = posixpath.join(str(tmp_path), 'formulas')
    _write_formula(formulas)
    store = Store(posixpath.join(str(tmp_path), 'live.db'))
    start = utc(2026, 12, 1, 9, 7, 30)
    feed = posixpath.join(str(tmp_path), 'feed')
    app.run_live(
        store,
        config,
        0.5,
        'stream_test',
        LogAlerts(),
        formulas,
        feed_dir=feed,
        clock=_SteppingClock(start, 1),
        sleep_seconds=0.0,
    )
    return store, feed, reader, config


# Keeps the scripted stream current: each emit first advances the stream's clock.
# During `gap` nothing is delivered; afterwards the missed posts arrive, together with
# a repeat of the last post seen before the gap, as a resumed stream does.
class _LiveFed(BlueskyStream):
    gap = None
    _missed = ()
    _last = None

    def _emit(self, scheduled_time):
        post = _post('bad_bunny', to_iso(scheduled_time), scheduled_time)
        if self.gap is not None and self.gap[0] <= scheduled_time < self.gap[1]:
            self._missed = (*self._missed, post)
        else:
            posts = [*self._missed, post]
            if self._missed:
                posts.insert(0, self._last)
            self._missed = ()
            self._last = post
            self.reader.feed(posts, 1, scheduled_time)
        super()._emit(scheduled_time)


def _with_ids(synthetic, live):
    artists = []
    for artist in synthetic.artists:
        artists.append(artist._replace(ids=live.artist(artist.artist_id).ids))
    return tuple(artists)


def _write_formula(directory: str):
    import os

    os.makedirs(directory)
    with open(posixpath.join(directory, 'stream_test.yaml'), 'w') as handle:
        handle.write(
            'id: stream_test\n'
            'function: attention_index.formulas.WEIGHTED_LOG\n'
            'params:\n'
            '  scale: 100\n'
            '  weights:\n'
            '    youtube_views: 0.5\n'
            '    bluesky_posts: 0.3\n'
            '    spotify_followers: 0.2\n'
        )


def test_runtime_mode_is_unchanged_for_poll_only_configs():
    config = load_config('config')
    for source in config.sources:
        assert source.mode == 'poll'
    assert config.indicative_interval_seconds is None
    assert Runtime(Mode.BACKTEST, Clock(START), START) is not None

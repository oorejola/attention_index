import posixpath
import typing

import yaml


class ArtistConfig(typing.NamedTuple):
    artist_id: str
    name: str
    keywords: tuple[str, ...]
    # Parameters for the synthetic data generator only.
    synthetic: dict
    # Identifiers that live sources need, for example a channel id or an article title.
    # Each adapter documents the keys it reads.
    ids: dict


class SourceConfig(typing.NamedTuple):
    source_id: str
    # Dotted path to the adapter class.
    adapter: str
    cadence_seconds: int
    # Collection starts this long before each cadence boundary, so the result is normally
    # available by the publish tick on that boundary.
    lead_seconds: int
    # Artist n starts n * stagger_seconds later, so jobs do not all fire at once.
    stagger_seconds: int
    # Declared schema: metric name -> 'int' or 'float'. Payloads are validated against it.
    metrics: dict[str, str]
    rate_per_minute: int
    # Call kind -> calls allowed per quota day. Empty means no daily quota.
    quotas: dict[str, int]
    # Hour of day (UTC) at which the daily quota resets.
    quota_reset_utc_hour: int
    max_attempts: int
    backoff_base_seconds: int
    backoff_max_seconds: int
    lease_seconds: int
    breaker_failures: int
    breaker_open_seconds: int
    # Age is tick time minus window_end. Above carried_after the tick is flagged CARRIED,
    # above halt_after it is HALTED.
    carried_after_seconds: int
    halt_after_seconds: int
    # Adapter-specific settings, for example page_size and max_pages.
    options: dict
    # Optional second fetch per slot, this long before the cadence boundary. The first
    # fetch (lead_seconds) is the safety net; this one is as late as is safe, so the
    # tick normally uses data only seconds old. None switches it off.
    refresh_lead_seconds: int | None = None
    # Artist n's second fetch starts n * refresh_stagger_seconds later.
    refresh_stagger_seconds: int = 2
    # 'poll': fetched by scheduled jobs through a SourceAdapter.
    # 'stream': fed continuously; `adapter` is then a stream class that writes its own
    # observations (see adapters/bluesky_stream.py).
    mode: str = 'poll'


class Config(typing.NamedTuple):
    seed: int
    publish_interval_seconds: int
    artists: tuple[ArtistConfig, ...]
    sources: tuple[SourceConfig, ...]
    # Optional fast value between official ticks, in seconds. None switches it off.
    indicative_interval_seconds: int | None = None
    # When collection and publishing are separate processes: how long, in real seconds,
    # the publisher waits after a tick time for a collector that is alive but has not
    # yet confirmed it has written everything before that time.
    publish_grace_seconds: float = 2.0

    def source(self, source_id: str) -> SourceConfig:
        for source in self.sources:
            if source.source_id == source_id:
                return source
        raise KeyError(f"unknown source '{source_id}'")

    def artist(self, artist_id: str) -> ArtistConfig:
        for artist in self.artists:
            if artist.artist_id == artist_id:
                return artist
        raise KeyError(f"unknown artist '{artist_id}'")

    # metric name -> the source that produces it
    def metric_sources(self) -> dict[str, SourceConfig]:
        result = {}
        for source in self.sources:
            for metric in source.metrics:
                if metric in result:
                    raise ValueError(f"metric '{metric}' is declared by two sources")
                result[metric] = source
        return result


_VALID_METRIC_TYPES = frozenset({'int', 'float'})


def _read_yaml(path: str) -> dict:
    with open(path) as handle:
        return yaml.safe_load(handle)


def _parse_artist(raw: dict) -> ArtistConfig:
    return ArtistConfig(
        raw['id'],
        raw['name'],
        tuple(raw['keywords']),
        raw.get('synthetic', {}),
        raw.get('ids', {}),
    )


def _parse_source(source_id: str, raw: dict) -> SourceConfig:
    for metric, metric_type in raw['metrics'].items():
        if metric_type not in _VALID_METRIC_TYPES:
            raise ValueError(f"metric '{metric}' has invalid type '{metric_type}'")
    if raw['carried_after_seconds'] >= raw['halt_after_seconds']:
        raise ValueError(f"source '{source_id}': carried_after must be below halt_after")
    mode = raw.get('mode', 'poll')
    if mode not in ('poll', 'stream'):
        raise ValueError(f"source '{source_id}': mode must be 'poll' or 'stream'")
    refresh_lead = raw.get('refresh_lead_seconds')
    if refresh_lead is not None and not 0 < refresh_lead < raw['lead_seconds']:
        raise ValueError(
            f"source '{source_id}': refresh_lead_seconds must be above 0 and below "
            'lead_seconds'
        )
    return SourceConfig(
        source_id,
        raw['adapter'],
        raw['cadence_seconds'],
        raw['lead_seconds'],
        raw['stagger_seconds'],
        dict(raw['metrics']),
        raw['rate_per_minute'],
        dict(raw.get('quotas', {})),
        raw.get('quota_reset_utc_hour', 0),
        raw['max_attempts'],
        raw['backoff_base_seconds'],
        raw['backoff_max_seconds'],
        raw['lease_seconds'],
        raw['breaker_failures'],
        raw['breaker_open_seconds'],
        raw['carried_after_seconds'],
        raw['halt_after_seconds'],
        dict(raw.get('options', {})),
        refresh_lead,
        raw.get('refresh_stagger_seconds', 2),
        mode,
    )


# sources_file lets one artist list be combined with different source setups.
def load_config(config_dir: str, sources_file: str = 'sources.yaml') -> Config:
    artists_raw = _read_yaml(posixpath.join(config_dir, 'artists.yaml'))
    sources_raw = _read_yaml(posixpath.join(config_dir, sources_file))

    artists = []
    for raw in artists_raw['artists']:
        artists.append(_parse_artist(raw))

    sources = []
    for source_id in sorted(sources_raw['sources']):
        sources.append(_parse_source(source_id, sources_raw['sources'][source_id]))

    config = Config(
        sources_raw['seed'],
        sources_raw['publish_interval_seconds'],
        tuple(artists),
        tuple(sources),
        sources_raw.get('indicative_interval_seconds'),
        float(sources_raw.get('publish_grace_seconds', 2.0)),
    )
    # Fails early if two sources declare the same metric name.
    config.metric_sources()
    return config

import datetime
import importlib
import math
import random

from attention_index.config import ArtistConfig, SourceConfig
from attention_index.interfaces import FetchResult, PermanentError, SourceAdapter
from attention_index.models import ObsStatus
from attention_index.util.jsonutil import sha256_hex


# A random stream that depends only on the given parts, never on process state.
def seeded_random(*parts) -> random.Random:
    texts = []
    for part in parts:
        texts.append(str(part))
    digest = sha256_hex('|'.join(texts))
    return random.Random(int(digest[:16], 16))


# Checks metrics against the declared schema (metric name -> 'int' or 'float').
# Returns None when valid, otherwise the first problem found.
def validate_metrics(declared: dict[str, str], metrics: dict) -> str | None:
    for metric in sorted(declared):
        if metric not in metrics:
            return f"missing metric '{metric}'"
        value = metrics[metric]
        type_name = type(value).__name__
        expected = declared[metric]
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            return f"metric '{metric}' has type {type_name}, expected {expected}"
        if expected == 'int' and not isinstance(value, int):
            return f"metric '{metric}' has type {type_name}, expected int"
        if math.isnan(value) or math.isinf(value):
            return f"metric '{metric}' is not a finite number"
        if value < 0:
            return f"metric '{metric}' is negative"
    return None


def load_adapter(
    source: SourceConfig, artists: tuple[ArtistConfig, ...], seed: int
) -> SourceAdapter:
    module_name, _, class_name = source.adapter.rpartition('.')
    module = importlib.import_module(module_name)
    adapter_class = getattr(module, class_name)
    return adapter_class(source, artists, seed)


# A stream source is built with the store, clock and alerts as well, because it writes
# its own observations instead of answering fetches.
def load_stream(
    source: SourceConfig,
    artists: tuple[ArtistConfig, ...],
    seed: int,
    store,
    clock,
    alerts,
):
    module_name, _, class_name = source.adapter.rpartition('.')
    module = importlib.import_module(module_name)
    stream_class = getattr(module, class_name)
    return stream_class(source, artists, seed, store, clock, alerts)


# ---- Helpers for live adapters ---------------------------------------------------------


# The identifier a live source needs for an artist, from the `ids` block of the artist
# config. A missing id is a configuration error, so retrying will not help.
def artist_source_id(artists: tuple[ArtistConfig, ...], artist_id: str, key: str):
    for artist in artists:
        if artist.artist_id == artist_id:
            if key not in artist.ids:
                raise PermanentError(f"artist '{artist_id}' has no '{key}' in its ids")
            return artist.ids[key]
    raise PermanentError(f"unknown artist '{artist_id}'")


# The source answered, but not in the shape the adapter understands. The start of the
# body is kept so the change can be investigated from the stored raw response.
def invalid_result(
    request: dict, body_text: str, detail: str, elapsed_seconds: float
) -> FetchResult:
    return FetchResult(
        ObsStatus.INVALID,
        {},
        request,
        {'unparsed_body': body_text[:4000]},
        datetime.timedelta(seconds=elapsed_seconds),
        detail,
    )

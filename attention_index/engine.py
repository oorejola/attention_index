import datetime
import json
import math
import typing

from attention_index.config import Config, SourceConfig
from attention_index.interfaces import FormulaFunction, FormulaSpec
from attention_index.models import (
    IndexTick,
    Observation,
    ObsStatus,
    Snapshot,
    TickInput,
    TickStatus,
)
from attention_index.snapshot import snapshot
from attention_index.store import Store
from attention_index.util.jsonutil import canonical_json
from attention_index.util.timeutil import to_iso

CARRIED_FLAG = 'CARRIED:'
HALTED_FLAG = 'HALTED:'
MISSING_FLAG = 'MISSING:'
TRUNCATED_FLAG = 'TRUNCATED:'
REVISION_FLAG = 'REVISION:'
ESTIMATED_FLAG = 'ESTIMATED_AVAILABILITY'


class Assessment(typing.NamedTuple):
    status: TickStatus
    inputs: tuple[TickInput, ...]
    flags: tuple[str, ...]


def input_age_seconds(tick_at: datetime.datetime, obs: Observation) -> int:
    return int((tick_at - obs.window_end).total_seconds())


# What the stored form of a dict looks like after it has been written and read back.
# Formula state always passes through this, so the live path and replay see the same
# object (tuples become lists, keys become strings, floats are unchanged).
def json_round_trip(value: dict) -> dict:
    return json.loads(canonical_json(value))


# The formula sees only the metrics it declared. Lineage records exactly those, so a
# snapshot rebuilt from lineage is the same object the formula saw live.
def restrict_snapshot(full: Snapshot, required: frozenset) -> Snapshot:
    observations = {}
    for metric in sorted(required):
        if metric in full.observations:
            observations[metric] = full.observations[metric]
    return Snapshot(full.artist, full.as_of, observations)


# Decides the tick status from the observations alone. Shared by publishing and replay.
def assess(
    required: frozenset,
    observations: dict[str, Observation],
    tick_at: datetime.datetime,
    metric_sources: dict[str, SourceConfig],
) -> Assessment:
    inputs = []
    flags = set()
    missing = False
    halted = False
    carried = False
    for metric in sorted(required):
        if metric not in metric_sources:
            raise KeyError(f"metric '{metric}' is not produced by any configured source")
        if metric not in observations:
            missing = True
            flags.add(MISSING_FLAG + metric)
            continue
        obs = observations[metric]
        source = metric_sources[metric]
        age = input_age_seconds(tick_at, obs)
        is_carried = age > source.carried_after_seconds
        if age > source.halt_after_seconds:
            halted = True
            flags.add(HALTED_FLAG + metric)
        elif is_carried:
            carried = True
            flags.add(CARRIED_FLAG + metric)
        if obs.status == ObsStatus.TRUNCATED:
            flags.add(TRUNCATED_FLAG + metric)
        if obs.estimated_availability:
            flags.add(ESTIMATED_FLAG)
        inputs.append(
            TickInput(metric, obs.obs_id, obs.value, obs.status, age, is_carried)
        )

    status = TickStatus.OK
    if missing:
        status = TickStatus.NOT_READY
    elif halted:
        status = TickStatus.HALTED
    elif carried:
        status = TickStatus.CARRIED
    return Assessment(status, tuple(inputs), tuple(sorted(flags)))


def compute_tick(
    store: Store,
    config: Config,
    spec: FormulaSpec,
    function: FormulaFunction,
    run_id: int,
    artist: str,
    tick_at: datetime.datetime,
    prev_state: dict,
    published_at: datetime.datetime,
) -> IndexTick:
    required = function.required_metrics(spec.params)
    visible = restrict_snapshot(snapshot(store, artist, tick_at), required)
    assessment = assess(required, visible.observations, tick_at, config.metric_sources())

    value = None
    components = {}
    state = prev_state
    if assessment.status in (TickStatus.OK, TickStatus.CARRIED):
        result = function.compute(visible, json_round_trip(prev_state), spec.params)
        # A value that cannot be stored as a number must never be published.
        if not math.isfinite(result.value):
            raise ValueError(
                f'formula {spec.formula_id} returned {result.value} for {artist} '
                f'at {to_iso(tick_at)}'
            )
        value = result.value
        components = result.components
        state = result.state

    return IndexTick(
        None,
        run_id,
        artist,
        tick_at,
        0,
        None,
        spec.formula_id,
        spec.formula_hash,
        value,
        assessment.status,
        components,
        state,
        assessment.inputs,
        assessment.flags,
        published_at,
    )


# The value row a tick at before_tick takes its state from: the latest earlier tick of
# the same run and artist, at its highest revision. before_value_id limits the search to
# rows that already existed when a given row was written, which is what replay needs.
def previous_value_id(
    store: Store,
    run_id: int,
    artist: str,
    before_tick: datetime.datetime,
    before_value_id: int | None = None,
) -> int | None:
    sql = (
        'SELECT value_id FROM index_values '
        'WHERE run_id = ? AND artist = ? AND tick_at < ?'
    )
    params = [run_id, artist, to_iso(before_tick)]
    if before_value_id is not None:
        sql += ' AND value_id < ?'
        params.append(before_value_id)
    sql += ' ORDER BY tick_at DESC, revision DESC LIMIT 1'
    row = store.conn.execute(sql, params).fetchone()
    if row is None:
        return None
    return row[0]


def previous_state(
    store: Store,
    run_id: int,
    artist: str,
    before_tick: datetime.datetime,
    before_value_id: int | None = None,
) -> dict:
    value_id = previous_value_id(store, run_id, artist, before_tick, before_value_id)
    if value_id is None:
        return {}
    row = store.conn.execute(
        'SELECT state_json FROM index_values WHERE value_id = ?', (value_id,)
    ).fetchone()
    return json.loads(row[0])

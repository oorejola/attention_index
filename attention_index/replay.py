import datetime
import typing

from attention_index.config import Config
from attention_index.destination import read_tick, tick_to_dict
from attention_index.engine import (
    CARRIED_FLAG,
    ESTIMATED_FLAG,
    HALTED_FLAG,
    MISSING_FLAG,
    REVISION_FLAG,
    TRUNCATED_FLAG,
    Assessment,
    assess,
    input_age_seconds,
    json_round_trip,
    previous_state,
    previous_value_id,
    restrict_snapshot,
)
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
from attention_index.util.timeutil import to_iso


class ReplayResult(typing.NamedTuple):
    value_id: int
    artist: str
    tick_at: datetime.datetime
    stored_status: TickStatus
    replayed_status: TickStatus
    stored_value: float | None
    replayed_value: float | None
    # Stored flags without the REVISION:<reason> annotation, which is not derived.
    stored_flags: tuple[str, ...]
    replayed_flags: tuple[str, ...]
    value_match: bool
    status_match: bool
    flags_match: bool
    inputs_match: bool
    components_match: bool
    state_match: bool
    formula_match: bool
    # True only when every check above passed.
    match: bool
    # The names of the checks that failed.
    problems: tuple[str, ...]


class Mismatch(typing.NamedTuple):
    value_id: int
    artist: str
    tick_at: datetime.datetime
    # 'replay' or 'snapshot'
    kind: str
    detail: str


class VerifyResult(typing.NamedTuple):
    run_id: int
    values_checked: int
    replay_mismatches: int
    snapshot_mismatches: int
    mismatches: tuple[Mismatch, ...]


def _lineage_observations(store: Store, tick: IndexTick) -> dict[str, Observation]:
    observations = {}
    for item in tick.inputs:
        observations[item.metric] = store.get_observation(item.obs_id)
    return observations


# Without the config the age thresholds are unknown, so which inputs were carried or
# halted is taken from the stored row. Everything else is derived again.
def _assess_from_lineage(
    required: frozenset, tick: IndexTick, observations: dict[str, Observation]
) -> Assessment:
    stored_carried = {}
    for item in tick.inputs:
        stored_carried[item.metric] = item.carried
    inputs = []
    flags = set()
    missing = False
    halted = False
    carried = False
    for metric in sorted(required):
        if metric not in observations:
            missing = True
            flags.add(MISSING_FLAG + metric)
            continue
        obs = observations[metric]
        age = input_age_seconds(tick.tick_at, obs)
        if HALTED_FLAG + metric in tick.flags:
            halted = True
            flags.add(HALTED_FLAG + metric)
        elif stored_carried[metric]:
            carried = True
            flags.add(CARRIED_FLAG + metric)
        if obs.status == ObsStatus.TRUNCATED:
            flags.add(TRUNCATED_FLAG + metric)
        if obs.estimated_availability:
            flags.add(ESTIMATED_FLAG)
        inputs.append(
            TickInput(
                metric, obs.obs_id, obs.value, obs.status, age, stored_carried[metric]
            )
        )
    status = TickStatus.OK
    if missing:
        status = TickStatus.NOT_READY
    elif halted:
        status = TickStatus.HALTED
    elif carried:
        status = TickStatus.CARRIED
    return Assessment(status, tuple(inputs), tuple(sorted(flags)))


# Recomputes one stored value from its recorded lineage only: the observation rows named
# in index_inputs and the state of the value row that preceded it. The comparison is
# exact. With a config, the carried and halted decisions are re-derived from the
# thresholds as well.
def replay_value(
    store: Store,
    value_id: int,
    function: FormulaFunction,
    spec: FormulaSpec,
    config: Config | None = None,
) -> ReplayResult:
    tick = read_tick(store, value_id)
    required = function.required_metrics(spec.params)
    observations = _lineage_observations(store, tick)
    if config is None:
        assessment = _assess_from_lineage(required, tick, observations)
    else:
        assessment = assess(required, observations, tick.tick_at, config.metric_sources())

    # Only rows that existed when this one was written, so a later revision of an
    # earlier tick does not change what this tick is replayed from.
    prev_state = previous_state(store, tick.run_id, tick.artist, tick.tick_at, value_id)
    replayed_value = None
    components = {}
    state = prev_state
    if assessment.status in (TickStatus.OK, TickStatus.CARRIED):
        rebuilt = restrict_snapshot(
            Snapshot(tick.artist, tick.tick_at, observations), required
        )
        result = function.compute(rebuilt, prev_state, spec.params)
        replayed_value = result.value
        components = json_round_trip(result.components)
        state = json_round_trip(result.state)

    stored_flags = []
    for flag in tick.flags:
        if not flag.startswith(REVISION_FLAG):
            stored_flags.append(flag)
    stored_flags = tuple(stored_flags)

    checks = (
        ('value', replayed_value == tick.value),
        ('status', assessment.status == tick.status),
        ('flags', assessment.flags == stored_flags),
        ('inputs', assessment.inputs == tick.inputs),
        ('components', components == tick.components),
        ('state', state == tick.state),
        ('formula_hash', spec.formula_hash == tick.formula_hash),
    )
    problems = []
    for name, passed in checks:
        if not passed:
            problems.append(name)

    return ReplayResult(
        value_id,
        tick.artist,
        tick.tick_at,
        tick.status,
        assessment.status,
        tick.value,
        replayed_value,
        stored_flags,
        assessment.flags,
        checks[0][1],
        checks[1][1],
        checks[2][1],
        checks[3][1],
        checks[4][1],
        checks[5][1],
        checks[6][1],
        len(problems) == 0,
        tuple(problems),
    )


# Recomputes the snapshot at the original tick time from the store as it is today and
# confirms it selects exactly the recorded observations: the same obs_id for every
# recorded input, and still nothing for every metric recorded as MISSING. This is the
# proof that data which arrived later has not leaked into the past.
#
# config is not needed for this: the metrics to check are the ones the row recorded.
def check_snapshot(store: Store, config: Config, value_id: int) -> bool:
    tick = read_tick(store, value_id)
    recorded = {}
    for flag in tick.flags:
        if flag.startswith(MISSING_FLAG):
            recorded[flag[len(MISSING_FLAG) :]] = None
    for item in tick.inputs:
        recorded[item.metric] = item.obs_id

    current = snapshot(store, tick.artist, tick.tick_at)
    for metric in sorted(recorded):
        current_id = None
        if metric in current.observations:
            current_id = current.observations[metric].obs_id
        if current_id != recorded[metric]:
            return False
    return True


def _is_superseded(store: Store, value_id: int) -> bool:
    row = store.conn.execute(
        'SELECT 1 FROM index_values WHERE supersedes_value_id = ? LIMIT 1', (value_id,)
    ).fetchone()
    return row is not None


# Both checks for every value of a run. A row that has been superseded by a revision is
# still replayed, but its snapshot is not checked: the data correction that caused the
# revision is exactly what makes today's snapshot differ.
def verify_run(
    store: Store,
    config: Config,
    run_id: int,
    function: FormulaFunction,
    spec: FormulaSpec,
) -> VerifyResult:
    rows = store.conn.execute(
        'SELECT value_id FROM index_values WHERE run_id = ? ORDER BY value_id', (run_id,)
    ).fetchall()
    replay_mismatches = 0
    snapshot_mismatches = 0
    mismatches = []
    for row in rows:
        value_id = row[0]
        result = replay_value(store, value_id, function, spec, config)
        if not result.match:
            replay_mismatches += 1
            detail = (
                f'failed: {", ".join(result.problems)}; stored {result.stored_value!r} '
                f'({result.stored_status.value}), replayed {result.replayed_value!r} '
                f'({result.replayed_status.value})'
            )
            mismatches.append(
                Mismatch(value_id, result.artist, result.tick_at, 'replay', detail)
            )
        if _is_superseded(store, value_id):
            continue
        if not check_snapshot(store, config, value_id):
            snapshot_mismatches += 1
            mismatches.append(
                Mismatch(
                    value_id,
                    result.artist,
                    result.tick_at,
                    'snapshot',
                    'the snapshot at this tick no longer selects the recorded inputs',
                )
            )
    return VerifyResult(
        run_id, len(rows), replay_mismatches, snapshot_mismatches, tuple(mismatches)
    )


def _observation_to_dict(obs: Observation) -> dict:
    return {
        'obs_id': obs.obs_id,
        'job_id': obs.job_id,
        'raw_id': obs.raw_id,
        'source': obs.source,
        'artist': obs.artist,
        'metric': obs.metric,
        'value': obs.value,
        'status': obs.status.value,
        'scheduled_at': to_iso(obs.scheduled_at),
        'window_end': to_iso(obs.window_end),
        'available_at': to_iso(obs.available_at),
        'estimated_availability': obs.estimated_availability,
        'detail': obs.detail,
    }


# The full trace behind one value, JSON-serializable: formula, status, flags, value,
# components, state, and for each input the observation row and the raw response it
# was parsed from.
def explain(store: Store, value_id: int) -> dict:
    tick = read_tick(store, value_id)
    result = tick_to_dict(tick)
    result['state'] = tick.state
    result['state_from_value_id'] = previous_value_id(
        store, tick.run_id, tick.artist, tick.tick_at, value_id
    )
    inputs = []
    for item in tick.inputs:
        obs = store.get_observation(item.obs_id)
        raw_response = None
        if obs.raw_id is not None:
            raw_response = store.get_raw_response(obs.raw_id)
        inputs.append(
            {
                'metric': item.metric,
                'obs_id': item.obs_id,
                'value': item.value,
                'obs_status': item.obs_status.value,
                'age_seconds': item.age_seconds,
                'carried': item.carried,
                'observation': _observation_to_dict(obs),
                'raw_response': raw_response,
            }
        )
    result['inputs'] = inputs
    return result

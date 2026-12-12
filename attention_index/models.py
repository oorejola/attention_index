import datetime
import enum
import typing


class ObsStatus(enum.Enum):
    OK = 'OK'
    # The source hit a result cap. The value is a lower bound but still usable.
    TRUNCATED = 'TRUNCATED'
    # Some pages are missing. Never used in an index value.
    PARTIAL = 'PARTIAL'
    # The payload did not match the declared schema.
    INVALID = 'INVALID'
    # The job gave up without a result.
    FAILED = 'FAILED'


USABLE_STATUSES = frozenset({ObsStatus.OK, ObsStatus.TRUNCATED})


class TickStatus(enum.Enum):
    OK = 'OK'
    # At least one input is older than its expected age and was carried forward.
    CARRIED = 'CARRIED'
    # At least one input is too old to trust. No new value is published.
    HALTED = 'HALTED'
    # At least one required input has never arrived.
    NOT_READY = 'NOT_READY'


class JobStatus(enum.Enum):
    PENDING = 'PENDING'
    LEASED = 'LEASED'
    DONE = 'DONE'
    FAILED = 'FAILED'


class RunMode(enum.Enum):
    LIVE = 'LIVE'
    SHADOW = 'SHADOW'
    BACKTEST = 'BACKTEST'
    # The live formula on a shorter interval, between official ticks.
    INDICATIVE = 'INDICATIVE'


class Observation(typing.NamedTuple):
    obs_id: int | None
    job_id: int | None
    raw_id: int | None
    source: str
    artist: str
    metric: str
    # None unless status is usable. A failure is never stored as 0.
    value: float | None
    status: ObsStatus
    # When the collection was due.
    scheduled_at: datetime.datetime
    # The moment the measurement describes.
    window_end: datetime.datetime
    # When the value was stored and validated, so the earliest tick that may use it.
    available_at: datetime.datetime
    # True for backfilled rows, whose available_at is derived from a stated lag.
    estimated_availability: bool
    detail: str | None


class Snapshot(typing.NamedTuple):
    artist: str
    as_of: datetime.datetime
    # metric name -> the observation chosen by the as-of rule. A metric with no usable
    # observation yet is absent.
    observations: dict[str, Observation]


class FormulaResult(typing.NamedTuple):
    value: float
    # Contribution of each metric to the value, for explain and comparison.
    components: dict[str, float]
    # Memory for stateful formulas (for example an EMA). JSON-serializable.
    state: dict


class TickInput(typing.NamedTuple):
    metric: str
    obs_id: int
    value: float
    obs_status: ObsStatus
    age_seconds: int
    carried: bool


class IndexTick(typing.NamedTuple):
    value_id: int | None
    run_id: int
    artist: str
    tick_at: datetime.datetime
    # 0 for the original publication. A correction is a new row with a higher revision.
    revision: int
    supersedes_value_id: int | None
    formula_id: str
    formula_hash: str
    # None when status is HALTED or NOT_READY.
    value: float | None
    status: TickStatus
    components: dict[str, float]
    state: dict
    inputs: tuple[TickInput, ...]
    flags: tuple[str, ...]
    published_at: datetime.datetime


class Job(typing.NamedTuple):
    job_id: int
    source: str
    artist: str
    scheduled_at: datetime.datetime
    # Retries stop here: the next scheduled collection for the same source and artist.
    deadline: datetime.datetime
    status: JobStatus
    attempts: int
    run_after: datetime.datetime
    lease_until: datetime.datetime | None
    last_error: str | None

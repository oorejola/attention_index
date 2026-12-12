import datetime
import typing

from attention_index.models import FormulaResult, ObsStatus, Snapshot

# ---- Source adapters -------------------------------------------------------------------


class SourceError(Exception):
    pass


# Timeout, 5xx, network. Retry with backoff.
class TransientError(SourceError):
    pass


# HTTP 429. Pause the whole source for retry_after_seconds, then resume.
class RateLimited(SourceError):
    def __init__(self, retry_after_seconds: int):
        super().__init__(f'rate limited, retry after {retry_after_seconds}s')
        self._retry_after_seconds = retry_after_seconds

    @property
    def retry_after_seconds(self) -> int:
        return self._retry_after_seconds


# The daily budget is spent. Stop until reset_at. Do not retry before then.
class QuotaExhausted(SourceError):
    def __init__(self, reset_at: datetime.datetime):
        super().__init__(f'quota exhausted until {reset_at.isoformat()}')
        self._reset_at = reset_at

    @property
    def reset_at(self) -> datetime.datetime:
        return self._reset_at


# 400, 401, 403. Retrying will not help.
class PermanentError(SourceError):
    pass


# Raised by fault injection to simulate a worker dying mid-job. The job stays leased and
# is picked up again when the lease expires.
class WorkerCrash(Exception):
    pass


class FetchResult(typing.NamedTuple):
    # OK, TRUNCATED, PARTIAL or INVALID. Errors are raised, not returned.
    status: ObsStatus
    # metric name -> value. Empty when status is INVALID.
    metrics: dict[str, float]
    # What was asked, and the raw answer. Both are stored for replay and investigation.
    request: dict
    payload: dict
    # Time the fetch took. Synthetic adapters set this to simulate latency and late
    # arrivals. Live adapters leave it at zero because real time has already passed.
    latency: datetime.timedelta
    detail: str | None
    # The moment the measurement describes, when that is not the time of the fetch. A
    # daily series that is a day behind sets this to the end of the day it covers, so
    # the age of the input is measured from the data and not from the collection.
    window_end: datetime.datetime | None = None


# Passed to an adapter so that every API call is checked against the rate limit and the
# daily quota before it is made. acquire raises RateLimited or QuotaExhausted.
class CallGate(typing.Protocol):
    def acquire(self, kind: str): ...


# One instance per source. Constructed as cls(source_config, artists, seed).
# fetch may call the API several times (paging). It calls gate.acquire before each call.
# If paging stops early it returns PARTIAL with the pages it has, rather than raising.
class SourceAdapter(typing.Protocol):
    def fetch(
        self,
        artist: str,
        now: datetime.datetime,
        gate: CallGate,
    ) -> FetchResult: ...


# ---- Formulas --------------------------------------------------------------------------

# compute(snapshot, prev_state, params) -> FormulaResult
#
# A formula is a pure function. It must not fetch data, read a clock, use randomness or
# write to storage. The current time is snapshot.as_of. Memory is passed in as prev_state
# (an empty dict on the first tick) and returned as FormulaResult.state.
ComputeFn = typing.Callable[[Snapshot, dict, dict], FormulaResult]

# required_metrics(params) -> the metric names the formula needs in the snapshot.
RequiredMetricsFn = typing.Callable[[dict], frozenset]


class FormulaFunction(typing.NamedTuple):
    name: str
    # Bumped by hand whenever compute changes behaviour. It is part of the formula hash,
    # so reformatting the source does not change the hash but a real change does.
    code_version: str
    compute: ComputeFn
    required_metrics: RequiredMetricsFn


class FormulaSpec(typing.NamedTuple):
    formula_id: str
    # Dotted path to a FormulaFunction, for example
    # 'attention_index.formulas.WEIGHTED_LOG'.
    function: str
    code_version: str
    params: dict
    parent_id: str | None
    author: str | None
    notes: str | None
    formula_hash: str

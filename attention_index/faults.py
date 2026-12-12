import datetime
import typing

import yaml

from attention_index.config import SourceConfig
from attention_index.interfaces import (
    CallGate,
    FetchResult,
    PermanentError,
    QuotaExhausted,
    RateLimited,
    SourceAdapter,
    TransientError,
    WorkerCrash,
)
from attention_index.ratelimit import quota_reset_at
from attention_index.util.timeutil import UTC, from_iso

FAULT_KINDS = (
    'timeout',
    'server_error',
    'rate_limit',
    'quota_exhausted',
    'permanent',
    'partial_page',
    'schema_change',
    'late',
    'crash',
    'zero',
)

SCHEMA_VARIANTS = ('missing', 'type', 'negative', 'nan')


class Fault(typing.NamedTuple):
    source: str
    # None applies the fault to every artist of the source.
    artist: str | None
    kind: str
    # Active for start <= now < end.
    start: datetime.datetime
    end: datetime.datetime
    # rate_limit: the Retry-After value in seconds.
    retry_after: int = 60
    # late: seconds added to the fetch latency.
    latency_seconds: int = 0
    # schema_change: one of SCHEMA_VARIANTS.
    variant: str = 'missing'
    # partial_page: the number of calls that succeed before paging breaks.
    after_pages: int = 1
    # zero: False zeroes only the first fetch at a given time, so the re-fetch disagrees.
    confirm: bool = True
    note: str | None = None

    def active(self, artist: str, now: datetime.datetime) -> bool:
        if self.artist is not None and self.artist != artist:
            return False
        return self.start <= now < self.end


def _parse_time(raw) -> datetime.datetime:
    if isinstance(raw, datetime.datetime):
        if raw.tzinfo is None:
            return raw.replace(tzinfo=UTC)
        return raw.astimezone(UTC)
    return from_iso(raw)


def _parse_fault(raw: dict) -> Fault:
    kind = raw['kind']
    if kind not in FAULT_KINDS:
        raise ValueError(f"unknown fault kind '{kind}'")
    variant = raw.get('variant', 'missing')
    if variant not in SCHEMA_VARIANTS:
        raise ValueError(f"unknown schema_change variant '{variant}'")
    start = _parse_time(raw['start'])
    end = _parse_time(raw['end'])
    if end <= start:
        raise ValueError(f"fault '{kind}' on '{raw['source']}' ends before it starts")
    return Fault(
        raw['source'],
        raw.get('artist'),
        kind,
        start,
        end,
        int(raw.get('retry_after', 60)),
        int(raw.get('latency_seconds', 0)),
        variant,
        int(raw.get('after_pages', 1)),
        bool(raw.get('confirm', True)),
        raw.get('note'),
    )


# Fails exactly one call, counted from zero, with a transient error. An adapter that is
# paging at that moment sees its paging stop early.
class _BrokenPageGate:
    def __init__(self, inner: CallGate, fail_at: int):
        self._inner = inner
        self._fail_at = fail_at
        self._calls = 0

    def acquire(self, kind: str):
        call = self._calls
        self._calls += 1
        if call == self._fail_at:
            raise TransientError('connection reset while paging (injected)')
        self._inner.acquire(kind)


def _zero_payload(value):
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return 0
    if isinstance(value, list):
        return []
    if isinstance(value, dict):
        result = {}
        for key in sorted(value):
            result[key] = _zero_payload(value[key])
        return result
    return value


def _apply_zero(result: FetchResult) -> FetchResult:
    metrics = {}
    for metric in sorted(result.metrics):
        metrics[metric] = 0
    return result._replace(metrics=metrics, payload=_zero_payload(result.payload))


# The metrics are damaged and the worker's schema validation has to catch it.
def _apply_schema_change(result: FetchResult, variant: str) -> FetchResult:
    metrics = dict(result.metrics)
    names = sorted(metrics)
    if variant == 'missing':
        metrics = {}
    elif variant == 'type':
        for metric in names:
            metrics[metric] = str(metrics[metric])
    elif variant == 'negative' and names:
        metrics[names[0]] = -1
    elif variant == 'nan' and names:
        metrics[names[0]] = float('nan')
    payload = {'schema': f'changed ({variant}, injected)', 'body': result.payload}
    return result._replace(metrics=metrics, payload=payload)


class FaultyAdapter:
    def __init__(
        self, source: SourceConfig, inner: SourceAdapter, faults: tuple[Fault, ...]
    ):
        self._source = source
        self._inner = inner
        self._faults = faults
        # fault position -> the last (artist, now) an unconfirmed zero was applied to.
        self._zeroed = {}

    @property
    def inner(self) -> SourceAdapter:
        return self._inner

    def _raise_before_fetch(self, fault: Fault, now: datetime.datetime):
        if fault.kind == 'timeout':
            raise TransientError('timeout (injected)')
        if fault.kind == 'server_error':
            raise TransientError('server error 503 (injected)')
        if fault.kind == 'rate_limit':
            raise RateLimited(fault.retry_after)
        if fault.kind == 'quota_exhausted':
            raise QuotaExhausted(quota_reset_at(now, self._source.quota_reset_utc_hour))
        if fault.kind == 'permanent':
            raise PermanentError('403 forbidden (injected)')

    def _zero_applies(self, position: int, fault: Fault, artist: str, now) -> bool:
        if fault.confirm:
            return True
        if self._zeroed.get(position) == (artist, now):
            return False
        self._zeroed[position] = (artist, now)
        return True

    def fetch(self, artist: str, now: datetime.datetime, gate: CallGate) -> FetchResult:
        active = []
        for position, fault in enumerate(self._faults):
            if fault.active(artist, now):
                active.append((position, fault))

        inner_gate = gate
        for position, fault in active:
            self._raise_before_fetch(fault, now)
            if fault.kind == 'partial_page' and inner_gate is gate:
                inner_gate = _BrokenPageGate(gate, fault.after_pages)

        result = self._inner.fetch(artist, now, inner_gate)

        # The crash comes after the API calls were made and paid for, but before anything
        # is stored.
        for position, fault in active:
            if fault.kind == 'crash':
                raise WorkerCrash('worker crashed mid-job (injected)')
        for position, fault in active:
            if fault.kind == 'zero':
                if self._zero_applies(position, fault, artist, now):
                    result = _apply_zero(result)
            elif fault.kind == 'schema_change':
                result = _apply_schema_change(result, fault.variant)
            elif fault.kind == 'late':
                result = result._replace(
                    latency=result.latency
                    + datetime.timedelta(seconds=fault.latency_seconds)
                )
        return result


class FaultPlan:
    def __init__(self, faults: tuple[Fault, ...] = ()):
        self._faults = tuple(faults)

    @property
    def faults(self) -> tuple[Fault, ...]:
        return self._faults

    def for_source(self, source_id: str) -> tuple[Fault, ...]:
        selected = []
        for fault in self._faults:
            if fault.source == source_id:
                selected.append(fault)
        return tuple(selected)

    # Returns the adapter unchanged when the plan has no fault for its source.
    def wrap(self, source: SourceConfig, adapter: SourceAdapter) -> SourceAdapter:
        faults = self.for_source(source.source_id)
        if not faults:
            return adapter
        return FaultyAdapter(source, adapter, faults)


def parse_fault_plan(raw: dict | None) -> FaultPlan:
    faults = []
    if raw is not None:
        for entry in raw.get('faults') or []:
            faults.append(_parse_fault(entry))
    return FaultPlan(tuple(faults))


def load_fault_plan(path: str) -> FaultPlan:
    with open(path) as handle:
        return parse_fault_plan(yaml.safe_load(handle))

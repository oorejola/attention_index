import datetime
import logging
import math

from attention_index.adapters.base import seeded_random, validate_metrics
from attention_index.alerts import Alerts
from attention_index.config import Config, SourceConfig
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
from attention_index.models import USABLE_STATUSES, Job, JobStatus, Observation, ObsStatus
from attention_index.ratelimit import SourceStates
from attention_index.runtime import Clock, Process
from attention_index.scheduler import JOB_COLUMNS, job_from_row
from attention_index.store import Store
from attention_index.util.timeutil import to_iso

_logger = logging.getLogger(__name__)

# A reading of 0 is only suspicious when the previous usable value was at least this.
_CLEARLY_NON_ZERO = 10.0


# The one path by which a fetched payload becomes observation rows. Used by the worker
# and by backfill. Writes one row per declared metric and returns the status written and
# its detail text. Only OK and TRUNCATED rows carry a value.
def write_observations(
    store: Store,
    source: SourceConfig,
    job_id: int | None,
    raw_id: int | None,
    artist: str,
    scheduled_at: datetime.datetime,
    window_end: datetime.datetime,
    available_at: datetime.datetime,
    result: FetchResult,
    estimated_availability: bool,
    notes: list[str],
) -> tuple[ObsStatus, str | None]:
    status = result.status
    problem = None
    if status in USABLE_STATUSES:
        problem = validate_metrics(source.metrics, result.metrics)
        if problem is not None:
            status = ObsStatus.INVALID
    elif status == ObsStatus.INVALID:
        problem = 'the adapter rejected the payload'
    elif status != ObsStatus.PARTIAL:
        problem = f'the adapter returned the unexpected status {status.value}'
        status = ObsStatus.INVALID

    parts = []
    if result.detail:
        parts.append(result.detail)
    if problem is not None:
        parts.append(problem)
    parts.extend(notes)
    detail = None
    if parts:
        detail = '; '.join(parts)

    for metric in sorted(source.metrics):
        value = None
        if status in USABLE_STATUSES:
            value = float(result.metrics[metric])
        store.insert_observation(
            Observation(
                None,
                job_id,
                raw_id,
                source.source_id,
                artist,
                metric,
                value,
                status,
                scheduled_at,
                window_end,
                available_at,
                estimated_availability,
                detail,
            )
        )
    return status, detail


# A job that gave up. The gap is stored as FAILED rows without a value, never as 0.
def write_failed_observations(
    store: Store,
    source: SourceConfig,
    job: Job,
    at: datetime.datetime,
    reason: str,
):
    for metric in sorted(source.metrics):
        store.insert_observation(
            Observation(
                None,
                job.job_id,
                None,
                source.source_id,
                job.artist,
                metric,
                None,
                ObsStatus.FAILED,
                job.scheduled_at,
                at,
                at,
                False,
                reason,
            )
        )


# Another worker changed the job first. Not an error: the job is simply not ours.
class JobTaken(RuntimeError):
    pass


class Worker(Process):
    def __init__(
        self,
        store: Store,
        config: Config,
        clock: Clock,
        alerts: Alerts,
        adapters: dict[str, SourceAdapter],
        gates: dict[str, CallGate],
        states: SourceStates,
        owner: str = 'worker',
    ):
        self._owner = owner
        self._store = store
        self._config = config
        self._clock = clock
        self._alerts = alerts
        self._adapters = adapters
        self._gates = gates
        self._states = states
        self._sources = {}
        for source in config.sources:
            self._sources[source.source_id] = source
        self._artists = set()
        for artist in config.artists:
            self._artists.add(artist.artist_id)

    # ---- job table ---------------------------------------------------------------------

    # Unfinished jobs in a fixed order. Jobs of a source or artist that is no longer
    # configured are left alone.
    def _open_jobs(self) -> list[Job]:
        rows = self._store.conn.execute(
            f'SELECT {JOB_COLUMNS} FROM jobs WHERE status IN (?, ?) '
            'ORDER BY scheduled_at, source, artist',
            (JobStatus.PENDING.value, JobStatus.LEASED.value),
        ).fetchall()
        jobs = []
        for row in rows:
            job = job_from_row(row)
            if job.source in self._sources and job.artist in self._artists:
                jobs.append(job)
        return jobs

    # Every status change names the status it expects, so a job that was finished or taken
    # over in the meantime aborts the surrounding transaction instead of being written
    # twice.
    def _update_job(self, job: Job, expected: JobStatus, assignments: str, values: tuple):
        cursor = self._store.conn.execute(
            f'UPDATE jobs SET {assignments} WHERE job_id = ? AND status = ?',
            values + (job.job_id, expected.value),
        )
        if cursor.rowcount != 1:
            raise JobTaken(f'job {job.job_id} is no longer {expected.value}')

    def _reschedule(
        self,
        job: Job,
        expected: JobStatus,
        attempts: int,
        run_after: datetime.datetime,
        error: str,
    ):
        self._update_job(
            job,
            expected,
            'status = ?, attempts = ?, run_after = ?, lease_until = NULL, last_error = ?',
            (JobStatus.PENDING.value, attempts, to_iso(run_after), error),
        )

    def _fail(
        self,
        job: Job,
        expected: JobStatus,
        attempts: int,
        now: datetime.datetime,
        reason: str,
    ):
        source = self._sources[job.source]
        with self._store.transaction():
            write_failed_observations(self._store, source, job, now, reason)
            self._update_job(
                job,
                expected,
                'status = ?, attempts = ?, lease_until = NULL, last_error = ?, '
                'finished_at = ?',
                (JobStatus.FAILED.value, attempts, reason, to_iso(now)),
            )
        _logger.warning(
            'job failed: %s/%s slot %s: %s',
            job.source,
            job.artist,
            to_iso(job.scheduled_at),
            reason,
        )

    def _store_raw(
        self, job: Job, attempt: int, now: datetime.datetime, fetched: list[FetchResult]
    ) -> list[int]:
        raw_ids = []
        for result in fetched:
            raw_ids.append(
                self._store.insert_raw_response(
                    job.job_id,
                    job.source,
                    job.artist,
                    attempt,
                    now,
                    result.request,
                    result.payload,
                )
            )
        return raw_ids

    def _label(self, job: Job) -> str:
        return f'{job.source}/{job.artist} slot {to_iso(job.scheduled_at)}'

    # ---- process -----------------------------------------------------------------------

    def cycle(self) -> bool:
        now = self._clock.now
        progressed = False
        for job in self._open_jobs():
            try:
                if self._handle(job, now):
                    progressed = True
            except JobTaken as error:
                # With several workers the list read above can be out of date. Every
                # write to a job names the status it expects, so the slower worker's
                # write, and everything in its transaction, is undone.
                _logger.info('%s; another worker has it', error)
        return progressed

    def next_wake(self) -> datetime.datetime | None:
        now = self._clock.now
        earliest = None
        for job in self._open_jobs():
            if job.status == JobStatus.LEASED:
                wake = job.lease_until
            else:
                wake = job.run_after
                blocked = self._states.get(job.source).blocked_until(now)
                if blocked is not None and blocked > wake:
                    wake = blocked
                wake = min(wake, job.deadline)
            if wake is None:
                continue
            if earliest is None or wake < earliest:
                earliest = wake
        return earliest

    def _handle(self, job: Job, now: datetime.datetime) -> bool:
        source = self._sources[job.source]
        progressed = False

        if job.status == JobStatus.LEASED:
            if job.lease_until is None or job.lease_until > now:
                return False
            # The worker that held the lease died. Take the job back.
            error = f'worker crashed: lease expired at {to_iso(job.lease_until)}'
            self._reschedule(job, JobStatus.LEASED, job.attempts, now, error)
            job = job._replace(
                status=JobStatus.PENDING,
                run_after=now,
                lease_until=None,
                last_error=error,
            )
            progressed = True

        state = self._states.get(job.source)
        ready_at = job.run_after
        blocked = state.blocked_until(now)
        waiting_for = job.last_error
        if blocked is not None and blocked > ready_at:
            ready_at = blocked
            waiting_for = state.blocked_reason(now)

        # A collection that was missed is not made up for later.
        if now >= job.deadline:
            reason = 'deadline passed before the job could run'
            if job.last_error is not None:
                reason = f'{reason}; last error: {job.last_error}'
            self._fail(job, JobStatus.PENDING, job.attempts, now, reason)
            return True
        if ready_at >= job.deadline:
            reason = f'cannot run before the deadline: {waiting_for}'
            self._fail(job, JobStatus.PENDING, job.attempts, now, reason)
            return True
        if ready_at > now:
            return progressed
        if job.attempts >= source.max_attempts:
            reason = f'gave up after {job.attempts} attempts: {job.last_error}'
            self._fail(job, JobStatus.PENDING, job.attempts, now, reason)
            return True

        self._run(job, source, now)
        return True

    # ---- one attempt -------------------------------------------------------------------

    def _run(self, job: Job, source: SourceConfig, now: datetime.datetime):
        attempt = job.attempts + 1
        lease_until = now + datetime.timedelta(seconds=source.lease_seconds)
        self._update_job(
            job,
            JobStatus.PENDING,
            'status = ?, attempts = ?, lease_until = ?, lease_owner = ?',
            (JobStatus.LEASED.value, attempt, to_iso(lease_until), self._owner),
        )
        adapter = self._adapters[job.source]
        gate = self._gates[job.source]

        # Every payload that came back, in order. All of them are stored, whatever
        # happens to the job afterwards.
        fetched = []
        try:
            result = adapter.fetch(job.artist, now, gate)
            fetched.append(result)
            first_zeros = self._suspicious_zeros(job, source, result)
            if first_zeros:
                fetched.append(adapter.fetch(job.artist, now, gate))
            self._complete(job, source, attempt, now, fetched, first_zeros)
        except JobTaken:
            raise
        except WorkerCrash as error:
            # Simulates the process dying: nothing is written and the job stays LEASED
            # until the lease runs out.
            _logger.warning('worker crash in %s: %s', self._label(job), error)
        except RateLimited as error:
            self._on_rate_limited(job, source, attempt, now, fetched, error)
        except QuotaExhausted as error:
            self._on_quota_exhausted(job, source, attempt, now, fetched, error)
        except PermanentError as error:
            self._on_permanent(job, source, attempt, now, fetched, error)
        except TransientError as error:
            self._on_transient(job, source, attempt, now, fetched, error)
        except Exception as error:  # noqa: BLE001
            # An error the adapter did not classify, for example a bug in a parser. It is
            # handled as a failed attempt of this one job, so a single bad source cannot
            # stop collection and publishing for everything else.
            reason = f'unexpected {type(error).__name__}: {error}'
            self._alerts.send(f'{self._label(job)}: {reason}')
            self._on_transient(job, source, attempt, now, fetched, TransientError(reason))

    # The metrics that read 0 although their previous usable value was clearly not 0.
    def _suspicious_zeros(
        self, job: Job, source: SourceConfig, result: FetchResult
    ) -> list[str]:
        if result.status not in USABLE_STATUSES:
            return []
        if validate_metrics(source.metrics, result.metrics) is not None:
            return []
        suspicious = []
        for metric in sorted(source.metrics):
            if result.metrics[metric] != 0:
                continue
            row = self._store.conn.execute(
                'SELECT value FROM observations WHERE artist = ? AND metric = ? '
                'AND status IN (?, ?) ORDER BY window_end DESC, obs_id DESC LIMIT 1',
                (job.artist, metric, ObsStatus.OK.value, ObsStatus.TRUNCATED.value),
            ).fetchone()
            if row is not None and row[0] >= _CLEARLY_NON_ZERO:
                suspicious.append(metric)
        return suspicious

    def _complete(
        self,
        job: Job,
        source: SourceConfig,
        attempt: int,
        now: datetime.datetime,
        fetched: list[FetchResult],
        first_zeros: list[str],
    ):
        result = fetched[-1]
        # The answer exists only once every fetch has finished, so all latencies count.
        latency = datetime.timedelta(0)
        for item in fetched:
            latency += item.latency
        window_end = now
        if result.window_end is not None:
            window_end = result.window_end
        with self._store.transaction():
            # In a simulated run the fetch takes the latency the adapter models. In a
            # live run the row is available when it is committed, which is now.
            available_at = now + latency
            if self._clock.is_live:
                available_at = self._clock.stamp()
            raw_ids = self._store_raw(job, attempt, now, fetched)
            notes = []
            if len(fetched) > 1:
                second_zeros = self._suspicious_zeros(job, source, result)
                confirmed = []
                unconfirmed = []
                for metric in second_zeros:
                    if metric in first_zeros:
                        confirmed.append(metric)
                    else:
                        unconfirmed.append(metric)
                if unconfirmed:
                    # A zero that only one of the two responses shows is not believed.
                    # The result is stored without values instead of with a wrong zero.
                    result = result._replace(status=ObsStatus.INVALID)
                    notes.append(
                        'the two responses disagree; zero seen only in the re-fetch for: '
                        + ', '.join(unconfirmed)
                    )
                elif confirmed:
                    notes.append(
                        'zero after non-zero history, confirmed by a re-fetch: '
                        + ', '.join(confirmed)
                    )
                else:
                    notes.append(
                        f'a first response (raw_id {raw_ids[0]}) read zero and was not '
                        'confirmed by the re-fetch'
                    )
            status, detail = write_observations(
                self._store,
                source,
                job.job_id,
                raw_ids[-1],
                job.artist,
                job.scheduled_at,
                window_end,
                available_at,
                result,
                False,
                notes,
            )
            # The source answered, so the breaker closes even if the answer was unusable.
            recovered = self._states.record_success(source)
            error = None
            if status not in USABLE_STATUSES:
                error = f'{status.value}: {detail}'
            self._update_job(
                job,
                JobStatus.LEASED,
                'status = ?, lease_until = NULL, last_error = ?, finished_at = ?',
                (JobStatus.DONE.value, error, to_iso(now)),
            )

        if status == ObsStatus.INVALID:
            self._alerts.send(f'{self._label(job)}: invalid payload: {detail}')
        if recovered:
            self._alerts.send(f'{job.source}: circuit breaker closed, source recovered')

    def _backoff(
        self, job: Job, source: SourceConfig, attempt: int
    ) -> datetime.timedelta:
        delay = source.backoff_base_seconds * 2 ** (attempt - 1)
        delay = min(delay, source.backoff_max_seconds)
        rng = seeded_random(
            self._config.seed,
            'backoff',
            job.source,
            job.artist,
            to_iso(job.scheduled_at),
            attempt,
        )
        # Between half the delay and the full delay, in whole seconds.
        jittered = delay / 2.0 + rng.random() * delay / 2.0
        return datetime.timedelta(seconds=max(1, math.ceil(jittered)))

    def _on_transient(
        self,
        job: Job,
        source: SourceConfig,
        attempt: int,
        now: datetime.datetime,
        fetched: list[FetchResult],
        error: Exception,
    ):
        with self._store.transaction():
            self._store_raw(job, attempt, now, fetched)
            opened = self._states.record_failure(source, now)
            run_after = now + self._backoff(job, source, attempt)
            if attempt >= source.max_attempts:
                reason = f'gave up after {attempt} attempts: {error}'
                self._fail(job, JobStatus.LEASED, attempt, now, reason)
            elif run_after >= job.deadline:
                reason = f'no retry possible before the deadline: {error}'
                self._fail(job, JobStatus.LEASED, attempt, now, reason)
            else:
                self._reschedule(job, JobStatus.LEASED, attempt, run_after, str(error))
        if opened:
            self._alert_breaker_open(source, error)

    def _on_permanent(
        self,
        job: Job,
        source: SourceConfig,
        attempt: int,
        now: datetime.datetime,
        fetched: list[FetchResult],
        error: Exception,
    ):
        with self._store.transaction():
            self._store_raw(job, attempt, now, fetched)
            opened = self._states.record_failure(source, now)
            self._fail(job, JobStatus.LEASED, attempt, now, f'permanent error: {error}')
        self._alerts.send(f'{self._label(job)}: permanent error, not retried: {error}')
        if opened:
            self._alert_breaker_open(source, error)

    def _alert_breaker_open(self, source: SourceConfig, error: Exception):
        self._alerts.send(
            f'{source.source_id}: circuit breaker opened after '
            f'{source.breaker_failures} consecutive failures: {error}'
        )

    # Rate limits and quota stops say nothing about the job, so they do not use up one
    # of its attempts. The whole source waits; the job waits with it.
    def _wait_for_source(
        self,
        job: Job,
        attempt: int,
        now: datetime.datetime,
        fetched: list[FetchResult],
        until: datetime.datetime,
        pause_reason: str,
    ):
        with self._store.transaction():
            self._store_raw(job, attempt, now, fetched)
            self._states.pause(job.source, until, pause_reason)
            waiting_for = f'{pause_reason} until {to_iso(until)}'
            if until >= job.deadline:
                reason = f'cannot run before the deadline: {waiting_for}'
                self._fail(job, JobStatus.LEASED, attempt - 1, now, reason)
            else:
                self._reschedule(job, JobStatus.LEASED, attempt - 1, until, waiting_for)

    def _on_rate_limited(
        self,
        job: Job,
        source: SourceConfig,
        attempt: int,
        now: datetime.datetime,
        fetched: list[FetchResult],
        error: RateLimited,
    ):
        until = now + datetime.timedelta(seconds=max(1, error.retry_after_seconds))
        self._wait_for_source(job, attempt, now, fetched, until, 'rate limited')
        _logger.warning('%s paused until %s: %s', source.source_id, to_iso(until), error)

    def _on_quota_exhausted(
        self,
        job: Job,
        source: SourceConfig,
        attempt: int,
        now: datetime.datetime,
        fetched: list[FetchResult],
        error: QuotaExhausted,
    ):
        until = error.reset_at
        if until <= now:
            until = now + datetime.timedelta(seconds=1)
        self._wait_for_source(job, attempt, now, fetched, until, 'quota exhausted')
        self._alerts.send(
            f'{source.source_id}: daily quota exhausted, paused until {to_iso(until)}'
        )

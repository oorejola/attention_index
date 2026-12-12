import datetime

from attention_index.config import Config, SourceConfig
from attention_index.models import Job, JobStatus
from attention_index.runtime import Clock, Runtime
from attention_index.store import Store
from attention_index.util.timeutil import UTC, from_iso, from_iso_or_none, to_iso

JOB_COLUMNS = (
    'job_id, source, artist, scheduled_at, deadline, status, attempts, run_after, '
    'lease_until, last_error'
)


def job_from_row(row) -> Job:
    return Job(
        row[0],
        row[1],
        row[2],
        from_iso(row[3]),
        from_iso(row[4]),
        JobStatus(row[5]),
        row[6],
        from_iso(row[7]),
        from_iso_or_none(row[8]),
        row[9],
    )


# Slots are at k * cadence + offset, with cadence boundaries aligned to the UTC epoch.
def slot_offset_seconds(source: SourceConfig, artist_index: int) -> int:
    return artist_index * source.stagger_seconds - source.lead_seconds


def first_slot_at_or_after(
    source: SourceConfig, artist_index: int, at: datetime.datetime
) -> datetime.datetime:
    epoch = int(at.timestamp())
    if at.microsecond > 0:
        epoch += 1
    remainder = (
        epoch - slot_offset_seconds(source, artist_index)
    ) % source.cadence_seconds
    if remainder > 0:
        epoch += source.cadence_seconds - remainder
    return datetime.datetime.fromtimestamp(epoch, tz=UTC)


# Retries stop at the next slot for the same source and artist.
def slot_deadline(source: SourceConfig, scheduled_at: datetime.datetime):
    return scheduled_at + datetime.timedelta(seconds=source.cadence_seconds)


# Every slot with start <= slot < end.
def slots_between(
    source: SourceConfig,
    artist_index: int,
    start: datetime.datetime,
    end: datetime.datetime,
) -> list[datetime.datetime]:
    slots = []
    slot = first_slot_at_or_after(source, artist_index, start)
    while slot < end:
        slots.append(slot)
        slot = slot_deadline(source, slot)
    return slots


# Returns the new job_id, or None when the slot already has a job.
def create_job(
    store: Store,
    source: SourceConfig,
    artist: str,
    scheduled_at: datetime.datetime,
    created_at: datetime.datetime,
) -> int | None:
    cursor = store.conn.execute(
        'INSERT OR IGNORE INTO jobs (source, artist, scheduled_at, deadline, status, '
        'attempts, run_after, created_at) VALUES (?, ?, ?, ?, ?, 0, ?, ?)',
        (
            source.source_id,
            artist,
            to_iso(scheduled_at),
            to_iso(slot_deadline(source, scheduled_at)),
            JobStatus.PENDING.value,
            to_iso(scheduled_at),
            to_iso(created_at),
        ),
    )
    if cursor.rowcount != 1:
        return None
    return cursor.lastrowid


class JobPlanner:
    def __init__(self, store: Store, config: Config, clock: Clock):
        self._store = store
        self._config = config
        self._clock = clock

    def plan_slot(
        self, source: SourceConfig, artist: str, scheduled_at: datetime.datetime
    ) -> bool:
        job_id = create_job(self._store, source, artist, scheduled_at, self._clock.now)
        return job_id is not None

    def _slot_callback(self, source: SourceConfig, artist: str):
        def callback(scheduled_time: datetime.datetime):
            self.plan_slot(source, artist, scheduled_time)

        return callback

    # One repeating event per source and artist. Each firing creates the job for exactly
    # that slot, so slots missed while the process was down are not invented afterwards.
    def attach(self, runtime: Runtime, start_time: datetime.datetime):
        for source in self._config.sources:
            interval = datetime.timedelta(seconds=source.cadence_seconds)
            for artist_index, artist in enumerate(self._config.artists):
                first = first_slot_at_or_after(source, artist_index, start_time)
                runtime.scheduler.schedule_interval(
                    self._slot_callback(source, artist.artist_id), first, interval
                )

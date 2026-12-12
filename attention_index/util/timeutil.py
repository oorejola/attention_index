import datetime

UTC = datetime.UTC

# Fixed-width, second resolution, always UTC. Strings in this format sort in time order,
# so SQLite can compare them directly.
_ISO_FORMAT = '%Y-%m-%dT%H:%M:%SZ'


def to_iso(value: datetime.datetime) -> str:
    if value.tzinfo is None:
        raise ValueError('naive datetime: all timestamps must be timezone-aware UTC')
    return value.astimezone(UTC).strftime(_ISO_FORMAT)


def from_iso(text: str) -> datetime.datetime:
    return datetime.datetime.strptime(text, _ISO_FORMAT).replace(tzinfo=UTC)


def to_iso_or_none(value: datetime.datetime | None) -> str | None:
    if value is None:
        return None
    return to_iso(value)


def from_iso_or_none(text: str | None) -> datetime.datetime | None:
    if text is None:
        return None
    return from_iso(text)


def utc(year: int, month: int, day: int, hour: int = 0, minute: int = 0, second: int = 0):
    return datetime.datetime(year, month, day, hour, minute, second, tzinfo=UTC)


def floor_to_interval(value: datetime.datetime, seconds: int) -> datetime.datetime:
    epoch = int(value.timestamp())
    return datetime.datetime.fromtimestamp(epoch - epoch % seconds, tz=UTC)

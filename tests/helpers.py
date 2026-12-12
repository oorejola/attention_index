import datetime

from attention_index.models import Observation, ObsStatus
from attention_index.store import Store


# Inserts one observation and returns it with its obs_id. available_in_seconds is how long
# after window_end the value became available.
def add_observation(
    store: Store,
    artist: str,
    metric: str,
    value: float | None,
    window_end: datetime.datetime,
    available_in_seconds: int = 2,
    status: ObsStatus = ObsStatus.OK,
    source: str = 'test',
) -> Observation:
    obs = Observation(
        None,
        None,
        None,
        source,
        artist,
        metric,
        value,
        status,
        window_end,
        window_end,
        window_end + datetime.timedelta(seconds=available_in_seconds),
        False,
        None,
    )
    obs_id = store.insert_observation(obs)
    return obs._replace(obs_id=obs_id)

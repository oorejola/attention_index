import datetime

from attention_index.models import Snapshot
from attention_index.store import Store, observation_from_row
from attention_index.util.timeutil import to_iso

# The single as-of rule. Live publishing, shadow runs, replay and backtests all get their
# inputs from this function and nowhere else.
#
# For each metric, take the usable observation with the latest window_end such that
#     window_end <= T   and   available_at < T
#
# available_at is compared strictly. An observation that becomes available at exactly T
# may be written before or after the publisher runs at T, depending on process order.
# Excluding it makes the answer independent of that order, so a later replay or backtest
# sees exactly what the live publisher saw. It is used at the next tick instead.
#
# Ties on window_end are broken by the latest available_at, then the highest obs_id.
_SNAPSHOT_SQL = """
SELECT {columns} FROM (
    SELECT {columns},
           ROW_NUMBER() OVER (
               PARTITION BY metric
               ORDER BY window_end DESC, available_at DESC, obs_id DESC
           ) AS rank
    FROM observations
    WHERE artist = ?
      AND status IN ('OK', 'TRUNCATED')
      AND window_end <= ?
      AND available_at < ?
)
WHERE rank = 1
ORDER BY metric
"""


def snapshot(store: Store, artist: str, as_of: datetime.datetime) -> Snapshot:
    sql = _SNAPSHOT_SQL.format(columns=store.observation_columns)
    as_of_text = to_iso(as_of)
    rows = store.conn.execute(sql, (artist, as_of_text, as_of_text)).fetchall()
    observations = {}
    for row in rows:
        obs = observation_from_row(row)
        observations[obs.metric] = obs
    return Snapshot(artist, as_of, observations)

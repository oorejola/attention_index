import json
import os
import posixpath

from attention_index.models import IndexTick, ObsStatus, TickInput, TickStatus
from attention_index.store import Store
from attention_index.util.jsonutil import canonical_json
from attention_index.util.timeutil import from_iso, to_iso

_TICK_COLUMNS = (
    'value_id, run_id, artist, tick_at, revision, supersedes_value_id, formula_id, '
    'formula_hash, value, status, components_json, state_json, flags_json, published_at'
)


def tick_to_dict(tick: IndexTick) -> dict:
    inputs = []
    for item in tick.inputs:
        inputs.append(
            {
                'metric': item.metric,
                'obs_id': item.obs_id,
                'value': item.value,
                'obs_status': item.obs_status.value,
                'age_seconds': item.age_seconds,
                'carried': item.carried,
            }
        )
    return {
        'value_id': tick.value_id,
        'run_id': tick.run_id,
        'artist': tick.artist,
        'tick_at': to_iso(tick.tick_at),
        'revision': tick.revision,
        'supersedes_value_id': tick.supersedes_value_id,
        'formula_id': tick.formula_id,
        'formula_hash': tick.formula_hash,
        'value': tick.value,
        'status': tick.status.value,
        'components': tick.components,
        'inputs': inputs,
        'flags': list(tick.flags),
        'published_at': to_iso(tick.published_at),
    }


def read_tick(store: Store, value_id: int) -> IndexTick:
    row = store.conn.execute(
        f'SELECT {_TICK_COLUMNS} FROM index_values WHERE value_id = ?', (value_id,)
    ).fetchone()
    if row is None:
        raise KeyError(f'index value {value_id} not found')
    input_rows = store.conn.execute(
        'SELECT metric, obs_id, value, obs_status, age_seconds, carried '
        'FROM index_inputs WHERE value_id = ? ORDER BY metric',
        (value_id,),
    ).fetchall()
    inputs = []
    for item in input_rows:
        inputs.append(
            TickInput(
                item[0], item[1], item[2], ObsStatus(item[3]), item[4], bool(item[5])
            )
        )
    return IndexTick(
        row[0],
        row[1],
        row[2],
        from_iso(row[3]),
        row[4],
        row[5],
        row[6],
        row[7],
        row[8],
        TickStatus(row[9]),
        json.loads(row[10]),
        json.loads(row[11]),
        tuple(inputs),
        tuple(json.loads(row[12])),
        from_iso(row[13]),
    )


class Destination:
    # Returns the tick as written. A destination may fill in value_id.
    def write(self, tick: IndexTick) -> IndexTick:
        raise NotImplementedError


# The system of record. The value and its lineage rows are written in one transaction,
# so a crash can never leave a published value without its inputs.
class SqliteDestination(Destination):
    def __init__(self, store: Store):
        self._store = store

    def write(self, tick: IndexTick) -> IndexTick:
        with self._store.transaction() as conn:
            cursor = conn.execute(
                'INSERT INTO index_values (run_id, artist, tick_at, revision, '
                'supersedes_value_id, formula_id, formula_hash, value, status, '
                'components_json, state_json, flags_json, published_at) '
                'VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)',
                (
                    tick.run_id,
                    tick.artist,
                    to_iso(tick.tick_at),
                    tick.revision,
                    tick.supersedes_value_id,
                    tick.formula_id,
                    tick.formula_hash,
                    tick.value,
                    tick.status.value,
                    canonical_json(tick.components),
                    canonical_json(tick.state),
                    canonical_json(list(tick.flags)),
                    to_iso(tick.published_at),
                ),
            )
            value_id = cursor.lastrowid
            for item in tick.inputs:
                conn.execute(
                    'INSERT INTO index_inputs (value_id, metric, obs_id, value, '
                    'obs_status, age_seconds, carried) VALUES (?, ?, ?, ?, ?, ?, ?)',
                    (
                        value_id,
                        item.metric,
                        item.obs_id,
                        item.value,
                        item.obs_status.value,
                        item.age_seconds,
                        int(item.carried),
                    ),
                )
        return tick._replace(value_id=value_id)


# The feed a trading platform would read: an append-only ticks.jsonl and a latest.json
# holding the newest value per artist. It is derived from the database and can be rebuilt
# from it at any time, so it is written after the database commit, never before.
class JsonlDestination(Destination):
    def __init__(self, directory: str):
        self._directory = directory
        os.makedirs(directory, exist_ok=True)
        self._ticks_path = posixpath.join(directory, 'ticks.jsonl')
        self._latest_path = posixpath.join(directory, 'latest.json')
        self._latest = {}
        self._last_value_id = 0
        self._load_existing()

    @property
    def ticks_path(self) -> str:
        return self._ticks_path

    @property
    def latest_path(self) -> str:
        return self._latest_path

    # The highest value_id already in the feed. After a crash the publisher re-sends
    # every database row above this, so the feed has no gaps and no duplicates.
    @property
    def last_value_id(self) -> int:
        return self._last_value_id

    def _load_existing(self):
        if not posixpath.exists(self._ticks_path):
            return
        complete_bytes = 0
        broken = False
        with open(self._ticks_path, 'rb') as handle:
            for raw_line in handle:
                try:
                    if not raw_line.endswith(b'\n'):
                        raise ValueError('line has no terminator')
                    record = json.loads(raw_line.decode('utf-8'))
                except ValueError:
                    broken = True
                    break
                complete_bytes += len(raw_line)
                self._remember(record)
        if broken:
            # The process died while appending. Only the last line can be affected, since
            # every earlier write finished. Cut it off; the publisher's catch_up sends
            # that value again from the database.
            with open(self._ticks_path, 'r+b') as handle:
                handle.truncate(complete_bytes)

    def _remember(self, record: dict):
        value_id = record['value_id']
        if value_id is not None and value_id > self._last_value_id:
            self._last_value_id = value_id
        # latest.json holds the newest tick per artist. A revision of an older tick goes
        # into ticks.jsonl but must not displace a newer tick here.
        current = self._latest.get(record['artist'])
        if current is not None:
            current_key = (current['tick_at'], current['revision'])
            if (record['tick_at'], record['revision']) < current_key:
                return
        self._latest[record['artist']] = record

    def write(self, tick: IndexTick) -> IndexTick:
        if tick.value_id is not None and tick.value_id <= self._last_value_id:
            return tick
        record = tick_to_dict(tick)
        with open(self._ticks_path, 'a') as handle:
            handle.write(canonical_json(record) + '\n')
        self._remember(record)
        # Write to a temporary file and rename, so a reader never sees half a file.
        temp_path = self._latest_path + '.tmp'
        with open(temp_path, 'w') as handle:
            handle.write(canonical_json(self._latest) + '\n')
        os.replace(temp_path, self._latest_path)
        return tick

# Project Guidelines

## Code style
- No docstrings. Use short comments only where the reason is not obvious.
- No list, dict or set comprehensions, and no generator expressions. Use plain loops.
- No inline if/else expressions (`a if c else b`). Use an if statement.
- Class members are always private (`self._x`), exposed through read-only properties.
- Plain data records are `typing.NamedTuple`, never mutable classes.
- Never write `-> None` return types.
- Use `posixpath.join`, not `os.path.join` or `pathlib`.
- Single quotes, line length 90 (ruff).
- Run Python with `uv run python3 -m <module>`; run tests with `uv run pytest`.
- Entrypoints all follow this pattern:

```python
from attention_index.util.logging import initialize_logging


def _parse_args(argv: list[str]): ...


def _main(args) -> int: ...


if __name__ == '__main__':
    initialize_logging()
    args0 = _parse_args(sys.argv)
    sys.exit(_main(args0))
```

## Determinism rules (these are correctness rules, not style)
- Never read the wall clock (`datetime.now`, `time.time`) outside `runtime.Clock`
  (`system_time` is the one place). All code takes time from the injected `Clock`.
  Durations for sleeping or timing a call (`time.monotonic`, `time.sleep`) are fine.
- A row written in a live run takes its time from `Clock.stamp()`, called inside the
  write transaction. Several processes rely on this to agree on what was known when.
- Never use unseeded randomness. Derive every random stream from an explicit seed.
- Never iterate a set or rely on dict order from external input when the order affects
  output. Sort first.
- A failed or incomplete collection is never stored or published as the number 0.
- `raw_responses`, `observations`, `index_values`, `index_inputs`, `formulas` and
  `promotions` are append-only. Corrections are new rows.
- Timestamps are timezone-aware UTC in code and fixed-width ISO strings in SQLite
  (`attention_index.util.timeutil`).

## Layout
- `attention_index/models.py`, `interfaces.py`, `config.py`, `store.py`, `runtime.py`,
  `snapshot.py`, `destination.py`, `alerts.py` are shared contracts. Change them only with
  care, since every other module depends on them.

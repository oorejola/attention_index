import math

from attention_index.interfaces import FormulaFunction
from attention_index.models import FormulaResult, Snapshot
from attention_index.util.timeutil import from_iso, to_iso

# Every formula in this module is a pure function of (snapshot, prev_state, params).
# When the behaviour of a compute function changes, bump its code_version and update
# attention_index/formula_pins.json (uv run python3 -m attention_index.registry --write).


class MissingMetricError(Exception):
    def __init__(self, formula: str, metric: str):
        super().__init__(
            f"formula '{formula}' requires metric '{metric}', "
            'which is missing from the snapshot'
        )
        self._formula = formula
        self._metric = metric

    @property
    def formula(self) -> str:
        return self._formula

    @property
    def metric(self) -> str:
        return self._metric


def _weight_metrics(params: dict) -> frozenset:
    return frozenset(params['weights'])


def _metric_value(formula: str, snapshot: Snapshot, metric: str) -> float:
    obs = snapshot.observations.get(metric)
    if obs is None or obs.value is None:
        raise MissingMetricError(formula, metric)
    return obs.value


# components[m] = scale * weight_m * ln(1 + x_m). Metrics are visited in sorted order so
# the floating point sum does not depend on the key order of the config.
def _log_components(formula: str, snapshot: Snapshot, params: dict) -> dict[str, float]:
    scale = params['scale']
    weights = params['weights']
    components = {}
    for metric in sorted(weights):
        x = _metric_value(formula, snapshot, metric)
        components[metric] = scale * weights[metric] * math.log1p(x)
    return components


def _total(components: dict[str, float]) -> float:
    total = 0.0
    for metric in sorted(components):
        total += components[metric]
    return total


def _weighted_log(snapshot: Snapshot, prev_state: dict, params: dict) -> FormulaResult:
    components = _log_components('weighted_log', snapshot, params)
    return FormulaResult(_total(components), components, prev_state)


# components are the contributions to the raw (unsmoothed) value of this tick. They sum
# to state['raw'], not to the smoothed value.
def _weighted_log_ema(
    snapshot: Snapshot, prev_state: dict, params: dict
) -> FormulaResult:
    components = _log_components('weighted_log_ema', snapshot, params)
    raw = _total(components)
    if not prev_state:
        ema = raw
    else:
        elapsed = snapshot.as_of - from_iso(prev_state['last_tick'])
        dt_hours = elapsed.total_seconds() / 3600.0
        if dt_hours < 0:
            raise ValueError(
                f'weighted_log_ema: tick {to_iso(snapshot.as_of)} is before the previous '
                f'tick {prev_state["last_tick"]}; ticks must be processed in order'
            )
        alpha = 1.0 - 2.0 ** (-dt_hours / params['half_life_hours'])
        ema = prev_state['ema'] + alpha * (raw - prev_state['ema'])
    state = {'ema': ema, 'last_tick': to_iso(snapshot.as_of), 'raw': raw}
    return FormulaResult(ema, components, state)


WEIGHTED_LOG = FormulaFunction('weighted_log', '1', _weighted_log, _weight_metrics)

WEIGHTED_LOG_EMA = FormulaFunction(
    'weighted_log_ema', '1', _weighted_log_ema, _weight_metrics
)

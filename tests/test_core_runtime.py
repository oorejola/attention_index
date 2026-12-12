import datetime

from attention_index.runtime import Clock, Mode, Process, Runtime
from attention_index.util.timeutil import utc

START = utc(2026, 12, 1)


def _run(end: datetime.datetime) -> list:
    events = []
    runtime = Runtime(Mode.BACKTEST, Clock(START), end)

    def record(name: str):
        def callback(scheduled_time):
            events.append((runtime.clock.now, scheduled_time, name))

        return callback

    minutes15 = datetime.timedelta(minutes=15)
    # Registered out of order on purpose: priority, not insertion order, decides.
    runtime.scheduler.schedule_interval(record('publish'), START, minutes15, priority=10)
    runtime.scheduler.schedule_interval(record('collect'), START, minutes15, priority=0)
    runtime.run()
    return events


def test_backtest_jumps_between_events_and_runs_them_on_time():
    events = _run(START + datetime.timedelta(minutes=45))
    names = []
    for now, scheduled, name in events:
        assert now == scheduled
        names.append(name)
    assert names == ['collect', 'publish'] * 3


def test_end_time_is_exclusive_and_runs_are_repeatable():
    end = START + datetime.timedelta(minutes=30)
    events = _run(end)
    assert len(events) == 4
    assert events == _run(end)


def test_clock_never_goes_backwards():
    clock = Clock(START)
    clock.measure_time(START - datetime.timedelta(hours=1))
    assert clock.now == START


class _Poller(Process):
    def __init__(self, clock: Clock, due: datetime.datetime):
        self._clock = clock
        self._due = due
        self._done_at = None

    @property
    def done_at(self):
        return self._done_at

    def cycle(self) -> bool:
        if self._done_at is None and self._clock.now >= self._due:
            self._done_at = self._clock.now
            return True
        return False

    def next_wake(self):
        if self._done_at is None:
            return self._due
        return None


def test_runtime_wakes_processes_that_poll():
    clock = Clock(START)
    runtime = Runtime(Mode.BACKTEST, clock, START + datetime.timedelta(hours=1))
    due = START + datetime.timedelta(minutes=7)
    poller = _Poller(clock, due)
    runtime.register_process(poller)
    runtime.run()
    assert poller.done_at == due
    assert clock.now == START + datetime.timedelta(hours=1)

import datetime
import enum
import heapq
import logging
import time
import typing

from attention_index.util.timeutil import UTC

_logger = logging.getLogger(__name__)


class Mode(enum.Enum):
    LIVE = enum.auto()
    BACKTEST = enum.auto()


class Clock:
    def __init__(self, start: datetime.datetime | None = None):
        if start is None:
            start = datetime.datetime(1970, 1, 1, tzinfo=UTC)
        self._now = start

    @property
    def now(self) -> datetime.datetime:
        return self._now

    def measure_time(self, new_time: datetime.datetime):
        # never go backwards
        self._now = max(self._now, new_time)

    # The only place in the codebase that reads the wall clock.
    def wall_time(self) -> datetime.datetime:
        return datetime.datetime.now(tz=UTC).replace(microsecond=0)


class Process:
    # Do any work that is due at clock.now. Return True if anything was done.
    def cycle(self) -> bool:
        return False

    # The next time this process will have work, or None if it does not know of any.
    # In BACKTEST mode the runtime jumps the clock straight to the earliest of these.
    def next_wake(self) -> datetime.datetime | None:
        return None


ScheduledCallback = typing.Callable[[datetime.datetime], typing.Any]


class Scheduler(Process):
    def __init__(self, clock: Clock):
        self._clock = clock
        self._heap = []
        self._counter = 0

    # Events at the same time run in (priority, insertion) order, so a run is repeatable.
    def schedule_once(
        self,
        call_time: datetime.datetime,
        callback: ScheduledCallback,
        priority: int = 0,
    ):
        heapq.heappush(self._heap, (call_time, priority, self._counter, callback))
        self._counter += 1

    # callback(scheduled_time) runs at first_time, first_time + interval, and so on.
    def schedule_interval(
        self,
        callback: ScheduledCallback,
        first_time: datetime.datetime,
        interval: datetime.timedelta,
        priority: int = 0,
    ):
        def wrapped(scheduled_time: datetime.datetime):
            callback(scheduled_time)
            self.schedule_interval(
                callback, scheduled_time + interval, interval, priority
            )

        self.schedule_once(first_time, wrapped, priority)

    def cycle(self) -> bool:
        calls = 0
        while self._heap and self._heap[0][0] <= self._clock.now:
            call_time, _, _, callback = heapq.heappop(self._heap)
            callback(call_time)
            calls += 1
        return calls > 0

    def next_wake(self) -> datetime.datetime | None:
        if not self._heap:
            return None
        return self._heap[0][0]


# One loop for live and simulated runs. The only difference is where time comes from:
# LIVE reads the wall clock, BACKTEST jumps to the next moment any process has work.
class Runtime:
    def __init__(
        self,
        mode: Mode,
        clock: Clock,
        end_time: datetime.datetime | None = None,
        sleep_seconds: float = 0.2,
    ):
        self._mode = mode
        self._clock = clock
        if end_time is None:
            end_time = datetime.datetime.max.replace(tzinfo=UTC)
        self._end_time = end_time
        self._sleep_seconds = sleep_seconds
        self._scheduler = Scheduler(clock)
        self._processes: list[Process] = [self._scheduler]
        self._running = False

    @property
    def clock(self) -> Clock:
        return self._clock

    @property
    def scheduler(self) -> Scheduler:
        return self._scheduler

    @property
    def mode(self) -> Mode:
        return self._mode

    # Processes cycle in registration order, after the scheduler.
    def register_process(self, process: Process):
        self._processes.append(process)

    def stop(self):
        self._running = False

    def _earliest_wake(self) -> datetime.datetime | None:
        earliest = None
        for process in self._processes:
            wake = process.next_wake()
            if wake is None:
                continue
            if earliest is None or wake < earliest:
                earliest = wake
        return earliest

    def run(self):
        self._running = True
        if self._mode == Mode.LIVE:
            self._clock.measure_time(self._clock.wall_time())

        try:
            while self._running:
                # The run covers [start, end_time): nothing at end_time itself is executed.
                if self._clock.now >= self._end_time:
                    break

                progressed = False
                for process in self._processes:
                    if process.cycle():
                        progressed = True
                if progressed:
                    continue

                if self._mode == Mode.LIVE:
                    time.sleep(self._sleep_seconds)
                    self._clock.measure_time(self._clock.wall_time())
                    continue

                wake = self._earliest_wake()
                if wake is None or wake >= self._end_time:
                    self._clock.measure_time(self._end_time)
                    break
                if wake <= self._clock.now:
                    # A process says it has work now but did none. Stop instead of spinning.
                    _logger.error('no progress at %s, stopping', self._clock.now)
                    break
                self._clock.measure_time(wake)
        except KeyboardInterrupt:
            _logger.info('interrupted, stopping at %s', self._clock.now)

        self._running = False

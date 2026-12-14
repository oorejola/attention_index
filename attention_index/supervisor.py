import logging
import signal
import subprocess
import time
import typing

_logger = logging.getLogger(__name__)


class ChildSpec(typing.NamedTuple):
    name: str
    command: tuple[str, ...]


class ChildReport(typing.NamedTuple):
    name: str
    restarts: int
    # The last exit code seen, or None if the child never exited.
    last_exit: int | None


# Starts the processes of one deployment, restarts any that dies, and stops them
# together. It does no pipeline work itself and holds no state the processes need: if
# the supervisor is killed, the children can be started by hand against the same
# database and carry on.
#
# A child that exits with code 0 has finished and is not restarted. Any other exit is a
# failure: the child is started again after a delay that doubles each time. A child that
# keeps failing without a healthy spell in between stops the whole deployment, because
# restarting forever would hide the fault.
class Supervisor:
    def __init__(
        self,
        specs: typing.Sequence[ChildSpec],
        max_restarts: int = 10,
        first_delay_seconds: float = 0.5,
        max_delay_seconds: float = 5.0,
        stop_timeout_seconds: float = 25.0,
        healthy_seconds: float = 60.0,
        poll_seconds: float = 0.1,
        launch: typing.Callable = subprocess.Popen,
    ):
        self._specs = tuple(specs)
        self._max_restarts = max_restarts
        self._first_delay = first_delay_seconds
        self._max_delay = max_delay_seconds
        self._stop_timeout = stop_timeout_seconds
        self._healthy_seconds = healthy_seconds
        self._poll_seconds = poll_seconds
        self._started_at = {}
        self._launch = launch
        self._children = {}
        self._restarts = {}
        self._failures = {}
        self._last_exit = {}
        self._restart_at = {}
        self._finished = set()
        self._stopping = False

    def request_stop(self):
        self._stopping = True

    def reports(self) -> list[ChildReport]:
        result = []
        for spec in self._specs:
            result.append(
                ChildReport(
                    spec.name,
                    self._restarts.get(spec.name, 0),
                    self._last_exit.get(spec.name),
                )
            )
        return result

    def _start(self, spec: ChildSpec):
        _logger.info('starting %s', spec.name)
        self._children[spec.name] = self._launch(list(spec.command))
        self._started_at[spec.name] = time.monotonic()

    def _delay(self, restarts: int) -> float:
        return min(self._first_delay * 2 ** (restarts - 1), self._max_delay)

    # One pass over the children. Returns False when the deployment must stop because a
    # child has failed too often.
    def _check(self) -> bool:
        for spec in self._specs:
            name = spec.name
            if name in self._finished:
                continue
            if name in self._restart_at:
                if time.monotonic() >= self._restart_at[name]:
                    del self._restart_at[name]
                    self._start(spec)
                continue
            code = self._children[name].poll()
            if code is None:
                continue
            self._last_exit[name] = code
            if code == 0:
                _logger.info('%s finished', name)
                self._finished.add(name)
                continue
            if time.monotonic() - self._started_at[name] >= self._healthy_seconds:
                self._failures[name] = 0
            self._failures[name] = self._failures.get(name, 0) + 1
            restarts = self._restarts.get(name, 0) + 1
            self._restarts[name] = restarts
            if self._failures[name] > self._max_restarts:
                _logger.error(
                    '%s exited with %s and has now failed %s times; stopping everything',
                    name,
                    code,
                    restarts,
                )
                return False
            delay = self._delay(self._failures[name])
            _logger.warning(
                '%s exited with %s; restart %s in %.1fs', name, code, restarts, delay
            )
            self._restart_at[name] = time.monotonic() + delay
        return True

    def _stop_children(self):
        running = []
        for spec in self._specs:
            child = self._children.get(spec.name)
            if child is not None and child.poll() is None:
                child.terminate()
                running.append((spec.name, child))
        deadline = time.monotonic() + self._stop_timeout
        for name, child in running:
            remaining = max(0.0, deadline - time.monotonic())
            try:
                child.wait(timeout=remaining)
            except subprocess.TimeoutExpired:
                _logger.warning('%s did not stop in time; killing it', name)
                child.kill()
                child.wait()

    def _install_signals(self):
        def handler(signum, frame):
            _logger.info('signal %s received, stopping all processes', signum)
            self.request_stop()

        signal.signal(signal.SIGTERM, handler)
        signal.signal(signal.SIGINT, handler)

    # Returns 0 when every child finished or a stop was requested, 1 when a child failed
    # too often.
    def run(self, install_signals: bool = True) -> int:
        if install_signals:
            self._install_signals()
        code = 0
        try:
            for spec in self._specs:
                self._start(spec)
            while not self._stopping:
                if not self._check():
                    code = 1
                    break
                if len(self._finished) == len(self._specs):
                    break
                time.sleep(self._poll_seconds)
        finally:
            self._stop_children()
        return code

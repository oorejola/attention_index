import logging

_logger = logging.getLogger(__name__)


class Alerts:
    def send(self, text: str):
        raise NotImplementedError


# Logs each alert and keeps it in memory so tests can assert on what was raised.
class LogAlerts(Alerts):
    def __init__(self):
        self._sent = []

    @property
    def sent(self) -> list[str]:
        return list(self._sent)

    def send(self, text: str):
        self._sent.append(text)
        _logger.warning('ALERT: %s', text)

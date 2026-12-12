import logging
import sys


def initialize_logging(level: int = logging.INFO):
    logging.basicConfig(
        level=level,
        stream=sys.stderr,
        format='%(asctime)s %(levelname)s %(name)s: %(message)s',
    )


# Puts a process name in front of every log line, so the output of several processes
# sharing one terminal can be told apart.
def label_logging(label: str):
    formatter = logging.Formatter(
        f'%(asctime)s [{label}] %(levelname)s %(name)s: %(message)s'
    )
    for handler in logging.getLogger().handlers:
        handler.setFormatter(formatter)

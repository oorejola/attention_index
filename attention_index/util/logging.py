import logging
import sys


def initialize_logging(level: int = logging.INFO):
    logging.basicConfig(
        level=level,
        stream=sys.stderr,
        format='%(asctime)s %(levelname)s %(name)s: %(message)s',
    )

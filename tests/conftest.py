import pytest

from attention_index.config import load_config
from attention_index.store import Store


@pytest.fixture
def store():
    result = Store(':memory:')
    yield result
    result.close()


@pytest.fixture
def config():
    return load_config('config')

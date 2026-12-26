import os
from collections.abc import Iterator

import pytest
from redis.client import Redis

from psmq.connection import get_redis_from_url


@pytest.fixture
def conn() -> Iterator[Redis]:
    """Get a connection to an empty database of a real Redis server."""
    # Not redislite: it bundles Redis 6.2, which has no functions.
    url = os.environ.get("PSMQ_TEST_REDIS_URL")
    if not url:
        pytest.fail("Set PSMQ_TEST_REDIS_URL to a Redis 7 database that the tests may erase.")
    connection = get_redis_from_url(url)
    connection.flushdb()
    yield connection
    connection.close()

"""Reset DispatcherService's class-level circuit breaker, semaphore and intent cache around every test."""

import pytest

from src.core.cache import intent_cache
from src.services.chat.dispatcher import DispatcherService


@pytest.fixture(autouse=True)
def _reset_dispatcher_class_state():
    """Reset class-level circuit breaker, semaphore, and cache state between tests."""
    DispatcherService._intent_failures = {}
    DispatcherService._concurrency_semaphore = None
    intent_cache._cache.clear()
    intent_cache._hits = 0
    intent_cache._misses = 0
    yield
    DispatcherService._intent_failures = {}
    DispatcherService._concurrency_semaphore = None
    intent_cache._cache.clear()

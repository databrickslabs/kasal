"""Fixtures for the GenieRepository suites."""

import pytest


@pytest.fixture(autouse=True)
def _clear_spaces_cache():
    """The full-spaces list is cached per host in a MODULE-LEVEL dict; clear it
    between tests so each test's mocked HTTP responses are actually fetched."""
    import src.repositories.genie_repository as _gr

    _gr._SPACES_CACHE.clear()
    _gr._SPACES_LOCKS.clear()
    yield
    _gr._SPACES_CACHE.clear()
    _gr._SPACES_LOCKS.clear()

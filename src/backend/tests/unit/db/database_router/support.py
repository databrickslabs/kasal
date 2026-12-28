"""Helpers shared by the database-router suites."""


def make_async_ctx(session):
    """Create an async context manager that yields *session*."""

    class _Ctx:
        async def __aenter__(self):
            return session

        async def __aexit__(self, exc_type, exc_val, exc_tb):
            return False

    return _Ctx()

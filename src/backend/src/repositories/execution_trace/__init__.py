"""Concerns behind ``ExecutionTraceRepository``.

The class stays in ``src.repositories.execution_trace_repository``, the path
that callers and tests import. ``deletion`` holds the methods that remove trace
rows, which the repository inherits. They flush on the session the repository
was given and never commit; the caller owns the transaction.
"""

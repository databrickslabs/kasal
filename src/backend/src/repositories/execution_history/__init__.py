"""Concerns behind ``ExecutionHistoryRepository``.

The class stays in ``src.repositories.execution_history_repository``, the path
that callers and tests import and patch. These modules hold the method families
it inherits: deleting runs with their dependent rows (``deletion``) and the
checkpoint columns a resumable run carries (``checkpoints``). None of them opens
a session; each works on the one the repository was given.
"""

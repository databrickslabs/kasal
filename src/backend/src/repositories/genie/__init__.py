"""Concerns behind ``GenieRepository``.

The class stays in ``src.repositories.genie_repository``, the path that callers
and tests import and patch (``get_auth_context`` is looked up there).
``query_workflow`` holds ``execute_query``, which the repository inherits: it
sends a question and polls the repository's own conversation calls for the
answer.
"""

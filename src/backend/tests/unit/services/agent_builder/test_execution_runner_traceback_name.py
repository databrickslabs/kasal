"""``run_crew_in_process`` can always log a traceback.

An ``import traceback`` inside the function made ``traceback`` one of its local names. On every
path that did not pass through that import (it sat in a fallback for a failed start log), the
cleanup's ``traceback.format_exc()`` raised ``UnboundLocalError`` instead of logging the
original error, and the cancelled run's own status write was skipped (seen in a live run).
"""

from src.services.agent_builder import execution_runner


def test_traceback_is_not_a_local_name_of_run_crew_in_process():
    code = execution_runner.run_crew_in_process.__code__
    assert "traceback" not in code.co_varnames
    assert "traceback" in code.co_names  # read from the module, which imports it


def test_the_module_imports_traceback():
    assert execution_runner.traceback.format_exc

"""A primed run credential does not outlive the test that primed it (``tests/conftest.py``)."""

from src.utils import run_credential


def test_a_test_may_prime_the_run_credential():
    run_credential.record_primed_credential("tg", None)
    assert run_credential.primed_credential(None) == (True, None)


def test_the_next_test_starts_unprimed():
    """Runs after the test above (file order), so the shared cleanup must have reset it.

    Before it did, a child run driven in-process left the credential primed, and
    every later ``get_auth_context`` without a group on that worker returned None.
    """
    assert run_credential.primed_credential(None) == (False, None)

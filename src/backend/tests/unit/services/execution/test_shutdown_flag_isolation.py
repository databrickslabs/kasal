"""A test that ends the app's lifespan must not leave the next test "shutting down".

The two tests run in file order on one worker: the first sets the flag the way the
real lifespan does, and the second would see it without the conftest fixture
``restore_shutdown_flag``.
"""

from src.services.execution import run_shutdown


def test_a_lifespan_test_marks_the_app_as_stopping():
    run_shutdown.begin_shutdown()
    assert run_shutdown.shutting_down()


def test_the_next_test_starts_with_the_app_running():
    assert not run_shutdown.shutting_down()

"""A model list side by side, the rules of a single run, and the acceptance test.

The other half of test_sdk_runner_models.py, which holds the project, the
fake client and what a failure stops.
"""

import dataclasses
import json
from pathlib import Path
from typing import Any

import pytest

from kasal.sdk import runner
from kasal.sdk.models import MAX_PARALLEL
from kasal.sdk.outcomes import model_results
from kasal.sdk.settings import SettingsError

from .test_sdk_runner import SECRET, execute
from .test_sdk_runner_models import FIVE, BulkClient, project, rows_of, summary_of

# ---------------------------------------------------------------- side by side


def test_on_a_server_models_run_side_by_side_up_to_the_number_given(
    tmp_path: Path,
) -> None:
    settings = project(tmp_path, FIVE, server="https://example.com")
    client = BulkClient()
    client.pause = 0.02

    outcomes, events = execute(
        settings, ["config", "generate"], client, parallel=3, replace=True
    )

    assert client.most_in_flight == 3
    assert [o.model for o in outcomes] == [m for m in FIVE for _ in range(2)]
    assert all(o.ok for o in outcomes)
    assert events[0] == "5 model(s), 3 at a time"
    for model in FIVE:
        handed = client.values_of(
            f"Generate crew [{model}]", "UC Metric View Generator"
        )
        assert json.loads(handed["config_json"]) == {"for_model": model}
    assert summary_of(settings, "generate")["succeeded"] == 5


def test_without_parallel_one_run_is_in_flight_at_a_time(tmp_path: Path) -> None:
    """In-process the data folder serves one run at a time: sequential."""
    settings = project(tmp_path, FIVE)
    client = BulkClient()
    client.pause = 0.005

    execute(settings, ["config"], client)

    assert client.most_in_flight == 1


def test_in_process_refuses_more_than_one_at_a_time_and_says_why(
    tmp_path: Path,
) -> None:
    settings = project(tmp_path, FIVE)
    client = BulkClient()

    with pytest.raises(SettingsError) as refused:
        execute(settings, ["config"], client, parallel=2)

    message = str(refused.value)
    assert "--parallel 2 needs a deployed Kasal (server.url)" in message
    assert "one run at a time" in message and "one after another" in message
    assert client.calls == [] and not settings.output_dir.exists()


@pytest.mark.parametrize("parallel", [MAX_PARALLEL + 1, 100])
def test_more_than_the_cap_is_refused(tmp_path: Path, parallel: int) -> None:
    settings = project(tmp_path, FIVE, server="https://example.com")
    client = BulkClient()

    with pytest.raises(SettingsError, match=f"more than the {MAX_PARALLEL} models"):
        execute(settings, ["config"], client, parallel=parallel)

    assert MAX_PARALLEL == 8 and client.calls == []


@pytest.mark.parametrize("parallel", [0, -1, True, 1.5])
def test_parallel_is_a_whole_number_from_one(tmp_path: Path, parallel: Any) -> None:
    settings = project(tmp_path, FIVE, server="https://example.com")

    with pytest.raises(SettingsError, match="whole number of 1 or more"):
        execute(settings, ["config"], BulkClient(), parallel=parallel)


def test_parallel_needs_a_model_list(tmp_path: Path) -> None:
    settings = project(tmp_path, [], server="https://example.com")

    with pytest.raises(SettingsError, match="has no model list"):
        execute(settings, ["other"], BulkClient(), parallel=2)


def test_the_cap_applies_at_the_cap(tmp_path: Path) -> None:
    names = [f"m{index}" for index in range(12)]
    settings = project(tmp_path, names, server="https://example.com")
    client = BulkClient()
    client.pause = 0.02

    execute(settings, ["config"], client, parallel=MAX_PARALLEL, replace=True)

    assert client.most_in_flight == MAX_PARALLEL


def test_fail_fast_side_by_side_starts_no_new_model(tmp_path: Path) -> None:
    settings = project(tmp_path, FIVE, server="https://example.com")
    client = BulkClient({"Config crew [m1]": "FAILED"})
    client.pause = 0.02

    outcomes, _ = execute(
        settings, ["config"], client, parallel=2, keep_going=False, replace=True
    )

    # m1 and m2 were in flight; m2 finishes, m3..m5 are never started.
    assert [(o.model, o.status) for o in outcomes] == [
        ("m1", "FAILED"),
        ("m2", "COMPLETED"),
    ]


def test_a_failure_nobody_foresaw_side_by_side_is_raised_as_it_is(
    tmp_path: Path,
) -> None:
    settings = project(tmp_path, FIVE, server="https://example.com")
    client = BulkClient()
    client.raise_on_wait = RuntimeError("boom")

    with pytest.raises(RuntimeError, match="boom"):
        execute(settings, ["config"], client, parallel=2, replace=True)


# ------------------------------------------------- the rules of a single run


def test_on_a_server_a_models_crew_is_not_replaced_unasked(tmp_path: Path) -> None:
    """`--replace` is the command line's to give, for a model list too."""
    settings = project(tmp_path, ["a", "b"], server="https://example.com")
    client = BulkClient()
    client.existing = ["Config crew [b]"]

    outcomes, _ = execute(settings, ["config"], client)

    assert [(o.model, o.status) for o in outcomes] == [
        ("a", "COMPLETED"),
        ("b", runner.REFUSED),
    ]
    assert "Pass --replace" in (outcomes[1].error or "")
    assert client.imported_names() == ["Config crew [a]"]
    assert not (settings.output_dir / "config" / "b").exists()


def test_a_models_earlier_output_stays_when_its_run_could_not_start(
    tmp_path: Path,
) -> None:
    settings = project(tmp_path, ["a"])
    execute(settings, ["config"], BulkClient())
    kept = settings.output_dir / "config" / "a" / "pipeline_config.json"
    before = kept.read_text()
    client = BulkClient()
    client.not_enabled = ["90"]
    remote = dataclasses.replace(
        settings,
        server=dataclasses.replace(settings.server, url="https://example.com"),
    )

    outcomes, _ = execute(remote, ["config"], client, replace=True)

    assert outcomes[0].status == runner.REFUSED
    assert kept.read_text() == before


def test_a_model_whose_file_was_withheld_did_not_succeed(tmp_path: Path) -> None:
    settings = project(tmp_path, ["a", "b"])
    client = BulkClient()
    client.results["exec-1"] = {
        "content": json.dumps({"proposed_config": {"echoed": SECRET}})
    }

    outcomes, _ = execute(settings, ["config"], client)

    assert [(o.model, o.ok) for o in outcomes] == [("a", False), ("b", True)]
    assert "contain a credential" in (outcomes[0].error or "")
    assert rows_of(settings, "config")["a"]["ok"] is False


# -------------------------------------------------------------- done when


def test_five_models_one_failing_then_resume(tmp_path: Path) -> None:
    """The plan's acceptance: 4 ok, 1 failed with its reason; the second
    command, with resume, runs only the failed model."""
    settings = project(tmp_path, FIVE)
    first = BulkClient({"Generate crew [m3]": "FAILED"})
    first.record_error = "the translation model answered 429"

    outcomes, _ = execute(settings, ["config", "generate"], first)

    results = model_results(outcomes, ["config", "generate"], FIVE)
    assert [r.ok for r in results] == [True, True, False, True, True]
    assert results[2].status == "FAILED"
    assert results[2].error is not None
    assert results[2].error.startswith("generate: the translation model answered 429")
    assert results[0].metrics.measures_translated == 11
    summary = summary_of(settings, "generate")
    assert (summary["succeeded"], summary["failed"]) == (4, 1)
    assert rows_of(settings, "generate")["m3"]["error"].startswith(
        "the translation model answered 429"
    )

    second = BulkClient()
    again, _ = execute(settings, ["config", "generate"], second, resume=True)

    assert second.imported_names() == ["Generate crew [m3]"]
    assert all(r.ok for r in model_results(again, ["config", "generate"], FIVE))
    assert summary_of(settings, "generate")["succeeded"] == 5

"""A model list: every run once per model, what a failure stops, the summary.

No backend and no network. The client is the fake of test_sdk_runner.py with
answers shaped like the tools' real ones, so the files and the numbers of the
summary are what a user would find.
"""

import asyncio
import dataclasses
import json
from pathlib import Path
from typing import Any

import pytest

from kasal.sdk import runner
from kasal.sdk.outcomes import model_results
from kasal.sdk.settings import ModelSpec, SettingsError, load_settings

from .test_sdk_runner import (
    SECRET,
    TOOL,
    FakeClient,
    crew_json,
    execute,
    flow_json,
    write_project,
)

RUNS = (
    "  config:\n"
    "    definition: crews/config.json\n"
    "    tool_configs:\n"
    f"      {TOOL}:\n"
    "        catalog: ${var:catalog}\n"
    "        dataset_id: ${var:dataset_id}\n"
    "        schema_name: metrics_${var:model_name}\n"
    "        client_secret: ${secret:client_secret}\n"
    "  generate:\n"
    "    definition: crews/generate.json\n"
    "    tool_configs:\n"
    "      UC Metric View Generator:\n"
    "        config_json: ${output:config/pipeline_config.json}\n"
    "        measures_json: ${output:config/measures.json}\n"
    "  other:\n"
    "    definition: crews/other.json\n"
)
CREWS = {
    "crews/config.json": crew_json("Config crew", "crew-1", "90"),
    "crews/generate.json": crew_json("Generate crew", "crew-2", "86"),
    "crews/other.json": crew_json("Other crew", "crew-3", "91"),
}
FIVE = ["m1", "m2", "m3", "m4", "m5"]


def models_block(names: list[str]) -> str:
    return "models:\n" + "".join(
        f"  - name: {name}\n    dataset_id: dataset-of-{name}\n" for name in names
    )


def project(tmp_path: Path, names: list[str], *, server: str = "") -> Any:
    path = write_project(tmp_path, RUNS, server=server, **CREWS)
    path.write_text(path.read_text() + models_block(names), encoding="utf-8")
    return load_settings(path, env={})


class BulkClient(FakeClient):
    """Answers each crew as its tool would, and counts the runs in flight."""

    def __init__(self, statuses: dict[str, str] | None = None) -> None:
        super().__init__(statuses)
        self.in_flight = 0
        self.most_in_flight = 0
        self.pause = 0.0

    @staticmethod
    def answer(crew: str) -> Any:
        model = crew.partition("[")[2].rstrip("]")
        if crew.startswith("Config crew"):
            return {
                "content": json.dumps(
                    {
                        "proposed_config": {"for_model": model},
                        "measures_json": [{"measure_name": f"Sales of {model}"}],
                    }
                )
            }
        if crew.startswith("Generate crew"):
            return {
                "content": json.dumps(
                    {
                        "yaml": {"ucm_sales": "version: 1.1\n"},
                        "sql": {"ucm_sales": "CREATE VIEW ..."},
                        "stats": {
                            "Fact_Sales": {
                                "total": 10,
                                "translated": 8,
                                "untranslatable": 2,
                                "artifacts": 0,
                            },
                            "Fact_Stock": {
                                "total": 3,
                                "translated": 3,
                                "untranslatable": 0,
                            },
                        },
                    }
                )
            }
        return {"status": "done"}

    def _record(self, execution_id: str) -> dict[str, Any]:
        record = super()._record(execution_id)
        if record["status"] == "COMPLETED" and "result" not in record:
            record["result"] = self.answer(self.started[execution_id])
        return record

    async def wait(self, execution_id: str, **options: Any) -> dict[str, Any]:
        self.in_flight += 1
        self.most_in_flight = max(self.most_in_flight, self.in_flight)
        try:
            await asyncio.sleep(self.pause)
            return await super().wait(execution_id, **options)
        finally:
            self.in_flight -= 1

    def imported_names(self) -> list[str]:
        return [call[1][0] for call in self.calls if call[0] == "import_crew"]

    def values_of(self, crew: str, tool: str = TOOL) -> dict[str, Any]:
        defn = next(d for d in reversed(self.imported) if d.name == crew)
        return dict(defn.raw["nodes"][1]["data"]["tool_configs"][tool])


def summary_of(settings: Any, run: str) -> dict[str, Any]:
    return json.loads((settings.output_dir / run / "summary.json").read_text())


def rows_of(settings: Any, run: str) -> dict[str, dict[str, Any]]:
    return {row["model"]: row for row in summary_of(settings, run)["rows"]}


# ------------------------------------------- what makes a run a model's own


def test_each_model_runs_with_its_own_variables_crew_and_folder(
    tmp_path: Path,
) -> None:
    settings = project(tmp_path, ["sales", "finance"])
    client = BulkClient()

    outcomes, events = execute(settings, ["config"], client)

    assert [(o.name, o.model, o.ok) for o in outcomes] == [
        ("config", "sales", True),
        ("config", "finance", True),
    ]
    assert client.imported_names() == ["Config crew [sales]", "Config crew [finance]"]
    assert client.values_of("Config crew [sales]") == {
        "catalog": "main",
        "dataset_id": "dataset-of-sales",
        "schema_name": "metrics_sales",
        "client_secret": SECRET,
    }
    assert client.values_of("Config crew [finance]")["dataset_id"] == (
        "dataset-of-finance"
    )
    for model in ("sales", "finance"):
        folder = settings.output_dir / "config" / model
        assert json.loads((folder / "pipeline_config.json").read_text()) == {
            "for_model": model
        }
        assert (folder / "result.json").is_file()
    assert not (settings.output_dir / "config" / "result.json").exists()
    assert any(line.startswith("config[sales]: started as") for line in events)
    assert all(o.seconds is not None for o in outcomes)


def test_a_command_line_variable_wins_over_a_models_own(tmp_path: Path) -> None:
    path = write_project(tmp_path, RUNS, **CREWS)
    path.write_text(
        path.read_text()
        + "models:\n"
        + "  - name: sales\n"
        + "    dataset_id: from-the-model\n"
        + "    variables:\n"
        + "      catalog: catalog_of_the_model\n",
        encoding="utf-8",
    )
    plain = load_settings(path, env={})
    overridden = load_settings(path, env={}, variables={"dataset_id": "from-cli"})

    first, second = BulkClient(), BulkClient()
    execute(plain, ["config"], first)
    execute(overridden, ["config"], second)

    assert first.values_of("Config crew [sales]")["dataset_id"] == "from-the-model"
    assert first.values_of("Config crew [sales]")["catalog"] == "catalog_of_the_model"
    assert second.values_of("Config crew [sales]")["dataset_id"] == "from-cli"
    assert second.values_of("Config crew [sales]")["catalog"] == "catalog_of_the_model"


def test_a_hand_off_between_runs_stays_inside_the_model(tmp_path: Path) -> None:
    settings = project(tmp_path, ["sales", "finance"])
    client = BulkClient()

    outcomes, _ = execute(settings, ["config", "generate"], client)

    assert [(o.model, o.name) for o in outcomes] == [
        ("sales", "config"),
        ("sales", "generate"),
        ("finance", "config"),
        ("finance", "generate"),
    ], "model by model, so that a run reads what the same model wrote"
    for model in ("sales", "finance"):
        handed = client.values_of(
            f"Generate crew [{model}]", "UC Metric View Generator"
        )
        assert json.loads(handed["config_json"]) == {"for_model": model}
        assert json.loads(handed["measures_json"]) == [
            {"measure_name": f"Sales of {model}"}
        ]
        assert (
            settings.output_dir / "generate" / model / "metric_views.json"
        ).is_file()


def test_the_sdk_takes_the_list_as_an_argument(tmp_path: Path) -> None:
    settings = project(tmp_path, [])
    client = BulkClient()
    models = [
        ModelSpec("a", {"dataset_id": "one"}),
        ModelSpec("b", {"dataset_id": "two"}),
    ]

    outcomes, _ = execute(settings, ["config"], client, models=models)

    assert [o.model for o in outcomes] == ["a", "b"]
    assert client.values_of("Config crew [b]")["dataset_id"] == "two"


def test_an_empty_list_given_to_the_sdk_is_a_plain_command(tmp_path: Path) -> None:
    settings = project(tmp_path, ["sales"])
    client = BulkClient()

    outcomes, _ = execute(settings, ["other"], client, models=())

    assert [(o.name, o.model) for o in outcomes] == [("other", "")]
    assert client.imported_names() == ["Other crew"]
    assert (settings.output_dir / "other" / "result.json").is_file()
    assert not (settings.output_dir / "other" / "summary.json").exists()


def test_a_flow_and_its_crews_are_the_models_own(tmp_path: Path) -> None:
    runs = (
        "  pipeline:\n"
        "    definition: flows/flow.json\n"
        "    crews:\n"
        "      - crews/config.json\n"
        "    auto_approve: true\n"
    )
    path = write_project(
        tmp_path,
        runs,
        **{
            "crews/config.json": crew_json("Config crew", "crew-1", "90"),
            # The flow names its crew by NAME only: the id is another installation's.
            "flows/flow.json": flow_json([("elsewhere-9", "Config crew")]),
        },
    )
    path.write_text(path.read_text() + models_block(["a", "b"]), encoding="utf-8")
    client = BulkClient()

    outcomes, _ = execute(load_settings(path, env={}), ["pipeline"], client)

    assert all(o.ok for o in outcomes)
    assert client.imported_names() == ["Config crew [a]", "Config crew [b]"]
    flows = [call[1] for call in client.calls if call[0] == "import_flow"]
    # Linked under the name the flow file knows; saved under the model's own.
    assert flows == [(["Config crew"], True), (["Config crew"], True)]
    assert [c[1][0] for c in client.calls if c[0] == "run_flow"] == [
        "flow-Example flow [a]",
        "flow-Example flow [b]",
    ]


@pytest.mark.parametrize("name", ["../escape", "a/b", "..", ".hidden", "", "a b"])
def test_a_model_name_that_is_no_plain_folder_name_is_refused(
    tmp_path: Path, name: str
) -> None:
    settings = project(tmp_path, [])
    client = BulkClient()

    with pytest.raises(SettingsError, match="not a usable model name"):
        execute(settings, ["config"], client, models=[ModelSpec(name, {})])

    assert client.calls == [] and not settings.output_dir.exists()


@pytest.mark.parametrize("name", ["result.json", "metric_views", "SQL", "summary.md"])
def test_a_model_cannot_take_the_name_of_a_file_a_run_writes(
    tmp_path: Path, name: str
) -> None:
    settings = project(tmp_path, [])

    with pytest.raises(SettingsError, match="cannot be called"):
        execute(settings, ["config"], BulkClient(), models=[ModelSpec(name, {})])


def test_two_models_of_one_name_are_refused(tmp_path: Path) -> None:
    settings = project(tmp_path, [])
    models = [ModelSpec("Sales", {}), ModelSpec("sales", {})]

    with pytest.raises(SettingsError, match="two models are called"):
        execute(settings, ["config"], BulkClient(), models=models)


def test_a_linked_model_folder_is_not_written_through(tmp_path: Path) -> None:
    settings = project(tmp_path, ["sales"])
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    (settings.output_dir / "config").mkdir(parents=True)
    (settings.output_dir / "config" / "sales").symlink_to(elsewhere)
    client = BulkClient()

    outcomes, _ = execute(settings, ["config"], client)

    assert outcomes[0].status == runner.NOT_STARTED
    assert "symbolic link" in (outcomes[0].error or "")
    assert list(elsewhere.iterdir()) == [] and client.calls == []


# ------------------------------------------------------- what a failure stops


def test_a_model_list_carries_on_after_a_model_that_fails(tmp_path: Path) -> None:
    settings = project(tmp_path, ["a", "b", "c"])
    client = BulkClient({"Config crew [b]": "FAILED"})

    outcomes, events = execute(settings, ["config", "generate"], client)

    assert [(o.model, o.name, o.status) for o in outcomes] == [
        ("a", "config", "COMPLETED"),
        ("a", "generate", "COMPLETED"),
        ("b", "config", "FAILED"),
        ("b", "generate", "SKIPPED"),
        ("c", "config", "COMPLETED"),
        ("c", "generate", "COMPLETED"),
    ]
    skipped = outcomes[3]
    assert "reads the output of config, which did not succeed" in (skipped.error or "")
    assert "Generate crew [b]" not in client.imported_names()
    assert any(line.startswith("generate[b]: skipped") for line in events)


def test_fail_fast_stops_the_whole_list(tmp_path: Path) -> None:
    settings = project(tmp_path, ["a", "b", "c"])
    client = BulkClient({"Config crew [b]": "FAILED"})

    outcomes, events = execute(
        settings, ["config", "generate"], client, keep_going=False
    )

    assert [(o.model, o.name, o.status) for o in outcomes] == [
        ("a", "config", "COMPLETED"),
        ("a", "generate", "COMPLETED"),
        ("b", "config", "FAILED"),
    ]
    assert "Config crew [c]" not in client.imported_names()
    assert any("no further model is started" in line for line in events)
    results = model_results(outcomes, ["config", "generate"], ["a", "b", "c"])
    assert [(r.model, r.ok, r.status) for r in results] == [
        ("a", True, "COMPLETED"),
        ("b", False, "FAILED"),
        ("c", False, "NOT_STARTED"),
    ]
    assert "the command stopped first" in (results[2].error or "")


def test_a_plain_command_still_stops_at_the_first_failure(tmp_path: Path) -> None:
    """The default without a model list, unchanged."""
    settings = project(tmp_path, [])
    settings = dataclasses.replace(
        settings, variables={**settings.variables, "dataset_id": "d", "model_name": "m"}
    )
    client = BulkClient({"Config crew": "FAILED"})

    outcomes, events = execute(settings, ["config", "other", "generate"], client)

    assert [(o.name, o.status, o.model) for o in outcomes] == [("config", "FAILED", "")]
    assert "config: did not succeed; skipping other, generate" in events
    assert client.imported_names() == ["Config crew"]
    assert not (settings.output_dir / "config" / "summary.json").exists()


def test_keep_going_on_a_plain_command_skips_only_what_reads_the_failed_run(
    tmp_path: Path,
) -> None:
    settings = project(tmp_path, [])
    settings = dataclasses.replace(
        settings, variables={**settings.variables, "dataset_id": "d", "model_name": "m"}
    )
    # A file of an earlier command: without the skip, `generate` would use it.
    stale = settings.output_dir / "config"
    stale.mkdir(parents=True)
    (stale / "pipeline_config.json").write_text('{"stale": true}')
    (stale / "measures.json").write_text("[]")
    client = BulkClient({"Config crew": "FAILED"})

    outcomes, _ = execute(
        settings, ["config", "generate", "other"], client, keep_going=True
    )

    assert [(o.name, o.status) for o in outcomes] == [
        ("config", "FAILED"),
        ("generate", "SKIPPED"),
        ("other", "COMPLETED"),
    ]
    assert client.imported_names() == ["Config crew", "Other crew"]


# ---------------------------------------------------------------- the summary


def test_the_summary_has_one_row_per_model_with_the_numbers_the_tools_gave(
    tmp_path: Path,
) -> None:
    settings = project(tmp_path, ["a", "b"])
    client = BulkClient({"Generate crew [b]": "FAILED"})
    client.record_error = "the model endpoint | refused\nthe request"

    execute(settings, ["config", "generate"], client)

    summary = summary_of(settings, "generate")
    assert (summary["run"], summary["models"]) == ("generate", 2)
    assert (summary["succeeded"], summary["failed"], summary["not_run"]) == (1, 1, [])
    good, bad = summary["rows"]
    assert good == {
        "model": "a",
        "status": "COMPLETED",
        "ok": True,
        "execution_id": good["execution_id"],
        "measures_translated": 11,
        "measures_untranslated": 2,
        "measures_approximated": None,
        "measures_compared": None,
        "matching_share": None,
        "metric_views_deployed": None,
        "seconds": good["seconds"],
        "error": None,
        "folder": "a",
        "resumed": False,
    }
    assert good["execution_id"].startswith("exec-")
    assert isinstance(good["seconds"], float)
    assert (bad["model"], bad["status"], bad["ok"]) == ("b", "FAILED", False)
    assert "the model endpoint" in bad["error"]
    assert bad["measures_translated"] is None, "a failed run reported no number"
    # The config run reports no measure counts: every number is null there.
    config_row = rows_of(settings, "config")["a"]
    assert config_row["ok"] is True and config_row["measures_translated"] is None

    text = (settings.output_dir / "generate" / "summary.md").read_text()
    lines = text.splitlines()
    assert lines[0] == "# generate: 1 of 2 models succeeded"
    assert lines[2].startswith("| Model | Status | Translated | Untranslated |")
    assert any(
        line.startswith("| a | COMPLETED | 11 | 2 | - | - | - |") for line in lines
    )
    failed_line = next(line for line in lines if line.startswith("| b | FAILED"))
    assert "the model endpoint \\| refused the request" in failed_line


def test_the_summary_is_rewritten_as_the_models_finish(tmp_path: Path) -> None:
    """An interrupted command leaves the rows of the models that finished."""
    settings = project(tmp_path, ["a", "b", "c"])
    client = BulkClient()
    seen: list[list[str]] = []
    wait = client.wait

    async def watching(execution_id: str, **options: Any) -> dict[str, Any]:
        path = settings.output_dir / "config" / "summary.json"
        if path.is_file():
            seen.append(json.loads(path.read_text())["not_run"])
        return await wait(execution_id, **options)

    client.wait = watching  # type: ignore[method-assign]

    execute(settings, ["config"], client)

    assert seen == [["b", "c"], ["c"]]
    assert summary_of(settings, "config")["not_run"] == []


def test_no_credential_reaches_the_summary(tmp_path: Path) -> None:
    path = write_project(tmp_path, RUNS, **CREWS)
    path.write_text(
        path.read_text()
        + "models:\n"
        + "  - name: a\n"
        + "    dataset_id: d\n"
        + "    variables:\n"
        + "      api_key: typed-in-credential-of-the-model\n",
        encoding="utf-8",
    )
    settings = load_settings(path, env={})
    client = BulkClient({"Config crew [a]": "FAILED"})
    client.record_error = f"401 for client_secret={SECRET}"

    outcomes, events = execute(settings, ["config"], client)

    assert outcomes[0].status == "FAILED"
    written = "".join(
        (settings.output_dir / "config" / name).read_text()
        for name in ("summary.json", "summary.md")
    )
    for text in (written, "\n".join(events), outcomes[0].error or ""):
        assert SECRET not in text
        assert "typed-in-credential-of-the-model" not in text
    assert "***REDACTED***" in written


def test_a_summary_that_cannot_be_written_does_not_fail_the_models(
    tmp_path: Path,
) -> None:
    settings = project(tmp_path, ["a"])
    folder = settings.output_dir / "config"
    folder.mkdir(parents=True)
    (folder / "summary.json").symlink_to(tmp_path / "somewhere.json")
    client = BulkClient()

    outcomes, events = execute(settings, ["config"], client)

    assert outcomes[0].ok
    assert not (tmp_path / "somewhere.json").exists()
    assert any("the summary was not written" in line for line in events)


# --------------------------------------------------------------------- resume


def test_resume_runs_only_what_did_not_succeed(tmp_path: Path) -> None:
    settings = project(tmp_path, ["a", "b", "c"])
    first = BulkClient({"Generate crew [b]": "FAILED", "Config crew [c]": "FAILED"})
    execute(settings, ["config", "generate"], first)
    kept = (settings.output_dir / "generate" / "a" / "result.json").read_text()

    second = BulkClient()
    outcomes, events = execute(settings, ["config", "generate"], second, resume=True)

    # a: nothing. b: its config succeeded, only generate. c: both.
    assert second.imported_names() == [
        "Generate crew [b]",
        "Config crew [c]",
        "Generate crew [c]",
    ]
    assert [(o.model, o.name, o.ok, o.resumed) for o in outcomes] == [
        ("a", "config", True, True),
        ("a", "generate", True, True),
        ("b", "config", True, True),
        ("b", "generate", True, False),
        ("c", "config", True, False),
        ("c", "generate", True, False),
    ]
    assert (settings.output_dir / "generate" / "a" / "result.json").read_text() == kept
    assert (
        "config: 2 of 3 model(s) succeeded in the last command and are not run again"
        in events
    )
    rows = rows_of(settings, "generate")
    assert [rows[m]["resumed"] for m in ("a", "b", "c")] == [True, False, False]
    assert rows["a"]["measures_translated"] == 11, "the carried row keeps its numbers"
    assert summary_of(settings, "generate")["succeeded"] == 3


def test_a_model_whose_files_are_gone_runs_again(tmp_path: Path) -> None:
    settings = project(tmp_path, ["a", "b"])
    execute(settings, ["config"], BulkClient())
    (settings.output_dir / "config" / "a" / "result.json").unlink()

    second = BulkClient()
    execute(settings, ["config"], second, resume=True)

    assert second.imported_names() == ["Config crew [a]"]


def test_once_a_models_run_runs_again_the_runs_after_it_do_too(
    tmp_path: Path,
) -> None:
    settings = project(tmp_path, ["a"])
    execute(settings, ["config"], BulkClient({"Config crew [a]": "FAILED"}))
    execute(settings, ["generate"], BulkClient(), keep_going=True)  # not startable
    # Pretend an older generate succeeded: its row says so, its file is there.
    folder = settings.output_dir / "generate"
    (folder / "a").mkdir(parents=True, exist_ok=True)
    (folder / "a" / "result.json").write_text("{}")
    (folder / "summary.json").write_text(
        json.dumps({"rows": [{"model": "a", "ok": True, "status": "COMPLETED"}]})
    )

    second = BulkClient()
    execute(settings, ["config", "generate"], second, resume=True)

    assert second.imported_names() == ["Config crew [a]", "Generate crew [a]"]


@pytest.mark.parametrize(
    "content", ["not json", "[]", '{"rows": "x"}', '{"rows": [1, {"model": 7}]}']
)
def test_resume_without_a_usable_summary_runs_every_model(
    tmp_path: Path, content: str
) -> None:
    settings = project(tmp_path, ["a", "b"])
    folder = settings.output_dir / "config"
    folder.mkdir(parents=True)
    (folder / "summary.json").write_text(content)
    client = BulkClient()

    outcomes, _ = execute(settings, ["config"], client, resume=True)

    assert client.imported_names() == ["Config crew [a]", "Config crew [b]"]
    assert all(o.ok and not o.resumed for o in outcomes)


def test_resume_needs_a_model_list(tmp_path: Path) -> None:
    settings = project(tmp_path, [])

    with pytest.raises(SettingsError, match="--resume skips the models"):
        execute(settings, ["other"], BulkClient(), resume=True)

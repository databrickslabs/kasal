"""The model list: how it is written, what is refused, what a model changes."""

from pathlib import Path
from typing import Any

import pytest

from kasal.sdk import validation
from kasal.sdk.definitions import definition_from_dict
from kasal.sdk.models import (
    MAX_PARALLEL,
    ModelResolver,
    for_model,
    load_models,
    model_settings,
    plan,
    reads_from,
    scalar,
)
from kasal.sdk.secrets import Reference, Resolver
from kasal.sdk.settings import (
    ModelSpec,
    SettingsError,
    literal_secrets,
    load_settings,
)

from .test_sdk_runner import TOOL, crew_json, write_project

RUNS = (
    "  config:\n"
    "    definition: crews/config.json\n"
    "    tool_configs:\n"
    f"      {TOOL}:\n"
    "        catalog: ${var:catalog}\n"
    "        dataset_id: ${var:dataset_id}\n"
    "  generate:\n"
    "    definition: crews/generate.json\n"
    "    tool_configs:\n"
    "      UC Metric View Generator:\n"
    "        config_json: ${output:config/pipeline_config.json}\n"
)
CREWS = {
    "crews/config.json": crew_json("Config crew", "crew-1", "90"),
    "crews/generate.json": crew_json("Generate crew", "crew-2", "86"),
}


def settings_with(tmp_path: Path, models: str, **options: Any) -> Any:
    path = write_project(tmp_path, RUNS, **CREWS)
    path.write_text(path.read_text() + models, encoding="utf-8")
    return load_settings(path, env={}, **options)


# ------------------------------------------------------ in the settings file


def test_a_model_has_a_name_its_ids_and_its_variables(tmp_path: Path) -> None:
    settings = settings_with(
        tmp_path,
        "models:\n"
        "  - name: sales\n"
        "    workspace_id: ws-1\n"
        "    dataset_id: ds-1\n"
        "    variables:\n"
        "      schema_name: sales_metrics\n"
        "      dry_run: false\n"
        "  - dataset_id: 00000000-0000-0000-0000-000000000022\n",
    )

    assert settings.models == (
        ModelSpec(
            "sales",
            {
                "schema_name": "sales_metrics",
                "dry_run": False,
                "workspace_id": "ws-1",
                "dataset_id": "ds-1",
            },
        ),
        # Without a name the model is called by its dataset id.
        ModelSpec(
            "00000000-0000-0000-0000-000000000022",
            {"dataset_id": "00000000-0000-0000-0000-000000000022"},
        ),
    )


def test_a_file_without_models_has_none(tmp_path: Path) -> None:
    assert settings_with(tmp_path, "").models == ()
    assert settings_with(tmp_path, "models:\n").models == ()


@pytest.mark.parametrize(
    ("models", "problem"),
    [
        ("models: sales\n", "models must be a list"),
        ("models:\n  - sales\n", r"models\[0\] must be a mapping"),
        (
            "models:\n  - name: a\n    datset_id: x\n",
            "datset_id is not a known setting",
        ),
        ("models:\n  - name: a\n    variables: x\n", "variables must be a mapping"),
        ("models:\n  - name: 7\n", "name must be text"),
        ("models:\n  - variables: {a: 1}\n", "name is required for a model"),
        ("models:\n  - name: ../up\n", "not usable"),
        ("models:\n  - name: a/b\n", "not usable"),
        ("models:\n  - name: 'a b'\n", "not usable"),
        (
            "models:\n  - name: a\n    dataset_id: x\n    variables: {dataset_id: y}\n",
            "is also set as dataset_id of the model",
        ),
    ],
)
def test_loading_a_model_list_is_strict(
    tmp_path: Path, models: str, problem: str
) -> None:
    with pytest.raises(SettingsError, match=problem):
        settings_with(tmp_path, models)


def test_a_credential_typed_into_a_models_variables_is_found(tmp_path: Path) -> None:
    settings = settings_with(
        tmp_path,
        "models:\n"
        "  - name: a\n"
        "    variables:\n"
        "      client_secret: typed-in\n"
        "      other_secret: ${secret:client_secret}\n",
    )

    assert literal_secrets(settings) == ["models.a.variables.client_secret"]
    lines = [str(problem) for problem in validation.validate(settings, ["generate"])]
    assert any(
        "models.a.variables.client_secret holds a typed-in credential" in line
        for line in lines
    )


# ------------------------------------------------------------ in its own file


def test_a_csv_names_the_fields_and_every_other_column_is_a_variable(
    tmp_path: Path,
) -> None:
    path = tmp_path / "models.csv"
    path.write_text(
        "﻿name, workspace_id,dataset_id,schema_name,dry_run,batch\n"
        "sales,ws-1,ds-1,sales_metrics,false,007\n"
        "\n"
        ",ws-1,ds-2,,true,12\n",
        encoding="utf-8",
    )

    assert load_models(path) == (
        ModelSpec(
            "sales",
            {
                "schema_name": "sales_metrics",
                "dry_run": False,
                "batch": "007",
                "workspace_id": "ws-1",
                "dataset_id": "ds-1",
            },
        ),
        # An empty cell sets nothing; the name falls back to the dataset id.
        ModelSpec(
            "ds-2",
            {
                "dry_run": True,
                "batch": 12,
                "workspace_id": "ws-1",
                "dataset_id": "ds-2",
            },
        ),
    )


@pytest.mark.parametrize(
    ("content", "problem"),
    [
        ("", "lists no model"),
        ("name,dataset_id\n", "lists no model"),
        ("schema_name\nx\n", "must name a 'name' or a 'dataset_id' column"),
        ("name,name\na,b\n", "each once"),
        ("name,\na,b\n", "none empty"),
        ("name\na,b\n", "line 2 has more values"),
        ("name\n../x\n", "not usable"),
        ("name,schema_name\n,x\n", r"line 2\.name is required"),
    ],
)
def test_a_csv_that_is_not_a_model_list_is_refused(
    tmp_path: Path, content: str, problem: str
) -> None:
    path = tmp_path / "models.csv"
    path.write_text(content, encoding="utf-8")

    with pytest.raises(SettingsError, match=problem):
        load_models(path)


@pytest.mark.parametrize(
    "content",
    [
        "- name: a\n  dataset_id: x\n- name: b\n",
        "models:\n  - name: a\n    dataset_id: x\n  - name: b\n",
    ],
)
def test_a_yaml_file_holds_the_list_or_the_one_key(
    tmp_path: Path, content: str
) -> None:
    path = tmp_path / "models.yaml"
    path.write_text(content, encoding="utf-8")

    assert [model.name for model in load_models(path)] == ["a", "b"]


@pytest.mark.parametrize(
    ("name", "content", "problem"),
    [
        ("models.yml", "runs: {}\n", "the one key 'models'"),
        ("models.yml", "models: {}\n", "models must be a list"),
        ("models.yml", "[]\n", "lists no model"),
        ("models.yml", "- name: [\n", "is not valid YAML"),
        ("models.txt", "name\na\n", "is a .csv, .yaml or .yml file"),
        ("models", "name\na\n", "is a .csv, .yaml or .yml file"),
    ],
)
def test_a_file_that_is_not_a_model_list_is_refused(
    tmp_path: Path, name: str, content: str, problem: str
) -> None:
    path = tmp_path / name
    path.write_text(content, encoding="utf-8")

    with pytest.raises(SettingsError, match=problem):
        load_models(path)


def test_a_missing_model_file_is_a_settings_error(tmp_path: Path) -> None:
    for name in ("none.csv", "none.yaml"):
        with pytest.raises(SettingsError, match="cannot be read"):
            load_models(tmp_path / name)


def test_a_value_given_as_text_is_a_boolean_or_a_plain_number_or_text() -> None:
    assert [scalar(text) for text in ("true", "FALSE", "12", "-3", "0.5")] == [
        True,
        False,
        12,
        -3,
        0.5,
    ]
    assert [scalar(text) for text in ("007", "2024_01", "1:30", "on", "")] == [
        "007",
        "2024_01",
        "1:30",
        "on",
        "",
    ]


# ------------------------------------------------------- the plan of a command


def test_a_list_keeps_going_and_a_plain_command_does_not(tmp_path: Path) -> None:
    listed = settings_with(tmp_path, "models:\n  - name: a\n")
    plain = settings_with(tmp_path, "")

    assert plan(listed).keep_going is True and plan(listed).parallel == 1
    assert plan(plain).keep_going is False and plan(plain).models == ()
    assert plan(listed, keep_going=False).keep_going is False
    assert plan(plain, keep_going=True).keep_going is True
    assert plan(listed, models=()).models == ()


def test_side_by_side_needs_a_server_and_stays_within_the_cap(tmp_path: Path) -> None:
    local = settings_with(tmp_path, "models:\n  - name: a\n")
    remote = load_settings(local.path, env={"KASAL_SERVER_URL": "https://example.com"})

    assert plan(remote, parallel=MAX_PARALLEL).parallel == 8
    with pytest.raises(SettingsError, match="more than the 8 models"):
        plan(remote, parallel=9)
    with pytest.raises(SettingsError, match="needs a deployed Kasal"):
        plan(local, parallel=2)


# ------------------------------------------------- what a model makes its own


def test_a_models_variables_sit_between_the_files_and_the_command_lines(
    tmp_path: Path,
) -> None:
    settings = settings_with(
        tmp_path,
        "models:\n"
        "  - name: sales\n"
        "    dataset_id: of-the-model\n"
        "    variables:\n"
        "      catalog: of-the-model\n",
        variables={"dataset_id": "of-the-command-line"},
    )

    own = model_settings(settings, settings.models[0])

    assert own.variables == {
        "model_name": "sales",
        "catalog": "of-the-model",
        "dataset_id": "of-the-command-line",
    }
    assert settings.variables == {
        "catalog": "main",
        "dataset_id": "of-the-command-line",
    }


def test_a_variable_called_model_name_is_the_users(tmp_path: Path) -> None:
    settings = settings_with(tmp_path, "models:\n  - name: a\n", variables={})
    settings.variables["model_name"] = "mine"

    assert (
        model_settings(settings, settings.models[0]).variables["model_name"] == "mine"
    )


def test_a_models_resolver_reads_the_models_files_and_shares_the_secrets(
    tmp_path: Path,
) -> None:
    settings = settings_with(tmp_path, "models:\n  - name: sales\n    dataset_id: d\n")
    reads: list[str] = []

    def reader(key: str) -> str:
        reads.append(key)
        return "the-secret-value"

    base = Resolver(settings, env={}, secret_reader=reader)
    own = model_settings(settings, settings.models[0])
    first, second = (ModelResolver(base, own, name) for name in ("sales", "other"))

    reference = Reference("output", "config/pipeline_config.json")
    assert first.output_path(reference) == (
        settings.output_dir / "config" / "sales" / "pipeline_config.json"
    )
    assert base.output_path(reference) == (
        settings.output_dir / "config" / "pipeline_config.json"
    )
    assert first.resolve("${var:dataset_id}/${var:model_name}") == "d/sales"
    assert first.resolve("${secret:client_secret}") == "the-secret-value"
    assert second.resolve("${secret:client_secret}") == "the-secret-value"
    assert reads == ["client-secret"], "read from the scope once, for all models"
    assert base.sensitive_values() == {"the-secret-value"}


def test_a_models_crew_is_saved_under_a_name_of_its_own() -> None:
    crew = definition_from_dict(crew_json("Config crew"))

    own = for_model(crew, "sales")

    assert (own.name, own.raw["name"]) == ("Config crew [sales]", "Config crew [sales]")
    assert (crew.name, crew.raw["name"]) == ("Config crew", "Config crew")
    assert own.raw["nodes"] == crew.raw["nodes"]


def test_the_runs_a_run_reads_from(tmp_path: Path) -> None:
    settings = settings_with(tmp_path, "")

    assert reads_from(settings.runs["generate"]) == {"config"}
    assert reads_from(settings.runs["config"]) == set()


# ---------------------------------------------------- validation, per model


def test_a_finding_every_model_has_is_reported_once(tmp_path: Path) -> None:
    settings = settings_with(
        tmp_path,
        "models:\n  - name: a\n    dataset_id: x\n  - name: b\n    dataset_id: y\n",
    )

    problems = [p for p in validation.validate(settings, ["generate"]) if p.blocking]

    assert len(problems) == 1
    assert problems[0].message.startswith(
        "${output:config/pipeline_config.json} does not exist yet — run 'config' first"
    )


def test_a_finding_of_some_models_names_them(tmp_path: Path) -> None:
    """`b` gives no dataset id, and the file has none to fall back on."""
    settings = settings_with(
        tmp_path, "models:\n  - name: a\n    dataset_id: x\n  - name: b\n"
    )

    problems = [p for p in validation.validate(settings, ["config"]) if p.blocking]

    assert [str(p) for p in problems] == [
        "config: model b: ${var:dataset_id}: no variable 'dataset_id' is defined"
    ]


def test_a_models_earlier_file_is_looked_for_in_the_models_folder(
    tmp_path: Path,
) -> None:
    settings = settings_with(
        tmp_path,
        "models:\n  - name: a\n    dataset_id: x\n  - name: b\n    dataset_id: y\n",
    )
    folder = settings.output_dir / "config" / "a"
    folder.mkdir(parents=True)
    (folder / "pipeline_config.json").write_text("{}")

    problems = validation.validate(settings, ["generate"])

    lines = [str(p) for p in problems if "pipeline_config" in p.message]
    assert lines == [
        "generate: warning: model a: ${output:config/pipeline_config.json} uses "
        "the existing file from an earlier invocation — name 'config' before "
        "'generate' to write it anew",
        "generate: model b: ${output:config/pipeline_config.json} does not exist "
        "yet — run 'config' first: kasal run config generate",
    ]


def test_a_list_validate_cannot_use_blocks_every_run(tmp_path: Path) -> None:
    settings = settings_with(tmp_path, "models:\n  - name: a\n  - name: A\n")

    problems = validation.validate(settings)

    assert [(p.run, p.blocking) for p in problems] == [("settings", True)]
    assert "two models are called 'A'" in problems[0].message


def test_a_complete_list_validates_clean(tmp_path: Path) -> None:
    settings = settings_with(
        tmp_path,
        "models:\n  - name: a\n    dataset_id: x\n  - name: b\n    dataset_id: y\n",
    )

    blocking = [
        p for p in validation.validate(settings, ["config", "generate"]) if p.blocking
    ]

    assert blocking == []

"""`kasal init`: the scaffold it writes, and that the scaffold is a valid start."""

import json
from pathlib import Path

import pytest
import yaml

from kasal import cli
from kasal.sdk import validation
from kasal.sdk.definitions import TOOL_OPTIONS, load_definition, referenced_crew_ids
from kasal.sdk.handoff import HANDOFF_FILES
from kasal.sdk.secrets import output_references
from kasal.sdk.settings import literal_secrets, load_settings


def code_of(argv: list[str]) -> int:
    try:
        cli.main(argv)
    except SystemExit as exit_:
        return int(exit_.code or 0)
    return 0


@pytest.fixture
def scaffold(tmp_path: Path) -> Path:
    assert code_of(["init", str(tmp_path / "project")]) == 0
    return tmp_path / "project"


def fill_warehouse(project: Path) -> None:
    """A real deploy (benchmark_deploy: dry_run: false) is valid only with a warehouse.

    The fresh scaffold leaves warehouse_id empty, so validation names the block;
    these tests check the rest of the scaffold, so they fill it in first.
    """
    path = project / "kasal.yml"
    text = path.read_text()
    assert text.count('warehouse_id: ""') == 1
    path.write_text(text.replace('warehouse_id: ""', 'warehouse_id: "wh-test"'))


def test_examples_come_from_the_checkout_when_no_wheel_carries_them() -> None:
    examples = cli.examples_dir()

    assert examples.name in ("examples", "_examples")
    assert (examples / "crew_ucmv_pipeline_config_generator.json").is_file()


def test_examples_packaged_in_the_wheel_win(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "_examples").mkdir()
    monkeypatch.setattr(cli, "_PACKAGE_DIR", tmp_path)

    assert cli.examples_dir() == tmp_path / "_examples"


def test_init_writes_the_settings_file_and_the_examples(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    scaffold = tmp_path / "project"
    assert code_of(["init", str(scaffold)]) == 0
    examples = cli.examples_dir()

    assert (scaffold / "kasal.yml").read_text() == cli._TEMPLATE.read_text()
    assert sorted(p.name for p in (scaffold / "crews").iterdir()) == sorted(
        p.name for p in examples.glob("crew_*.json")
    )
    assert sorted(p.name for p in (scaffold / "flows").iterdir()) == sorted(
        p.name for p in examples.glob("flow_*.json")
    )
    # The sample data an example crew names (the Genie configuration of the
    # IOM004 example) is copied too, beside the definitions.
    assert sorted(p.name for p in (scaffold / cli.REFERENCE_FOLDER).iterdir()) == [
        "genie_space_config_example_iom004.json",
        "pbi_report_references_pe002_demo.json",
    ]
    assert ".kasal/" in (scaffold / ".gitignore").read_text()
    out = capsys.readouterr().out
    assert "kasal validate" in out and "kasal run config" in out


def test_init_defaults_to_the_current_folder(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)

    assert code_of(["init"]) == 0
    assert (tmp_path / "kasal.yml").is_file()


def test_init_refuses_to_overwrite(
    scaffold: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    (scaffold / "kasal.yml").write_text("version: 1\n# mine\n")

    code = code_of(["init", str(scaffold)])

    assert code == cli.EXIT_CONFIG
    assert "--force" in capsys.readouterr().err
    assert "# mine" in (scaffold / "kasal.yml").read_text()


def test_force_overwrites_the_scaffold(scaffold: Path) -> None:
    (scaffold / "kasal.yml").write_text("version: 1\n# mine\n")

    assert code_of(["init", str(scaffold), "--force"]) == 0

    assert "# mine" not in (scaffold / "kasal.yml").read_text()


def test_an_existing_gitignore_is_extended_not_replaced(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """`.kasal/` holds the credentials of imported crews: a project that already
    has a .gitignore must not end up with it committable."""
    project = tmp_path / "project"
    project.mkdir()
    (project / ".gitignore").write_text("node_modules/\nout/")

    assert code_of(["init", str(project)]) == 0

    lines = (project / ".gitignore").read_text().splitlines()
    assert lines[:2] == ["node_modules/", "out/"]
    assert ".kasal/" in lines and lines.count("out/") == 1
    assert "Added .kasal/ to .gitignore" in capsys.readouterr().out


def test_a_gitignore_that_covers_both_is_left_as_it_is(scaffold: Path) -> None:
    before = (scaffold / ".gitignore").read_text()

    assert code_of(["init", str(scaffold), "--force"]) == 0

    assert (scaffold / ".gitignore").read_text() == before


def test_force_replaces_a_link_and_not_the_file_it_points_to(
    scaffold: Path, tmp_path: Path
) -> None:
    precious = tmp_path / "precious.yml"
    precious.write_text("do not touch\n")
    (scaffold / "kasal.yml").unlink()
    (scaffold / "kasal.yml").symlink_to(precious)

    assert code_of(["init", str(scaffold)]) == cli.EXIT_CONFIG
    assert code_of(["init", str(scaffold), "--force"]) == 0

    assert precious.read_text() == "do not touch\n"
    assert not (scaffold / "kasal.yml").is_symlink()
    assert (scaffold / "kasal.yml").read_text() == cli._TEMPLATE.read_text()


@pytest.mark.parametrize("folder", ["crews", "flows"])
@pytest.mark.parametrize("force", [[], ["--force"]])
def test_init_never_writes_through_a_linked_folder(
    tmp_path: Path,
    folder: str,
    force: list[str],
    capsys: pytest.CaptureFixture[str],
) -> None:
    """`crews` pointing somewhere else would put the examples there, and with
    --force overwrite what is there."""
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    (elsewhere / "crew_metric_view_deployer.json").write_text("mine\n")
    target = tmp_path / "project"
    target.mkdir()
    (target / folder).symlink_to(elsewhere, target_is_directory=True)

    assert code_of(["init", str(target), *force]) == cli.EXIT_CONFIG

    assert "symbolic link" in capsys.readouterr().err
    assert [path.name for path in elsewhere.iterdir()] == [
        "crew_metric_view_deployer.json"
    ]
    assert (elsewhere / "crew_metric_view_deployer.json").read_text() == "mine\n"
    assert not (target / "kasal.yml").exists()


def test_init_without_examples_is_a_configuration_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(cli, "examples_dir", lambda: tmp_path / "none")

    assert code_of(["init", str(tmp_path / "p")]) == cli.EXIT_CONFIG
    assert "no example crews" in capsys.readouterr().err
    assert not (tmp_path / "p").exists()


# ------------------------------------------------- the scaffold is usable


def test_the_template_names_only_files_that_init_writes(scaffold: Path) -> None:
    settings = load_settings(scaffold / "kasal.yml", env={})

    assert list(settings.runs) == [
        "config",
        "generate",
        "deploy",
        "dashboard_report",
        "dashboard_mapping",
        "dashboard_publish",
        "benchmark",
        "benchmark_deploy",
        "benchmark_check",
        "pipeline",
        "dashboard",
    ]
    for spec in settings.runs.values():
        assert spec.definition.is_file(), spec.definition
        for crew in spec.crews:
            assert load_definition(crew).kind == "crew"
    for name in ("pipeline", "dashboard"):
        assert load_definition(settings.runs[name].definition).kind == "flow"


@pytest.mark.parametrize("name", ["pipeline", "dashboard"])
def test_a_flow_run_lists_exactly_the_crews_its_flow_names(
    scaffold: Path, name: str
) -> None:
    """The flow finds its crews by id, so the list must be those and no others."""
    spec = load_settings(scaffold / "kasal.yml", env={}).runs[name]

    listed = [load_definition(crew).raw["id"] for crew in spec.crews]

    assert listed == referenced_crew_ids(load_definition(spec.definition))


def test_the_pipeline_run_reads_the_source_layer(scaffold: Path) -> None:
    """The generator crew's sample config is replaced by switches only: the flow
    hands the first crew's pipeline config on and keeps the switches on top
    (handoff_json.handoff_config), so the views read the source layer, as in the
    reviewed config of the benchmark. Without it a fresh run deployed 1 of 25."""
    spec = load_settings(scaffold / "kasal.yml", env={}).runs["pipeline"]

    switches = json.loads(spec.tool_configs["UC Metric View Generator"]["config_json"])
    assert switches == {"read_from_source_layer": True, "multi_fact_views": "conformed"}
    assert spec.auto_approve is False


def test_the_standalone_runs_read_the_config_run_as_it_is(scaffold: Path) -> None:
    """generate and benchmark read the config run's file unchanged: read mode there
    comes from a reviewed copy (03-migration-without-the-ui.md), not this file."""
    runs = load_settings(scaffold / "kasal.yml", env={}).runs

    for name in ("generate", "benchmark"):
        options = runs[name].tool_configs["UC Metric View Generator"]
        assert options["config_json"] == "${output:config/pipeline_config.json}"


def test_the_template_holds_no_credential_and_no_customer_value(
    scaffold: Path,
) -> None:
    settings = load_settings(scaffold / "kasal.yml", env={})
    raw = yaml.safe_load((scaffold / "kasal.yml").read_text())

    assert literal_secrets(settings) == []
    assert raw["variables"]["workspace_id"].startswith("00000000-0000-0000-0000-")
    for spec in settings.runs.values():
        for config in spec.tool_configs.values():
            for key, value in config.items():
                if "secret" in key or key in (
                    "tenant_id",
                    "client_id",
                    "admin_client_id",
                ):
                    assert str(value).startswith("${secret:"), key


def test_every_option_the_template_sets_is_an_option_of_its_tool(
    scaffold: Path,
) -> None:
    settings = load_settings(scaffold / "kasal.yml", env={})

    for spec in settings.runs.values():
        for title, options in spec.tool_configs.items():
            assert set(options) <= TOOL_OPTIONS[title], (spec.name, title)


def test_runs_hand_their_files_on_through_the_output_folder(scaffold: Path) -> None:
    """Not through a fixed `out/...` path, which `--out` would break."""
    settings = load_settings(scaffold / "kasal.yml", env={})

    def hand_offs(name: str) -> list[tuple[str, str]]:
        return [
            (run, file)
            for _, run, file in output_references(settings.runs[name].tool_configs)
        ]

    # The config and, beside it, the model as the config run read it: what a
    # flow hands from the config crew to the generator.
    assert hand_offs("generate") == [
        ("config", "pipeline_config.json"),
        *(("config", file) for file in HANDOFF_FILES.values()),
    ]
    options = settings.runs["generate"].tool_configs["UC Metric View Generator"]
    for key, file in HANDOFF_FILES.items():
        assert options[key] == f"${{output:config/{file}}}"
    assert options["result_as_answer"] is True
    config = settings.runs["config"].tool_configs["Pipeline Config Generator"]
    assert config["result_as_answer"] is True
    assert hand_offs("deploy") == [
        ("generate", "metric_views.json"),
        ("generate", "source_layer_ddl.json"),
    ]
    assert "${file:" not in "".join(
        line
        for line in (scaffold / "kasal.yml").read_text().splitlines()
        if not line.lstrip().startswith("#")
    )


def test_the_deploy_run_is_a_dry_run(scaffold: Path) -> None:
    spec = load_settings(scaffold / "kasal.yml", env={}).runs["deploy"]

    assert spec.tool_configs["Metric View Deployer"]["dry_run"] is True


def test_the_fresh_scaffold_can_run_and_says_what_is_still_an_example(
    scaffold: Path,
) -> None:
    """Fresh from `init` nothing blocks: secrets are named under `secrets.keys`
    and each file a run reads is written by the run before it. What is left is
    advice, and it names what the user has not made theirs yet."""
    fill_warehouse(scaffold)
    settings = load_settings(scaffold / "kasal.yml", env={})

    problems = validation.validate(settings)

    assert not any(problem.blocking for problem in problems)
    lines = [str(problem) for problem in problems]
    assert [line for line in lines if "approval gate" in line] == [
        line
        for line in lines
        if line.startswith(
            (
                "pipeline: warning: the flow has 2 approval gate(s)",
                "dashboard: warning: the flow has 2 approval gate(s)",
            )
        )
    ]
    assert sum("approval gate" in line for line in lines) == 2
    for name in ("workspace_id", "dataset_id", "report_id"):
        assert any(
            f"variables.{name} is still the example id" in line for line in lines
        )
    # No reminder about the profile's token: it is asked again on each use.
    assert not any("may run longer than" in line for line in lines)
    assert len(problems) == 5


def test_a_real_deploy_from_the_scaffold_needs_the_warehouse(scaffold: Path) -> None:
    settings = load_settings(
        scaffold / "kasal.yml", env={}, variables={"warehouse_id": ""}
    )
    text = (
        (scaffold / "kasal.yml").read_text().replace("dry_run: true", "dry_run: false")
    )
    (scaffold / "kasal.yml").write_text(text)
    real = load_settings(scaffold / "kasal.yml", env={})

    runs = ["config", "generate", "deploy"]
    dry = [p for p in validation.validate(settings, runs) if p.blocking]
    for_real = [p for p in validation.validate(real, runs) if p.blocking]

    assert dry == []
    assert len(for_real) == 1 and "warehouse_id is empty" in for_real[0].message


def test_a_run_on_its_own_needs_the_file_of_the_run_before_it(scaffold: Path) -> None:
    settings = load_settings(scaffold / "kasal.yml", env={})

    generate = [p for p in validation.validate(settings, ["generate"]) if p.blocking]
    deploy = [p for p in validation.validate(settings, ["deploy"]) if p.blocking]

    # One finding for the seven files of `config`, saying what to run first.
    assert len(generate) == 1
    assert "${output:config/pipeline_config.json}" in generate[0].message
    for file in HANDOFF_FILES.values():
        assert f"${{output:config/{file}}}" in generate[0].message
    assert "run 'config' first: kasal run config generate" in generate[0].message
    assert len(deploy) == 1
    assert "${output:generate/metric_views.json}" in deploy[0].message


def test_the_cli_accepts_the_scaffold(
    scaffold: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    fill_warehouse(scaffold)
    assert code_of(["validate", "-f", str(scaffold / "kasal.yml")]) == 0
    captured = capsys.readouterr()
    assert (
        "OK: config, generate, deploy, dashboard_report, dashboard_mapping, "
        "dashboard_publish, benchmark, benchmark_deploy, benchmark_check, pipeline, dashboard"
        in captured.out
    )
    assert "warning: " in captured.err


def test_an_unnamed_secret_is_a_problem(scaffold: Path) -> None:
    text = (
        (scaffold / "kasal.yml")
        .read_text()
        .replace("    client_secret: client-secret\n", "")
    )
    (scaffold / "kasal.yml").write_text(text)
    fill_warehouse(scaffold)
    settings = load_settings(scaffold / "kasal.yml", env={})

    problems = [p for p in validation.validate(settings) if p.blocking]

    assert problems and all("client_secret" in p.message for p in problems)
    assert {p.run for p in problems} == {
        "config",
        "generate",
        "dashboard_report",
        "benchmark",
        "pipeline",
        "dashboard",
    }


def test_a_fresh_scaffold_blocks_only_the_real_deploys(scaffold: Path) -> None:
    """benchmark_deploy and the pipeline flow's deploy step create views (dry_run: false),
    so with no warehouse they block."""
    settings = load_settings(scaffold / "kasal.yml", env={})

    blocking = [p for p in validation.validate(settings) if p.blocking]

    assert [p.run for p in blocking] == ["benchmark_deploy", "pipeline"]
    assert all("warehouse_id is empty" in p.message for p in blocking)


def test_benchmark_deploy_creates_the_generated_views_in_the_scratch_schema(
    scaffold: Path,
) -> None:
    """compare-reference reads out/benchmark_deploy, so the run must really deploy
    the views the benchmark generated, not the pipeline's."""
    text = yaml.safe_load((scaffold / "kasal.yml").read_text())
    run = text["runs"]["benchmark_deploy"]

    assert run["definition"] == "crews/crew_metric_view_deployer.json"
    options = run["tool_configs"]["Metric View Deployer"]
    assert options["yaml_specs_json"] == "${output:benchmark/metric_views.json}"
    assert options["dry_run"] is False
    assert options["catalog"] == "${var:catalog}"
    assert options["schema_name"] == "${var:schema_name}"
    assert options["warehouse_id"] == "${var:warehouse_id}"

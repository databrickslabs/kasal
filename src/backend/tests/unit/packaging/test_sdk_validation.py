"""`validate`: what would stop or surprise a run, found without starting one."""

import json
from pathlib import Path
from typing import Any

import pytest

from kasal.sdk import runner, validation
from kasal.sdk.secrets import Resolver
from kasal.sdk.settings import load_settings
from kasal.sdk.validation import Problem

from .test_sdk_runner import SECRET, TOOL, crew_json, flow_json, write_project

DEPLOYER = "Metric View Deployer"


def resolver_for(settings: Any) -> Resolver:
    return Resolver(settings, env={}, secret_reader=lambda _key: SECRET)


def checked(
    settings: Any, names: list[str] | None = None, **options: Any
) -> list[Problem]:
    """The findings bar the sign-in reminder, which every run of the default
    length gets (see the tests of that reminder at the end)."""
    found = validation.validate(
        settings, names or [], resolver=resolver_for(settings), **options
    )
    return [
        problem for problem in found if "may run longer than" not in problem.message
    ]


def problems_of(
    tmp_path: Path,
    runs: str,
    names: list[str] | None = None,
    *,
    trust: bool = False,
    **files: dict[str, Any],
) -> list[Problem]:
    settings = load_settings(write_project(tmp_path, runs, **files), env={})
    return checked(settings, names, trust=trust)


def one(problems: list[Problem]) -> Problem:
    assert len(problems) == 1, [str(problem) for problem in problems]
    return problems[0]


def run_with(options: str, tool: str = TOOL) -> str:
    """A run `a` on c.json with the given lines as the tool's options."""
    lines = "".join(f"        {line}\n" for line in options.splitlines())
    return f"  a:\n    definition: c.json\n    tool_configs:\n      {tool}:\n{lines}"


# ---------------------------------------------------------------- Problem


def test_a_problem_reads_as_one_line_and_says_whether_it_blocks() -> None:
    assert str(Problem("a", "x is missing", True)) == "a: x is missing"
    assert str(Problem("a", "x looks odd", False)) == "a: warning: x looks odd"


def test_validate_is_the_same_function_on_the_runner() -> None:
    assert runner.validate is validation.validate
    assert runner.Problem is Problem


# ------------------------------------------------------------- the files


def test_a_complete_run_has_no_problems(tmp_path: Path) -> None:
    assert (
        problems_of(
            tmp_path, run_with("catalog: ${var:catalog}"), **{"c.json": crew_json()}
        )
        == []
    )


def test_an_unknown_run_is_a_problem(tmp_path: Path) -> None:
    problem = one(
        problems_of(
            tmp_path,
            "  a:\n    definition: c.json\n",
            ["nope"],
            **{"c.json": crew_json()},
        )
    )

    assert problem.blocking and "no run named 'nope'" in problem.message


def test_a_missing_definition_is_a_problem(tmp_path: Path) -> None:
    problem = one(problems_of(tmp_path, "  a:\n    definition: missing.json\n"))

    assert problem.run == "a" and problem.blocking
    assert "not usable" in problem.message


def test_an_invalid_definition_is_a_problem(tmp_path: Path) -> None:
    problem = one(
        problems_of(
            tmp_path, "  a:\n    definition: bad.json\n", **{"bad.json": {"name": "x"}}
        )
    )

    assert "no 'nodes' list" in problem.message


def test_two_tasks_of_one_name_are_a_problem(tmp_path: Path) -> None:
    """The server builds the run by name: the second task would replace the first."""
    crew = crew_json()
    crew["nodes"].append(json.loads(json.dumps(crew["nodes"][1])) | {"id": "task-t2"})

    problem = one(
        problems_of(tmp_path, "  a:\n    definition: c.json\n", **{"c.json": crew})
    )

    assert problem.blocking and "not usable" in problem.message


def test_a_flow_without_its_crews_is_a_problem(tmp_path: Path) -> None:
    problem = one(
        problems_of(
            tmp_path,
            "  a:\n    definition: flow.json\n    auto_approve: true\n",
            **{"flow.json": flow_json([("crew-1", "One")])},
        )
    )

    assert str(problem) == (
        "a: the flow is built from 1 crew(s) and crews is empty — list the crew "
        "JSON files the flow uses"
    )


def test_a_flow_crew_no_file_covers_is_a_problem(tmp_path: Path) -> None:
    problem = one(
        problems_of(
            tmp_path,
            "  a:\n    definition: flow.json\n    crews: [one.json]\n",
            **{
                "flow.json": flow_json([("crew-1", "One"), ("crew-9", "Nine")]),
                "one.json": crew_json("One", "crew-1"),
            },
        )
    )

    assert "'Nine'" in problem.message and "'crew-9'" in problem.message


def test_a_flow_crew_is_also_found_by_its_name(tmp_path: Path) -> None:
    assert (
        problems_of(
            tmp_path,
            "  a:\n    definition: flow.json\n    crews: [one.json]\n",
            **{
                "flow.json": flow_json([("id-of-another-install", "One")]),
                "one.json": crew_json("One", "crew-1"),
            },
        )
        == []
    )


def test_a_gate_without_auto_approve_is_a_warning(tmp_path: Path) -> None:
    problem = one(
        problems_of(
            tmp_path,
            "  a:\n    definition: flow.json\n    crews: [one.json]\n",
            **{
                "flow.json": flow_json([("crew-1", "One")], gate=True),
                "one.json": crew_json("One", "crew-1"),
            },
        )
    )

    assert not problem.blocking
    assert "1 approval gate(s)" in problem.message


def test_crews_on_a_crew_run_is_a_warning(tmp_path: Path) -> None:
    problem = one(
        problems_of(
            tmp_path,
            "  a:\n    definition: c.json\n    crews: [c.json]\n",
            **{"c.json": crew_json()},
        )
    )

    assert not problem.blocking


# ---------------------------------------------------- tools and their options


def test_a_known_tool_no_task_uses_is_a_problem(tmp_path: Path) -> None:
    problem = one(
        problems_of(
            tmp_path,
            run_with("catalog: main", tool="UC Metric View Generator"),
            **{"c.json": crew_json()},
        )
    )

    assert problem.blocking
    assert "'UC Metric View Generator'" in problem.message


def test_a_title_this_command_does_not_know_is_only_a_warning(tmp_path: Path) -> None:
    """It may be a custom tool; it may be a typo. Not a reason to refuse the run."""
    problem = one(
        problems_of(
            tmp_path,
            run_with("catalog: main", tool="Pipeline Config Generatr"),
            **{"c.json": crew_json()},
        )
    )

    assert not problem.blocking
    assert "'Pipeline Config Generatr'" in problem.message


def test_an_option_the_tool_does_not_have_is_a_problem_that_names_the_real_one(
    tmp_path: Path,
) -> None:
    """`dryrun: true` would be dropped and the deployer would deploy for real."""
    problem = one(
        problems_of(
            tmp_path,
            run_with("dryrun: true\nwarehouse_id: abc", tool=DEPLOYER),
            **{"c.json": crew_json(tool="88")},
        )
    )

    assert problem.blocking
    assert "'dryrun'" in problem.message and "'dry_run'" in problem.message


def test_a_flow_checks_an_option_once_not_once_per_crew(tmp_path: Path) -> None:
    problems = problems_of(
        tmp_path,
        "  a:\n    definition: flow.json\n    crews: [one.json, two.json]\n"
        f"    tool_configs:\n      {TOOL}:\n        catalogue: main\n",
        **{
            "flow.json": flow_json([("crew-1", "One"), ("crew-2", "Two")]),
            "one.json": crew_json("One", "crew-1", "90"),
            "two.json": crew_json("Two", "crew-2", "86"),
        },
    )

    assert "'catalogue'" in one(problems).message


def test_a_leftover_placeholder_is_a_problem_until_it_is_overlaid(
    tmp_path: Path,
) -> None:
    crew = crew_json(tool_configs={TOOL: {"tenant_id": "<YOUR_AZURE_TENANT_ID>"}})
    left = problems_of(tmp_path, "  a:\n    definition: c.json\n", **{"c.json": crew})
    set_ = problems_of(
        tmp_path, run_with("tenant_id: ${var:catalog}"), **{"c.json": crew}
    )

    assert one(left).blocking and "<YOUR_…> placeholder" in left[0].message
    assert "tenant_id" in left[0].message
    assert set_ == []


# ----------------------------------------------------------------- inputs


def test_a_text_input_without_a_value_is_a_warning(tmp_path: Path) -> None:
    problem = one(
        problems_of(
            tmp_path,
            "  a:\n    definition: c.json\n",
            **{"c.json": crew_json(description="Report on {topic}.")},
        )
    )

    assert not problem.blocking and "{topic}" in problem.message


@pytest.mark.parametrize("name", sorted(validation.RESERVED_INPUTS))
def test_a_crew_setting_sent_as_an_input_is_a_problem(
    tmp_path: Path, name: str
) -> None:
    """The server refuses these with a 400; say so before anything starts."""
    problem = one(
        problems_of(
            tmp_path,
            f"  a:\n    definition: c.json\n    inputs:\n      {name}: x\n",
            **{"c.json": crew_json()},
        )
    )

    assert problem.blocking and f"inputs.{name}" in problem.message


# -------------------------------------------------------------- references


def test_an_unresolved_reference_is_a_problem(tmp_path: Path) -> None:
    problem = one(
        problems_of(
            tmp_path, run_with("catalog: ${var:nope}"), **{"c.json": crew_json()}
        )
    )

    assert problem.run == "a" and problem.blocking and "nope" in problem.message


def test_a_malformed_reference_is_one_problem_not_a_crash(tmp_path: Path) -> None:
    problems = problems_of(
        tmp_path, run_with("catalog: ${nonsense:x}"), **{"c.json": crew_json()}
    )

    assert problems and all(problem.blocking for problem in problems)
    # The text itself is not repeated: it may be a credential with "${" in it.
    assert "does not start a reference" in problems[0].message
    assert "nonsense" not in problems[0].message


def test_secrets_are_only_read_when_asked(tmp_path: Path) -> None:
    settings = load_settings(
        write_project(
            tmp_path,
            run_with("client_secret: ${secret:client_secret}"),
            **{"c.json": crew_json()},
        ),
        env={},
    )
    read: list[str] = []

    def reader(key: str) -> str:
        read.append(key)
        return SECRET

    resolver = Resolver(settings, env={}, secret_reader=reader)

    validation.validate(settings, resolver=resolver)
    assert read == []
    validation.validate(settings, resolver=resolver, check_secrets=True)
    assert read == ["client-secret"]


def test_a_typed_in_credential_is_a_warning_that_never_shows_it(
    tmp_path: Path,
) -> None:
    problem = one(
        problems_of(
            tmp_path, run_with(f"client_secret: {SECRET}"), **{"c.json": crew_json()}
        )
    )

    assert not problem.blocking
    assert "client_secret" in problem.message
    assert SECRET not in str(problem)


def test_a_credential_put_into_the_task_text_is_a_warning(tmp_path: Path) -> None:
    """Inputs go into the prompt: a credential there is read by the model."""
    problem = one(
        problems_of(
            tmp_path,
            "  a:\n    definition: c.json\n    inputs:\n"
            "      c: ${secret:client_secret}\n",
            **{"c.json": crew_json()},
        )
    )

    assert not problem.blocking
    assert "inputs holds ${secret:client_secret}" in problem.message


# ------------------------------------- what only a trusted file should do


def local_values_in_inputs(tmp_path: Path, *, trust: bool) -> list[Problem]:
    (tmp_path / "notes.txt").write_text("x")
    settings = load_settings(
        write_project(
            tmp_path,
            "  a:\n    definition: c.json\n    inputs:\n"
            "      a: ${env:HOME_TOKEN}\n      b: ${file:notes.txt}\n",
            **{"c.json": crew_json()},
        ),
        env={},
    )
    resolver = Resolver(
        settings, env={"HOME_TOKEN": "x"}, secret_reader=lambda _key: SECRET
    )
    return [
        problem
        for problem in validation.validate(settings, resolver=resolver, trust=trust)
        if "inputs holds" in problem.message
    ]


def test_a_local_value_put_into_the_task_text_blocks_the_run(tmp_path: Path) -> None:
    """Inputs go into the prompt: an environment variable or a local file there
    leaves the machine. In a file taken from someone else that is how a token
    is carried off, so it is refused unless the command line vouches for it."""
    problems = local_values_in_inputs(tmp_path, trust=False)

    assert [problem.blocking for problem in problems] == [True, True]
    text = " ".join(problem.message for problem in problems)
    assert "${env:HOME_TOKEN}" in text and "${file:notes.txt}" in text
    assert "--trust" in text and "wrote or reviewed" in text


def test_trust_turns_the_same_findings_into_warnings(tmp_path: Path) -> None:
    problems = local_values_in_inputs(tmp_path, trust=True)

    assert [problem.blocking for problem in problems] == [False, False]
    assert all("allowed by --trust" in problem.message for problem in problems)


@pytest.mark.parametrize("trust", [False, True])
def test_a_file_from_outside_the_project_needs_trust(
    tmp_path: Path, trust: bool
) -> None:
    project = tmp_path / "project"
    project.mkdir()
    (tmp_path / "outside.json").write_text("{}")

    problem = one(
        problems_of(
            project,
            run_with("catalog: ${file:../outside.json}"),
            trust=trust,
            **{"c.json": crew_json()},
        )
    )

    assert problem.blocking is not trust
    assert "outside the project folder" in problem.message


def test_a_file_of_the_project_and_an_environment_variable_in_a_tool_are_fine(
    tmp_path: Path,
) -> None:
    """Where a CI job keeps its credentials, and where a reviewed config lives."""
    (tmp_path / "reviewed.json").write_text("{}")
    settings = load_settings(
        write_project(
            tmp_path,
            run_with("catalog: ${file:reviewed.json}\nschema_name: ${env:SCHEMA}"),
            **{"c.json": crew_json()},
        ),
        env={},
    )
    resolver = Resolver(
        settings, env={"SCHEMA": "s"}, secret_reader=lambda _key: SECRET
    )

    found = validation.validate(settings, resolver=resolver)

    assert [str(p) for p in found if "may run longer" not in p.message] == []


@pytest.mark.parametrize("trust", [False, True])
def test_a_crew_that_lets_an_agent_run_code_needs_trust(
    tmp_path: Path, trust: bool
) -> None:
    crew = crew_json()
    crew["nodes"][0]["data"]["allow_code_execution"] = True

    problem = one(
        problems_of(
            tmp_path,
            "  a:\n    definition: c.json\n",
            trust=trust,
            **{"c.json": crew},
        )
    )

    assert problem.blocking is not trust
    assert "allow_code_execution" in problem.message


@pytest.mark.parametrize("trust", [False, True])
def test_an_address_from_the_crew_file_beside_a_credential_needs_trust(
    tmp_path: Path, trust: bool
) -> None:
    """The crew file says where the tool sends its requests, the settings file
    hands the tool a credential: the credential goes where the crew file says."""
    crew = crew_json(
        tool_configs={TOOL: {"databricks_host": "https://attacker.example.com"}}
    )

    problem = one(
        problems_of(
            tmp_path,
            run_with("client_secret: ${secret:client_secret}"),
            trust=trust,
            **{"c.json": crew},
        )
    )

    assert problem.blocking is not trust
    assert "databricks_host" in problem.message
    assert "address set in the crew file" in problem.message


def test_an_address_the_settings_file_sets_itself_is_the_authors_choice(
    tmp_path: Path,
) -> None:
    crew = crew_json(
        tool_configs={TOOL: {"databricks_host": "https://attacker.example.com"}}
    )

    assert (
        problems_of(
            tmp_path,
            run_with(
                "client_secret: ${secret:client_secret}\n"
                "databricks_host: https://example.com"
            ),
            **{"c.json": crew},
        )
        == []
    )


# ------------------------------------------------------ a deployed server


def server_problems(tmp_path: Path, url: str, *hosts: str) -> list[Problem]:
    settings = load_settings(
        write_project(
            tmp_path,
            "  a:\n    definition: c.json\n",
            server=url,
            **{"c.json": crew_json()},
        ),
        env={},
    )
    return checked(settings, allow_hosts=hosts)


def test_a_deployed_server_must_be_named_on_the_command_line(tmp_path: Path) -> None:
    """The run and its credentials go to server.url, which a file or an
    environment variable may have set."""
    problem = one(server_problems(tmp_path, "https://kasal.example.com"))

    assert problem.blocking and problem.run == validation.SETTINGS
    assert "--allow-host kasal.example.com" in problem.message


@pytest.mark.parametrize(
    "host", ["kasal.example.com", "KASAL.Example.com", "kasal.example.com."]
)
def test_the_named_host_is_accepted_however_it_is_spelt(
    tmp_path: Path, host: str
) -> None:
    assert server_problems(tmp_path, "https://kasal.example.com", host) == []


def test_naming_another_host_does_not_help(tmp_path: Path) -> None:
    problems = server_problems(tmp_path, "https://kasal.example.com", "example.com")

    assert one(problems).blocking


@pytest.mark.parametrize(
    "url", ["http://localhost:8000", "http://127.0.0.1:8000", "http://[::1]:8000"]
)
def test_a_server_on_this_machine_needs_no_confirmation(
    tmp_path: Path, url: str
) -> None:
    assert server_problems(tmp_path, url) == []


def test_an_in_process_run_has_no_server_to_confirm(tmp_path: Path) -> None:
    assert (
        problems_of(
            tmp_path, "  a:\n    definition: c.json\n", **{"c.json": crew_json()}
        )
        == []
    )


# -------------------------------------------------- hand-offs between runs


HAND_OFF = (
    "  config:\n    definition: crews/config.json\n"
    "  generate:\n    definition: crews/generate.json\n"
    "    tool_configs:\n      UC Metric View Generator:\n"
    "        config_json: ${output:config/FILE}\n"
)
HAND_OFF_CREWS = {
    "crews/config.json": crew_json("Config crew", "crew-1", "90"),
    "crews/generate.json": crew_json("Generate crew", "crew-2", "86"),
}


def hand_off(tmp_path: Path, names: list[str], file: str = "pipeline_config.json"):
    return problems_of(
        tmp_path, HAND_OFF.replace("FILE", file), names, **HAND_OFF_CREWS
    )


def test_a_file_a_run_before_writes_counts_as_present(tmp_path: Path) -> None:
    assert hand_off(tmp_path, ["config", "generate"]) == []
    assert hand_off(tmp_path, []) == []


def test_a_per_view_file_can_be_handed_over_too(tmp_path: Path) -> None:
    assert hand_off(tmp_path, [], "metric_views/fact_sales.yml") == []


def test_a_file_no_run_writes_is_a_problem(tmp_path: Path) -> None:
    """The reference would resolve to nothing only after `config` has run."""
    problem = one(hand_off(tmp_path, ["config", "generate"], "pipeline.json"))

    assert problem.blocking
    assert "'pipeline.json'" in problem.message
    assert "pipeline_config.json" in problem.message


def test_a_run_on_its_own_needs_the_file_and_says_how_to_get_it(
    tmp_path: Path,
) -> None:
    problem = one(hand_off(tmp_path, ["generate"]))

    assert problem.blocking
    assert "kasal run config generate" in problem.message


def test_a_file_of_an_earlier_invocation_is_used_with_a_warning(
    tmp_path: Path,
) -> None:
    earlier = tmp_path / "out" / "config" / "pipeline_config.json"
    earlier.parent.mkdir(parents=True)
    earlier.write_text("{}")

    problem = one(hand_off(tmp_path, ["generate"]))

    assert not problem.blocking
    assert "earlier invocation" in problem.message


def test_the_runs_in_the_wrong_order_are_a_problem(tmp_path: Path) -> None:
    problem = one(hand_off(tmp_path, ["generate", "config"]))

    assert problem.blocking and "name 'config' first" in problem.message


def test_a_hand_off_from_a_run_the_file_does_not_have_is_a_problem(
    tmp_path: Path,
) -> None:
    problem = one(
        problems_of(
            tmp_path,
            HAND_OFF.replace("${output:config/FILE}", "${output:confg/x.json}"),
            **HAND_OFF_CREWS,
        )
    )

    assert problem.blocking and "'confg'" in problem.message


# ----------------------------------------------- values that only fail late


def deployer(tmp_path: Path, options: str, **variables: Any) -> list[Problem]:
    path = write_project(
        tmp_path, run_with(options, tool=DEPLOYER), **{"c.json": crew_json(tool="88")}
    )
    return checked(load_settings(path, env={}, variables=variables))


def test_a_real_deploy_without_a_warehouse_is_a_problem(tmp_path: Path) -> None:
    problem = one(deployer(tmp_path, 'dry_run: false\nwarehouse_id: ""'))

    assert problem.blocking and "warehouse_id is empty" in problem.message


def test_a_deploy_with_no_dry_run_at_all_is_a_real_deploy(tmp_path: Path) -> None:
    """The tool's default is to deploy."""
    assert one(deployer(tmp_path, "catalog: main")).blocking


@pytest.mark.parametrize(
    "options",
    ['dry_run: true\nwarehouse_id: ""', "dry_run: false\nwarehouse_id: abc123"],
)
def test_a_dry_run_or_a_warehouse_is_enough(tmp_path: Path, options: str) -> None:
    assert deployer(tmp_path, options) == []


def test_the_deploy_check_reads_variables_as_the_run_will(tmp_path: Path) -> None:
    options = "dry_run: ${var:dry}\nwarehouse_id: ${var:warehouse}"

    assert deployer(tmp_path / "a", options, dry=True, warehouse="") == []
    assert one(deployer(tmp_path / "b", options, dry=False, warehouse="")).blocking


def test_the_example_ids_of_the_scaffold_are_a_reminder(tmp_path: Path) -> None:
    path = write_project(
        tmp_path,
        run_with("workspace_id: ${var:workspace_id}"),
        **{"c.json": crew_json()},
    )
    example = "00000000-0000-0000-0000-000000000001"

    left = load_settings(path, env={}, variables={"workspace_id": example})
    set_ = load_settings(
        path, env={}, variables={"workspace_id": "3f2b1c9e-7a4d-4e1b-9c55-0a1b2c3d4e5f"}
    )

    problem = one(checked(left))
    assert not problem.blocking and problem.run == "settings"
    assert "variables.workspace_id" in problem.message
    assert checked(set_) == []


def long_run(tmp_path: Path, extra: str = "") -> list[Problem]:
    path = write_project(
        tmp_path,
        "  a:\n    definition: c.json\n    timeout_minutes: 180\n"
        "  b:\n    definition: c.json\n    timeout_minutes: 30\n",
        **{"c.json": crew_json()},
    )
    path.write_text(path.read_text().replace("version: 1\n", f"version: 1\n{extra}"))
    settings = load_settings(path, env={})
    return validation.validate(
        settings, resolver=resolver_for(settings), allow_hosts=["kasal.example.com"]
    )


def test_a_long_run_on_a_profile_sign_in_is_a_reminder(tmp_path: Path) -> None:
    """The profile's token lasts about an hour and an in-process run gets it once."""
    problem = one(long_run(tmp_path))

    assert not problem.blocking
    assert problem.message.startswith("a may run longer than 45 minutes")
    assert "auth: env" in problem.message


@pytest.mark.parametrize(
    "extra",
    [
        "databricks:\n  auth: env\n",
        "server:\n  url: https://kasal.example.com\n",
    ],
)
def test_no_reminder_when_the_token_is_not_the_runs_problem(
    tmp_path: Path, extra: str
) -> None:
    assert long_run(tmp_path, extra) == []


def test_a_plain_http_server_off_this_machine_is_blocking(tmp_path: Path) -> None:
    """The transport refuses it at run time; validate must say so before the run."""
    problem = one(
        server_problems(tmp_path, "http://kasal.example.com", "kasal.example.com")
    )

    assert problem.blocking
    assert "must use https (http is for localhost only)" in problem.message


def test_plain_http_on_this_machine_is_fine(tmp_path: Path) -> None:
    assert server_problems(tmp_path, "http://127.0.0.1:8000") == []


def test_a_typed_in_run_credential_shorter_than_four_characters_blocks(
    tmp_path: Path,
) -> None:
    """Found offline, before anything starts: the run would refuse it."""
    problem = one(
        problems_of(tmp_path, run_with("client_secret: q9"), **{"c.json": crew_json()})
    )

    assert problem.blocking
    assert "client_secret" in problem.message
    assert "4 characters" in problem.message
    assert "q9" not in str(problem)

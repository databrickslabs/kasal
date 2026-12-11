"""References in settings values, and the rule that a secret never leaks."""

import base64
import sys
import types
from pathlib import Path
from typing import Any

import pytest

from kasal.sdk.secrets import (
    Reference,
    ReferenceUse,
    ResolutionError,
    Resolver,
    databricks_secret_reader,
    find_references,
    output_references,
    output_target,
    secret_env_name,
)
from kasal.sdk.settings import Settings, load_settings

SECRET = "s3cr3t-Value-9f8e7d"

BASE = """
version: 1
databricks:
  profile: migration
secrets:
  scope: powerbi
  keys:
    client_secret: client-secret
    tenant-id: tenant-key
variables:
  catalog: main
  dry_run: true
  retries: 3
  joins: [a, b]
  nothing: null
"""


def settings_from(tmp_path: Path, text: str = BASE) -> Settings:
    path = tmp_path / "kasal.yml"
    path.write_text(text, encoding="utf-8")
    return load_settings(path, env={})


class Scope:
    """A stand-in for the secret scope that records what was read."""

    def __init__(self, values: dict[str, Any]) -> None:
        self.values = values
        self.reads: list[str] = []

    def __call__(self, key: str) -> Any:
        self.reads.append(key)
        return self.values[key]


def resolver(tmp_path: Path, *, env=None, scope=None, text: str = BASE) -> Resolver:
    return Resolver(
        settings_from(tmp_path, text),
        env=env if env is not None else {},
        secret_reader=scope,
    )


# -- parsing ---------------------------------------------------------------


def test_find_references_walks_values_in_order_and_reports_each_once():
    value = {
        "${var:ignored_key}": "x",
        "a": "${var:catalog}.${var:schema}",
        "b": ["${secret:client_secret}", {"c": "pre ${env:HOME} post"}],
        "d": ("${file:out/config.json}", "${var:catalog}"),
        "e": 5,
        "f": None,
    }

    assert find_references(value) == [
        Reference("var", "catalog"),
        Reference("var", "schema"),
        Reference("secret", "client_secret"),
        Reference("env", "HOME"),
        Reference("file", "out/config.json"),
    ]


def test_reference_prints_as_written():
    assert str(Reference("secret", "client_secret")) == "${secret:client_secret}"


def test_reference_names_are_trimmed():
    assert find_references("${ var : catalog }") == [Reference("var", "catalog")]


@pytest.mark.parametrize(
    "text",
    [
        "${var:catalog",
        "prefix ${secret:x",
        "${catalog}",
        "${vars:catalog}",
        "${var:}",
        "${:name}",
        "${}",
    ],
)
def test_malformed_references_are_errors(text):
    with pytest.raises(ResolutionError):
        find_references(text)


@pytest.mark.parametrize(
    "typed_in",
    [
        "hunter2${trailing",
        "pa55${word:with-colon}tail",
        "${hunter2}",
        "${hunter2:}",
        "prefix-${Zx9!:Qw3#}",
    ],
)
def test_a_malformed_reference_is_never_quoted_back(tmp_path, typed_in):
    """A stray `${` is most often inside a credential that was typed in."""
    with pytest.raises(ResolutionError) as raised:
        find_references({"client_secret": typed_in})
    message = str(raised.value)

    for fragment in ("hunter2", "pa55", "word", "with-colon", "Zx9", "Qw3", "trailing"):
        assert fragment not in message
    assert "$${" in message  # says how to write a literal
    assert all(
        fragment not in problem
        for problem in resolver(tmp_path).missing({"client_secret": typed_in})
        for fragment in ("hunter2", "pa55", "Zx9", "Qw3")
    )


def test_plain_text_and_escapes_hold_no_references():
    assert find_references(["plain", "$5", "a } b", "$${var:catalog}", ""]) == []


@pytest.mark.parametrize(
    ("name", "expected"),
    [
        ("client_secret", "KASAL_SECRET_CLIENT_SECRET"),
        ("tenant-id", "KASAL_SECRET_TENANT_ID"),
        ("a.b c", "KASAL_SECRET_A_B_C"),
    ],
)
def test_secret_env_name(name, expected):
    assert secret_env_name(name) == expected


# -- resolving -------------------------------------------------------------


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("${var:catalog}", "main"),
        ("${var:dry_run}", True),
        ("${var:retries}", 3),
        ("${var:joins}", ["a", "b"]),
        ("${var:nothing}", None),
        ("${var:catalog}.sales", "main.sales"),
        ("retry ${var:retries}x, dry=${var:dry_run}", "retry 3x, dry=True"),
        ("${var:catalog}${var:catalog}", "mainmain"),
        ("$${var:catalog}", "${var:catalog}"),
        ("cost: $${amount} in ${var:catalog}", "cost: ${amount} in main"),
        ("plain", "plain"),
        ("", ""),
        (7, 7),
        (None, None),
        (False, False),
    ],
)
def test_resolve_values(tmp_path, value, expected):
    assert resolver(tmp_path).resolve(value) == expected


def test_resolve_walks_dicts_and_lists_and_leaves_keys_and_input_alone(tmp_path):
    value = {
        "${var:catalog}": "${var:catalog}",
        "nested": {"list": ["${var:retries}", ("${env:REGION}",)]},
    }
    resolved = resolver(tmp_path, env={"REGION": "eu"}).resolve(value)

    assert resolved == {
        "${var:catalog}": "main",
        "nested": {"list": [3, ["eu"]]},
    }
    assert value["nested"]["list"][0] == "${var:retries}"


def test_env_reference_reads_the_given_environment(tmp_path):
    assert resolver(tmp_path, env={"REGION": ""}).resolve("${env:REGION}") == ""
    with pytest.raises(ResolutionError, match="environment variable REGION is not set"):
        resolver(tmp_path).resolve("${env:REGION}")


def test_process_environment_is_the_default(tmp_path, monkeypatch):
    monkeypatch.setenv("KASAL_TEST_REGION", "eu")

    assert Resolver(settings_from(tmp_path)).resolve("${env:KASAL_TEST_REGION}") == "eu"


def test_unknown_variable_is_an_error(tmp_path):
    with pytest.raises(ResolutionError, match="no variable 'schema' is defined"):
        resolver(tmp_path).resolve("${var:schema}")


def test_file_reference_is_relative_to_the_settings_file(tmp_path):
    (tmp_path / "out").mkdir()
    (tmp_path / "out" / "config.json").write_text('{"a": [1, 2]}\n', encoding="utf-8")
    absolute = tmp_path / "abs.txt"
    absolute.write_text("grüß", encoding="utf-8")
    subject = resolver(tmp_path)

    # The whole value is one file reference: the JSON text stays a string.
    assert subject.resolve("${file:out/config.json}") == '{"a": [1, 2]}\n'
    assert subject.resolve(f"${{file:{absolute}}}") == "grüß"
    assert subject.resolve("[${file:abs.txt}]") == "[grüß]"


def test_file_reference_errors(tmp_path):
    (tmp_path / "folder").mkdir()
    (tmp_path / "binary.bin").write_bytes(b"\xff\xfe\x00")
    subject = resolver(tmp_path)

    with pytest.raises(ResolutionError, match="is not a file"):
        subject.resolve("${file:absent.json}")
    with pytest.raises(ResolutionError, match="is not a file"):
        subject.resolve("${file:folder}")
    with pytest.raises(ResolutionError, match=r"cannot be read \(UnicodeDecodeError\)"):
        subject.resolve("${file:binary.bin}")


# -- secrets ---------------------------------------------------------------


def test_secret_comes_from_the_scope_and_is_read_once(tmp_path):
    scope = Scope({"client-secret": SECRET})
    subject = resolver(tmp_path, scope=scope)

    assert subject.resolve("${secret:client_secret}") == SECRET
    assert subject.resolve({"a": "Bearer ${secret:client_secret}"}) == {
        "a": f"Bearer {SECRET}"
    }
    assert scope.reads == ["client-secret"]


def test_environment_wins_over_the_scope(tmp_path):
    scope = Scope({"client-secret": "from-scope", "tenant-key": "tenant-id-value"})
    subject = resolver(
        tmp_path,
        env={"KASAL_SECRET_CLIENT_SECRET": SECRET, "KASAL_SECRET_TENANT_ID": ""},
        scope=scope,
    )

    assert subject.resolve("${secret:client_secret}") == SECRET
    # An empty override is no override.
    assert subject.resolve("${secret:tenant-id}") == "tenant-id-value"
    assert scope.reads == ["tenant-key"]


def test_environment_secret_needs_no_entry_in_keys(tmp_path):
    subject = resolver(tmp_path, env={"KASAL_SECRET_LLM_TOKEN": SECRET})

    assert subject.resolve("${secret:llm_token}") == SECRET


def test_secret_absent_from_both_names_the_secret(tmp_path):
    with pytest.raises(ResolutionError) as raised:
        resolver(tmp_path, scope=Scope({})).resolve("${secret:llm_token}")

    message = str(raised.value)
    assert "'llm_token' is not listed under secrets.keys" in message
    assert "KASAL_SECRET_LLM_TOKEN is not set" in message


def test_secret_without_a_scope_is_an_error(tmp_path):
    text = "version: 1\nsecrets:\n  keys:\n    client_secret: client-secret\n"
    with pytest.raises(ResolutionError, match="secrets.scope is empty"):
        resolver(tmp_path, text=text).resolve("${secret:client_secret}")


def test_given_reader_works_without_a_scope(tmp_path):
    text = "version: 1\nsecrets:\n  keys:\n    client_secret: client-secret\n"
    subject = resolver(tmp_path, text=text, scope=Scope({"client-secret": SECRET}))

    assert subject.resolve("${secret:client_secret}") == SECRET


@pytest.mark.parametrize("empty", ["", None, 5])
def test_empty_or_non_text_secret_is_an_error(tmp_path, empty):
    with pytest.raises(ResolutionError, match="key 'client-secret' is empty"):
        resolver(tmp_path, scope=Scope({"client-secret": empty})).resolve(
            "${secret:client_secret}"
        )


def test_reader_failure_names_key_and_exception_type_only(tmp_path):
    def failing(key: str) -> str:
        raise RuntimeError(f"backend said: {SECRET}")

    with pytest.raises(ResolutionError) as raised:
        resolver(tmp_path, scope=failing).resolve("${secret:client_secret}")

    message = str(raised.value)
    assert "key 'client-secret' cannot be read (RuntimeError)" in message
    assert SECRET not in message
    assert raised.value.__cause__ is None
    assert raised.value.__suppress_context__ is True


def test_reader_resolution_error_passes_through(tmp_path):
    def failing(key: str) -> str:
        raise ResolutionError("scope is gone")

    with pytest.raises(ResolutionError, match="scope is gone"):
        resolver(tmp_path, scope=failing).resolve("${secret:client_secret}")


def test_secret_value_is_never_in_repr_or_errors(tmp_path):
    scope = Scope({"client-secret": SECRET})
    subject = resolver(tmp_path, scope=scope)
    subject.resolve("${secret:client_secret}")

    assert SECRET not in repr(subject)
    assert SECRET not in str(subject)
    assert repr(subject).startswith("Resolver(")
    # A later failure in the same value must not quote what was already resolved.
    with pytest.raises(ResolutionError) as raised:
        subject.resolve("${secret:client_secret} ${var:absent}")
    assert SECRET not in str(raised.value)
    with pytest.raises(ResolutionError) as raised:
        subject.resolve({"a": "${secret:client_secret}", "b": "${env:ABSENT}"})
    assert SECRET not in str(raised.value)
    assert SECRET not in "".join(subject.missing("${secret:client_secret}${var:x}"))


def test_default_reader_is_built_from_profile_and_scope(tmp_path, monkeypatch):
    built: list[tuple[str, str]] = []

    def factory(profile: str, scope: str):
        built.append((profile, scope))
        return Scope({"client-secret": SECRET, "tenant-key": "tenant"})

    monkeypatch.setattr("kasal.sdk.secrets.databricks_secret_reader", factory)
    subject = Resolver(settings_from(tmp_path), env={})

    assert subject.resolve("${secret:client_secret}") == SECRET
    assert subject.resolve("${secret:tenant-id}") == "tenant"
    assert built == [("migration", "powerbi")]


# -- missing ---------------------------------------------------------------


def test_missing_is_empty_when_everything_resolves(tmp_path):
    scope = Scope({})
    subject = resolver(tmp_path, env={"REGION": "eu"}, scope=scope)
    value = {
        "catalog": "${var:catalog}",
        "secret": "${secret:client_secret}",
        "region": "${env:REGION}",
        "plain": 5,
    }

    assert subject.missing(value) == []
    assert scope.reads == []


def test_missing_lists_every_problem_once_without_reading_secrets(tmp_path):
    scope = Scope({})
    subject = resolver(tmp_path, scope=scope)
    value = {
        "a": "${var:schema}",
        "b": ["${var:schema}", "${env:REGION}", "${file:absent.json}"],
        "c": "${secret:llm_token}",
        "d": "${secret:client_secret}",
        "e": "${broken",
        "f": "${broken",
    }

    problems = subject.missing(value)

    assert len(problems) == 5
    assert any("no variable 'schema'" in p for p in problems)
    assert any("REGION is not set" in p for p in problems)
    assert any("absent.json is not a file" in p for p in problems)
    assert any("'llm_token' is not listed" in p for p in problems)
    assert any("does not start a reference" in p for p in problems)
    assert scope.reads == []


def test_missing_accepts_a_secret_given_by_the_environment(tmp_path):
    scope = Scope({})
    subject = resolver(tmp_path, env={"KASAL_SECRET_LLM_TOKEN": SECRET}, scope=scope)

    assert subject.missing("${secret:llm_token}") == []
    assert subject.missing("${secret:llm_token}", check_secrets=True) == []
    assert scope.reads == []


def test_missing_reports_a_secret_without_scope(tmp_path):
    text = "version: 1\nsecrets:\n  keys:\n    client_secret: client-secret\n"

    problems = resolver(tmp_path, text=text).missing("${secret:client_secret}")

    assert problems == [
        "${secret:client_secret}: secrets.scope is empty and "
        "KASAL_SECRET_CLIENT_SECRET is not set"
    ]


def test_missing_with_check_secrets_reads_the_scope(tmp_path):
    scope = Scope({"client-secret": SECRET})
    subject = resolver(tmp_path, scope=scope)

    assert subject.missing("${secret:client_secret}", check_secrets=True) == []
    assert scope.reads == ["client-secret"]

    problems = subject.missing("${secret:tenant-id}", check_secrets=True)
    assert problems == [
        "${secret:tenant-id}: key 'tenant-key' cannot be read (KeyError)"
    ]


# -- the Databricks reader -------------------------------------------------


class FakeSecrets:
    def __init__(self, values: dict[str, Any], calls: list[tuple[str, str]]) -> None:
        self.values = values
        self.calls = calls

    def get_secret(self, scope: str, key: str):
        self.calls.append((scope, key))
        value = self.values[key]
        if isinstance(value, Exception):
            raise value
        return types.SimpleNamespace(value=value)


@pytest.fixture
def workspace(monkeypatch):
    """Replace ``databricks.sdk.WorkspaceClient`` with a recording fake."""
    state = types.SimpleNamespace(profiles=[], calls=[], values={}, fail=None)

    class WorkspaceClient:
        def __init__(self, profile=None):
            if state.fail is not None:
                raise state.fail
            state.profiles.append(profile)
            self.secrets = FakeSecrets(state.values, state.calls)

    module = types.ModuleType("databricks.sdk")
    module.WorkspaceClient = WorkspaceClient
    package = types.ModuleType("databricks")
    package.sdk = module
    monkeypatch.setitem(sys.modules, "databricks", package)
    monkeypatch.setitem(sys.modules, "databricks.sdk", module)
    return state


def encoded(text: str) -> str:
    return base64.b64encode(text.encode()).decode()


def test_databricks_reader_decodes_strips_and_reuses_one_client(workspace):
    workspace.values = {
        "client-secret": encoded(SECRET + "\n"),
        "other": encoded(" x "),
    }

    read = databricks_secret_reader("migration", "powerbi")
    assert workspace.profiles == []  # nothing is created until a secret is read

    assert read("client-secret") == SECRET
    assert read("other") == "x"
    assert workspace.profiles == ["migration"]
    assert workspace.calls == [("powerbi", "client-secret"), ("powerbi", "other")]


def test_databricks_reader_uses_the_default_profile_when_none_is_named(workspace):
    workspace.values = {"k": encoded("v")}

    assert databricks_secret_reader("", "powerbi")("k") == "v"
    assert workspace.profiles == [None]


def test_databricks_reader_failure_names_scope_key_and_type_only(workspace):
    workspace.values = {"client-secret": PermissionError(f"denied for {SECRET}")}

    with pytest.raises(ResolutionError) as raised:
        databricks_secret_reader("migration", "powerbi")("client-secret")

    message = str(raised.value)
    assert message == (
        "cannot read key 'client-secret' of secret scope 'powerbi' with profile "
        "'migration' (PermissionError)"
    )
    assert SECRET not in message
    assert raised.value.__cause__ is None


def test_databricks_reader_reports_a_failed_sign_in(workspace):
    workspace.fail = ValueError("no such profile")

    with pytest.raises(ResolutionError, match=r"\(ValueError\)"):
        databricks_secret_reader("absent", "powerbi")("client-secret")


@pytest.mark.parametrize(
    "value", ["not base64 !!", base64.b64encode(b"\xff\xfe").decode()]
)
def test_databricks_reader_rejects_unreadable_values(workspace, value):
    workspace.values = {"client-secret": value}

    with pytest.raises(ResolutionError) as raised:
        databricks_secret_reader("migration", "powerbi")("client-secret")

    assert "is not readable text" in str(raised.value)
    assert value not in str(raised.value)


def test_databricks_reader_returns_empty_for_an_empty_secret(workspace, tmp_path):
    workspace.values = {"client-secret": None}

    assert databricks_secret_reader("migration", "powerbi")("client-secret") == ""
    # ... which the resolver then refuses, naming the key.
    with pytest.raises(ResolutionError, match="key 'client-secret' is empty"):
        Resolver(settings_from(tmp_path), env={}).resolve("${secret:client_secret}")


def test_databricks_reader_without_a_profile_names_none(workspace):
    """`auth: env`: the SDK's own credential chain, e.g. a service principal in CI."""
    workspace.values = {"k": encoded("v"), "bad": PermissionError("denied")}

    read = databricks_secret_reader(None, "powerbi")

    assert read("k") == "v"
    assert workspace.profiles == [None]
    with pytest.raises(ResolutionError) as raised:
        read("bad")
    assert "with the environment's credentials (PermissionError)" in str(raised.value)
    assert "profile" not in str(raised.value)


AUTH_ENV = BASE.replace("  profile: migration\n", "  profile: migration\n  auth: env\n")


def test_auth_env_reads_the_scope_without_naming_the_profile(tmp_path, workspace):
    workspace.values = {"client-secret": encoded(SECRET)}
    subject = Resolver(settings_from(tmp_path, AUTH_ENV), env={})

    assert subject.resolve("${secret:client_secret}") == SECRET
    assert workspace.profiles == [None]


def test_auth_profile_reads_the_scope_with_the_profile(tmp_path, workspace):
    workspace.values = {"client-secret": encoded(SECRET)}
    subject = Resolver(settings_from(tmp_path), env={})

    assert subject.resolve("${secret:client_secret}") == SECRET
    assert workspace.profiles == ["migration"]


# -- ${output:RUN/FILE} ----------------------------------------------------


def written(folder: Path, relative: str, text: str) -> Path:
    path = folder / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return path


def test_output_reference_reads_from_the_settings_output_folder(tmp_path):
    written(tmp_path, "out/config/pipeline_config.json", '{"a": 1}\n')
    written(tmp_path, "out/generate/metric_views/sales.yml", "version: 1.1\n")
    subject = resolver(tmp_path)

    assert subject.output_dir == tmp_path / "out"
    # One whole reference: the JSON text stays a string.
    assert subject.resolve("${output:config/pipeline_config.json}") == '{"a": 1}\n'
    assert (
        subject.resolve("${output: generate / metric_views/sales.yml }")
        == "version: 1.1\n"
    )
    assert subject.resolve("x=${output:config/pipeline_config.json}") == 'x={"a": 1}\n'


def test_output_reference_follows_a_changed_output_folder(tmp_path):
    """`kasal run --out build` must read the hand-off from `build`, not `out`."""
    written(tmp_path, "out/config/pipeline_config.json", "stale")
    written(tmp_path, "build/config/pipeline_config.json", "fresh")
    subject = Resolver(settings_from(tmp_path), env={}, output_dir=tmp_path / "build")
    reference = Reference("output", "config/pipeline_config.json")

    assert subject.output_dir == tmp_path / "build"
    assert subject.output_path(reference) == (
        tmp_path / "build" / "config" / "pipeline_config.json"
    )
    assert subject.resolve(str(reference)) == "fresh"


@pytest.mark.parametrize(
    ("name", "expected"),
    [
        ("config/pipeline_config.json", ("config", "pipeline_config.json")),
        (" config / metric_views/sales.yml ", ("config", "metric_views/sales.yml")),
        ("run-2.a/result.json", ("run-2.a", "result.json")),
    ],
)
def test_output_target_splits_run_and_file(name, expected):
    assert output_target(Reference("output", name.strip())) == expected


@pytest.mark.parametrize(
    "name",
    [
        "config",
        "config/",
        "/pipeline_config.json",
        "../config/pipeline_config.json",
        "config/../../secrets.txt",
        "config//etc/passwd",
        "con fig/x.json",
        ".hidden/x.json",
        "config/a\\b.json",
    ],
)
def test_output_reference_cannot_leave_its_run_folder(tmp_path, name):
    reference = Reference("output", name)

    with pytest.raises(ResolutionError, match=r"write \$\{output:RUN/FILE\}"):
        output_target(reference)
    with pytest.raises(ResolutionError):
        resolver(tmp_path).resolve(str(reference))
    with pytest.raises(ResolutionError):
        resolver(tmp_path).output_path(reference)


def test_output_target_is_only_for_output_references():
    with pytest.raises(ResolutionError, match="is not an"):
        output_target(Reference("file", "config/x.json"))


def test_output_references_lists_run_and_file_without_reading(tmp_path):
    value = {
        "config_json": "${output:config/pipeline_config.json}",
        "other": ["${var:catalog}", "${output:generate/metric_views.json}"],
        "again": "${output:config/pipeline_config.json}",
    }

    assert output_references(value) == [
        (
            Reference("output", "config/pipeline_config.json"),
            "config",
            "pipeline_config.json",
        ),
        (
            Reference("output", "generate/metric_views.json"),
            "generate",
            "metric_views.json",
        ),
    ]
    assert output_references({"a": "${file:x}", "b": 3}) == []
    with pytest.raises(ResolutionError):
        output_references("${output:../x}")


def test_missing_checks_the_output_file_unless_told_not_to(tmp_path):
    subject = resolver(tmp_path)
    value = {"config_json": "${output:config/pipeline_config.json}"}

    problems = subject.missing(value)
    assert len(problems) == 1
    assert "pipeline_config.json is not a file" in problems[0]
    # Before a run starts, the file of an earlier run of the same invocation
    # is not there yet: the caller judges it by run and file name.
    assert subject.missing(value, outputs=False) == []
    # The form is still checked.
    assert len(subject.missing("${output:../x}", outputs=False)) == 1

    written(tmp_path, "out/config/pipeline_config.json", "{}")
    assert subject.missing(value) == []


def test_output_reference_errors_name_the_file(tmp_path):
    (tmp_path / "out" / "config" / "metric_views").mkdir(parents=True)
    (tmp_path / "out" / "config" / "bad.json").write_bytes(b"\xff\xfe")
    subject = resolver(tmp_path)

    # A folder is not a file, and "." steps are simply dropped.
    with pytest.raises(ResolutionError, match="metric_views is not a file"):
        subject.resolve("${output:config/./metric_views}")
    with pytest.raises(ResolutionError, match=r"cannot be read \(UnicodeDecodeError\)"):
        subject.resolve("${output:config/bad.json}")


# -- what a caller must keep out of its output -----------------------------


def test_sensitive_values_are_what_came_from_secrets_and_the_environment(tmp_path):
    (tmp_path / "note.txt").write_text("from-a-file", encoding="utf-8")
    scope = Scope({"client-secret": SECRET, "tenant-key": "tenant-value"})
    subject = resolver(
        tmp_path,
        env={"REGION": "eu-west", "EMPTY": "", "KASAL_SECRET_LLM": "from-env-secret"},
        scope=scope,
    )

    assert subject.sensitive_values() == frozenset()

    subject.resolve(
        {
            "a": "${secret:client_secret}",
            "b": "id-${env:REGION}",
            "c": "${var:catalog}",
            "d": "${file:note.txt}",
            "e": "${env:EMPTY}",
            "f": "${secret:llm}",
        }
    )

    assert subject.sensitive_values() == {SECRET, "eu-west", "from-env-secret"}
    # A cached secret is still reported by a resolver that reads it again.
    subject.resolve("${secret:client_secret}")
    assert scope.reads == ["client-secret"]
    assert isinstance(subject.sensitive_values(), frozenset)
    assert SECRET not in repr(subject)


def test_env_and_file_references_say_which_reach_outside(tmp_path):
    project = tmp_path / "project"
    project.mkdir()
    (project / "kasal.yml").write_text(BASE, encoding="utf-8")
    outside = tmp_path / "elsewhere.txt"
    outside.write_text("private", encoding="utf-8")
    (project / "link.txt").symlink_to(outside)
    subject = Resolver(load_settings(project / "kasal.yml", env={}), env={})
    value = {
        "topic": "${env:HOME}",
        "inside": "${file:data/notes.txt}",
        "up": "${file:../elsewhere.txt}",
        "absolute": f"${{file:{outside}}}",
        "home": "${file:~/.databrickscfg}",
        "link": "${file:link.txt}",
        "other": ["${var:catalog}", "${secret:client_secret}", "${output:a/b}"],
        "again": "${env:HOME}",
    }

    uses = subject.env_and_file_references(value)

    assert [(str(use.reference), use.outside) for use in uses] == [
        ("${env:HOME}", False),
        ("${file:data/notes.txt}", False),
        ("${file:../elsewhere.txt}", True),
        (f"${{file:{outside}}}", True),
        ("${file:~/.databrickscfg}", True),
        ("${file:link.txt}", True),  # a link is judged by where it leads
    ]
    assert all(isinstance(use, ReferenceUse) for use in uses)
    assert subject.env_and_file_references({"a": "${var:catalog}", "b": 1}) == []


def test_env_and_file_references_treats_an_unresolvable_path_as_outside(
    tmp_path, monkeypatch
):
    subject = resolver(tmp_path)
    real_resolve = Path.resolve

    def resolve(self, *args, **kwargs):
        if self.name == "loop.txt":
            raise RuntimeError("symlink loop")
        return real_resolve(self, *args, **kwargs)

    monkeypatch.setattr(Path, "resolve", resolve)

    uses = subject.env_and_file_references("${file:loop.txt}")

    assert [use.outside for use in uses] == [True]

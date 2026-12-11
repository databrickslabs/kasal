"""The settings file of a headless run: defaults, overrides, strictness."""

from pathlib import Path

import pytest

from kasal.sdk import settings as settings_module
from kasal.sdk.settings import (
    DEFAULT_TIMEOUT_MINUTES,
    MAX_SETTINGS_BYTES,
    RUN_NAME,
    Settings,
    SettingsError,
    is_secret_key,
    literal_secrets,
    load_settings,
)

FULL = """
version: 1
server:
  url: "https://example.com/"
  data_dir: state
databricks:
  profile: migration
  auth: env
secrets:
  scope: powerbi
  keys:
    client_secret: client-secret
    tenant_id: " tenant-id "
variables:
  catalog: main
  joins: [a, b]
model: some-model
output_dir: results
runs:
  config:
    definition: crews/config.json
    tool_configs:
      Pipeline Config Generator:
        catalog: ${var:catalog}
        client_secret: ${secret:client_secret}
    inputs:
      topic: sales
    model: run-model
    auto_approve: true
    timeout_minutes: 30
  pipeline:
    definition: /abs/flow.json
    crews: [crews/a.json, " crews/b.json "]
"""


def write(tmp_path: Path, text: str) -> Path:
    path = tmp_path / "kasal.yml"
    path.write_text(text, encoding="utf-8")
    return path


def load(tmp_path: Path, text: str, **kwargs) -> Settings:
    kwargs.setdefault("env", {})
    return load_settings(write(tmp_path, text), **kwargs)


def test_minimal_file_gets_the_documented_defaults(tmp_path):
    settings = load(tmp_path, "version: 1\n")

    assert settings.path == (tmp_path / "kasal.yml").resolve()
    assert settings.server.url == ""
    assert settings.server.data_dir == (tmp_path / ".kasal").resolve()
    assert settings.databricks.profile == "DEFAULT"
    assert settings.databricks.auth == "profile"
    assert settings.secrets.scope == ""
    assert settings.secrets.keys == {}
    assert settings.variables == {}
    assert settings.model == ""
    assert settings.output_dir == (tmp_path / "out").resolve()
    assert settings.runs == {}


def test_full_file_is_read_and_paths_are_relative_to_the_file(tmp_path):
    settings = load(tmp_path, FULL)
    base = tmp_path.resolve()

    assert settings.server.url == "https://example.com"
    assert settings.server.data_dir == base / "state"
    assert settings.databricks.profile == "migration"
    assert settings.databricks.auth == "env"
    assert settings.secrets.scope == "powerbi"
    assert settings.secrets.keys == {
        "client_secret": "client-secret",
        "tenant_id": "tenant-id",
    }
    assert settings.variables == {"catalog": "main", "joins": ["a", "b"]}
    assert settings.model == "some-model"
    assert settings.output_dir == base / "results"

    config = settings.runs["config"]
    assert config.name == "config"
    assert config.definition == base / "crews" / "config.json"
    assert config.crews == ()
    assert config.tool_configs == {
        "Pipeline Config Generator": {
            "catalog": "${var:catalog}",
            "client_secret": "${secret:client_secret}",
        }
    }
    assert config.inputs == {"topic": "sales"}
    assert config.model == "run-model"
    assert config.auto_approve is True
    assert config.timeout_minutes == 30

    pipeline = settings.runs["pipeline"]
    assert pipeline.definition == Path("/abs/flow.json")
    assert pipeline.crews == (base / "crews" / "a.json", base / "crews" / "b.json")
    assert pipeline.tool_configs == {}
    assert pipeline.inputs == {}
    assert pipeline.model == ""
    assert pipeline.auto_approve is False
    assert pipeline.timeout_minutes == DEFAULT_TIMEOUT_MINUTES


def test_environment_overrides_profile_scope_and_server(tmp_path):
    settings = load(
        tmp_path,
        FULL,
        env={
            "DATABRICKS_CONFIG_PROFILE": "ci",
            "KASAL_SECRET_SCOPE": "other-scope",
            "KASAL_SERVER_URL": "https://example.com/kasal/",
        },
    )

    assert settings.databricks.profile == "ci"
    assert settings.secrets.scope == "other-scope"
    assert settings.server.url == "https://example.com/kasal"


def test_empty_environment_values_do_not_override(tmp_path):
    settings = load(
        tmp_path,
        FULL,
        env={
            "DATABRICKS_CONFIG_PROFILE": "",
            "KASAL_SECRET_SCOPE": "",
            "KASAL_SERVER_URL": "",
        },
    )

    assert settings.databricks.profile == "migration"
    assert settings.secrets.scope == "powerbi"
    assert settings.server.url == "https://example.com"


def test_process_environment_is_the_default(tmp_path, monkeypatch):
    monkeypatch.setenv("DATABRICKS_CONFIG_PROFILE", "from-process")
    monkeypatch.delenv("KASAL_SECRET_SCOPE", raising=False)
    monkeypatch.delenv("KASAL_SERVER_URL", raising=False)

    settings = load_settings(write(tmp_path, "version: 1\n"))

    assert settings.databricks.profile == "from-process"


def test_variables_argument_overrides_and_adds(tmp_path):
    settings = load(tmp_path, FULL, variables={"catalog": "dev", "schema": "s"})

    assert settings.variables == {"catalog": "dev", "joins": ["a", "b"], "schema": "s"}


def test_empty_sections_are_the_same_as_absent(tmp_path):
    text = (
        "version: 1\nserver:\ndatabricks:\nsecrets:\nvariables:\nruns:\n"
        "model:\noutput_dir:\n"
    )
    settings = load(tmp_path, text)

    assert settings.runs == {}
    assert settings.output_dir == (tmp_path / "out").resolve()
    assert settings.server.data_dir == (tmp_path / ".kasal").resolve()


def test_home_is_expanded_in_paths(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    settings = load(tmp_path, "version: 1\noutput_dir: ~/results\n")

    assert settings.output_dir == tmp_path / "home" / "results"


@pytest.mark.parametrize(
    ("text", "key"),
    [
        ("version: 1\nservr: {}\n", "servr"),
        ("version: 1\nserver: {uri: x}\n", "server.uri"),
        ("version: 1\ndatabricks: {profil: x}\n", "databricks.profil"),
        ("version: 1\nsecrets: {scopes: x}\n", "secrets.scopes"),
        (
            "version: 1\nruns: {a: {definition: c.json, tool_config: {}}}\n",
            "runs.a.tool_config",
        ),
    ],
)
def test_unknown_keys_are_errors_that_name_file_and_key(tmp_path, text, key):
    with pytest.raises(SettingsError) as raised:
        load(tmp_path, text)

    message = str(raised.value)
    assert str((tmp_path / "kasal.yml").resolve()) in message
    assert f" {key} " in message
    assert "not a known setting" in message


@pytest.mark.parametrize(
    ("text", "fragment"),
    [
        ("", "version must be 1"),
        ("version: 2\n", "version must be 1"),
        ("version: true\n", "version must be 1"),
        ("version: '1'\n", "version must be 1"),
        ("- a\n- b\n", "the file must be a mapping, not a list"),
        ("version: 1\nserver: text\n", "server must be a mapping, not a str"),
        ("version: 1\nserver: {url: 5}\n", "server.url must be text, not a int"),
        ("version: 1\nmodel: [a]\n", "model must be text, not a list"),
        ("version: 1\ndatabricks: {auth: token}\n", "databricks.auth must be one of"),
        ("version: 1\nsecrets: {keys: [a]}\n", "secrets.keys must be a mapping"),
        ("version: 1\nsecrets: {keys: {a: 1}}\n", "secrets.keys.a must be the name"),
        ("version: 1\nsecrets: {keys: {a: ''}}\n", "secrets.keys.a must be the name"),
        ("version: 1\nvariables: [a]\n", "variables must be a mapping"),
        ("version: 1\nvariables: {1: a}\n", "variables has a key that is not text"),
        ("version: 1\nruns: [a]\n", "runs must be a mapping"),
        ("version: 1\nruns: {a: text}\n", "runs.a must be a mapping"),
        ("version: 1\nruns: {a: {}}\n", "runs.a.definition is required"),
        (
            "version: 1\nruns: {a: {definition: c.json, crews: x.json}}\n",
            "runs.a.crews must be a list",
        ),
        (
            "version: 1\nruns: {a: {definition: c.json, crews: [1]}}\n",
            "runs.a.crews must be a list",
        ),
        (
            "version: 1\nruns: {a: {definition: c.json, tool_configs: {T: x}}}\n",
            "runs.a.tool_configs.T must be a mapping",
        ),
        (
            "version: 1\nruns: {a: {definition: c.json, inputs: [x]}}\n",
            "runs.a.inputs must be a mapping",
        ),
        (
            "version: 1\nruns: {a: {definition: c.json, auto_approve: 'yes'}}\n",
            "runs.a.auto_approve must be true or false, not a str",
        ),
        (
            "version: 1\nruns: {a: {definition: c.json, timeout_minutes: 0}}\n",
            "runs.a.timeout_minutes must be a whole number above zero",
        ),
        (
            "version: 1\nruns: {a: {definition: c.json, timeout_minutes: true}}\n",
            "runs.a.timeout_minutes must be a whole number above zero",
        ),
        (
            "version: 1\nruns: {a: {definition: c.json, timeout_minutes: 1.5}}\n",
            "runs.a.timeout_minutes must be a whole number above zero",
        ),
        (
            "version: 1\nruns: {a: {definition: c.json, timeout_minutes: 721}}\n",
            "runs.a.timeout_minutes must be at most 720 \\(12 hours\\)",
        ),
        (
            "version: 1\nserver: {url: null, data_dir: {}}\n",
            "server.data_dir must be text",
        ),
        ("version: 1\nserver: {data_dir: true}\n", "must be text, not true/false"),
    ],
)
def test_wrong_values_are_errors(tmp_path, text, fragment):
    with pytest.raises(SettingsError, match=fragment.replace(".", r"\.")):
        load(tmp_path, text)


def test_missing_file_is_a_settings_error(tmp_path):
    with pytest.raises(SettingsError, match="cannot be read"):
        load_settings(tmp_path / "absent.yml", env={})


def test_invalid_yaml_names_the_line_and_not_the_content(tmp_path):
    text = "version: 1\nvariables:\n  password: [hunter2\n"
    with pytest.raises(SettingsError) as raised:
        load(tmp_path, text)

    assert "is not valid YAML at line" in str(raised.value)
    assert "hunter2" not in str(raised.value)


def test_invalid_yaml_without_a_position(tmp_path, monkeypatch):
    import yaml

    def broken(_text, **_options):
        raise yaml.YAMLError("no mark")

    monkeypatch.setattr("kasal.sdk.settings.yaml.load", broken)
    with pytest.raises(SettingsError, match="is not valid YAML$"):
        load(tmp_path, "version: 1\n")


@pytest.mark.parametrize(
    ("key", "secret"),
    [
        ("client_secret", True),
        ("admin_client_secret", True),
        ("password", True),
        ("llm_token", True),
        ("access_token", True),
        ("API_KEY", True),
        ("apikey", True),
        ("databricks_pat", True),
        ("pat", True),
        ("user_token", True),
        ("id_token", True),
        ("sas_token", True),
        ("sas", True),
        ("fabric_token", True),
        ("DATABRICKS_TOKEN", True),
        ("accessToken", True),
        ("clientSecret", True),
        ("x-api-key", True),
        ("Authorization", True),
        ("bearer", True),
        ("private_key", True),
        ("connection_string", True),
        ("account_key", True),
        ("db_passwd", True),
        ("pwd", True),
        ("credentials", True),
        # short hints count as a whole word only
        ("parent_path", False),
        ("pattern", False),
        ("max_tokens", False),
        ("price_per_1k_tokens", False),
        ("databases", False),
        # a key that says where a credential is kept is not the credential
        ("secret_scope", False),
        ("client_secret_name", False),
        ("token_url", False),
        ("credential_file", False),
        ("password_env", False),
        ("secret_id", False),
        ("auth_method", False),
        ("catalog", False),
        ("workspace_id", False),
        ("tenant_id", False),
        ("", False),
        ("---", False),
    ],
)
def test_is_secret_key(key, secret):
    assert is_secret_key(key) is secret


def test_literal_secrets_names_typed_in_credentials_only(tmp_path):
    text = """
version: 1
secrets:
  scope: powerbi
  keys:
    client_secret: client-secret
variables:
  catalog: main
  admin_password: hunter2
  llm_token: ${env:LLM_TOKEN}
runs:
  config:
    definition: c.json
    tool_configs:
      Pipeline Config Generator:
        client_secret: typed-in-secret
        admin_client_secret: ${secret:client_secret}
        access_token: ""
        password: null
        parent_path: /Shared/x
        escaped_token: $${not-a-reference}
        llm_token: "abc${def"
        fabric_token: "Bearer ${secret:client_secret}"
        admin_password: "${secret:client_secret}${env:SUFFIX}"
        catalog: main
"""
    settings = load(tmp_path, text)

    found = literal_secrets(settings)

    assert found == [
        "variables.admin_password",
        "runs.config.tool_configs.Pipeline Config Generator.client_secret",
        "runs.config.tool_configs.Pipeline Config Generator.escaped_token",
        # a value that merely contains `${`, or has text typed around a
        # reference, is still typed in; references alone are not
        "runs.config.tool_configs.Pipeline Config Generator.llm_token",
        "runs.config.tool_configs.Pipeline Config Generator.fabric_token",
    ]
    assert not any("hunter2" in item or "typed-in-secret" in item for item in found)
    assert not any("abc" in item or "Bearer" in item for item in found)


def test_literal_secrets_is_empty_for_a_clean_file(tmp_path):
    assert literal_secrets(load(tmp_path, FULL)) == []


def run_file(name: str) -> str:
    return f"version: 1\nruns:\n  {name!r}:\n    definition: c.json\n"


@pytest.mark.parametrize(
    "name",
    ["config", "generate-2", "a.b_c", "9lives", "serve", "init", "run", "validate"],
)
def test_run_names_that_are_folder_names_are_accepted(tmp_path, name):
    settings = load(tmp_path, run_file(name))

    assert list(settings.runs) == [name]
    assert RUN_NAME.fullmatch(name)


@pytest.mark.parametrize(
    "name",
    ["../x", "a/b", "/abs", ".", "..", ".hidden", "-flag", "a b", "a\\b", "~", "a:b"],
)
def test_run_names_that_would_leave_the_output_folder_are_refused(tmp_path, name):
    with pytest.raises(SettingsError) as raised:
        load(tmp_path, run_file(name))

    assert "is not a usable run name" in str(raised.value)
    assert "kasal.yml" in str(raised.value)


def test_variables_argument_keeps_the_type_of_a_value(tmp_path):
    settings = load(
        tmp_path,
        "version: 1\nvariables:\n  dry_run: true\n  catalog: main\n",
        variables={"dry_run": False, "limit": 5, "joins": ["a", "b"]},
    )

    assert settings.variables == {
        "dry_run": False,
        "catalog": "main",
        "limit": 5,
        "joins": ["a", "b"],
    }
    assert settings.variables["dry_run"] is False


def test_a_file_that_is_too_large_is_not_read(tmp_path):
    path = write(tmp_path, "version: 1\n# " + "x" * MAX_SETTINGS_BYTES + "\n")

    with pytest.raises(SettingsError, match="is larger than 1000 kB"):
        load_settings(path, env={})


def test_a_file_that_is_not_text_is_a_settings_error(tmp_path):
    path = tmp_path / "kasal.yml"
    path.write_bytes(b"version: 1\n\xff\xfe\n")

    with pytest.raises(SettingsError, match=r"cannot be read \(UnicodeDecodeError\)"):
        load_settings(path, env={})


def test_aliases_that_expand_without_end_are_refused(tmp_path):
    first = ", ".join(['"x"'] * 9)
    lines = ["version: 1", "variables:", f"  l0: &l0 [{first}]"]
    for level in range(1, 9):
        previous = ", ".join([f"*l{level - 1}"] * 9)
        lines.append(f"  l{level}: &l{level} [{previous}]")

    with pytest.raises(SettingsError, match="expands to more than 50000 values"):
        load(tmp_path, "\n".join(lines) + "\n")


def test_a_few_aliases_are_fine(tmp_path):
    text = """
version: 1
variables:
  shared: &shared {catalog: main, schema_name: sales}
  again: *shared
"""
    settings = load(tmp_path, text)

    assert settings.variables["again"] == {"catalog": "main", "schema_name": "sales"}


def test_nesting_that_is_too_deep_to_load_is_a_settings_error(tmp_path, monkeypatch):
    def too_deep(text, **_options):
        raise RecursionError

    monkeypatch.setattr(settings_module.yaml, "load", too_deep)

    with pytest.raises(SettingsError, match="is nested too deeply"):
        load(tmp_path, "version: 1\n")


def test_nesting_that_is_too_deep_to_count_is_a_settings_error(tmp_path, monkeypatch):
    def too_deep(value, budget):
        raise RecursionError

    monkeypatch.setattr(settings_module, "_within_budget", too_deep)

    with pytest.raises(SettingsError, match="is nested too deeply"):
        load(tmp_path, "version: 1\n")


def test_a_key_written_twice_is_refused_not_silently_overwritten(tmp_path):
    """YAML keeps the last of two equal keys; a second run must not replace the first."""
    path = tmp_path / "kasal.yml"
    path.write_text(
        "version: 1\n"
        "runs:\n"
        "  config:\n    definition: a.json\n"
        "  config:\n    definition: b.json\n",
        encoding="utf-8",
    )
    with pytest.raises(SettingsError, match="config"):
        load_settings(path, env={})


def test_version_must_be_the_whole_number_one(tmp_path):
    path = tmp_path / "kasal.yml"
    path.write_text("version: 1.0\nruns: {}\n", encoding="utf-8")
    with pytest.raises(SettingsError, match="version"):
        load_settings(path, env={})

"""Every field of the create schemas is accounted for by the pip package's import.

`kasal run` saves a crew file as agent, task and crew rows, and the run is then
built from those rows. A field the import does not send is a setting the file
has and the run lacks, without an error anywhere. The import (`kasal.sdk.imports`)
cannot import these schemas, because the SDK must load without the backend, so
it keeps lists of what it sends and what it deliberately does not. This test
compares those lists with the schemas: a field added here fails it until
someone decides whether a headless import carries the field.
"""

import sys
import types
import typing
from pathlib import Path
from types import ModuleType

from src.schemas.agent import AgentCreate, AgentUpdate
from src.schemas.crew import CrewCreate, NodeData
from src.schemas.task import TaskConfig, TaskCreate, TaskUpdate

_PACKAGING = Path(__file__).resolve().parents[5] / "packaging"


def _sdk_imports() -> ModuleType:
    if str(_PACKAGING) not in sys.path:
        sys.path.insert(0, str(_PACKAGING))
    from kasal.sdk import imports

    return imports


def _unaccounted(schema: type, sent: frozenset, not_sent: dict | None = None) -> str:
    fields = set(schema.model_fields)
    known = set(sent) | set(not_sent or {})
    missing = sorted(fields - known)
    stale = sorted(known - fields)
    return (
        f"{schema.__name__}: the import does not account for {missing}"
        if missing
        else (
            f"{schema.__name__}: the import lists {stale}, which the schema lacks"
            if stale
            else ""
        )
    )


def test_every_agent_field_is_sent_or_left_out_for_a_stated_reason():
    sdk = _sdk_imports()
    assert not _unaccounted(
        AgentCreate, sdk.AGENT_FIELDS_SENT, sdk.AGENT_FIELDS_NOT_SENT
    )
    assert not set(sdk.AGENT_FIELDS_SENT) & set(sdk.AGENT_FIELDS_NOT_SENT)
    assert all(reason.strip() for reason in sdk.AGENT_FIELDS_NOT_SENT.values())


def test_every_task_field_is_sent_or_left_out_for_a_stated_reason():
    sdk = _sdk_imports()
    assert not _unaccounted(TaskCreate, sdk.TASK_FIELDS_SENT, sdk.TASK_FIELDS_NOT_SENT)
    assert not set(sdk.TASK_FIELDS_SENT) & set(sdk.TASK_FIELDS_NOT_SENT)
    assert all(reason.strip() for reason in sdk.TASK_FIELDS_NOT_SENT.values())


def test_every_task_setting_is_sent():
    sdk = _sdk_imports()
    assert not _unaccounted(TaskConfig, sdk.TASK_CONFIG_FIELDS_SENT)


def test_every_crew_field_is_sent():
    sdk = _sdk_imports()
    assert not _unaccounted(CrewCreate, sdk.CREW_FIELDS_SENT)


def test_a_reimport_can_update_every_field_it_sends():
    # The re-import updates rows in place with the same bodies it creates them with.
    sdk = _sdk_imports()
    assert set(sdk.AGENT_FIELDS_SENT) <= set(AgentUpdate.model_fields)
    assert set(sdk.TASK_FIELDS_SENT) <= set(TaskUpdate.model_fields)


def test_the_fields_a_task_leaves_to_its_settings_exist_there():
    # "sent inside config" is only true for a field TaskConfig has.
    sdk = _sdk_imports()
    in_config = {
        field
        for field, reason in sdk.TASK_FIELDS_NOT_SENT.items()
        if reason.startswith("sent inside config")
    }
    assert in_config <= set(TaskConfig.model_fields)
    assert in_config <= set(sdk.TASK_CONFIG_FIELDS_SENT)


def test_the_overrides_a_reimport_clears_with_null_are_the_ones_the_route_keeps():
    from src.services.catalog.agents import _CLEARABLE_OVERRIDES

    sdk = _sdk_imports()
    assert set(sdk._AGENT_CLEARED_WITH_NULL) == set(_CLEARABLE_OVERRIDES)


# --------------------------------------------- what a re-import does to a row
#
# The update routes ignore a null, so a re-import states for every field how a
# setting the file dropped leaves the row: a value that means "not set", an
# explicit null the route keeps, or "cannot be cleared". A field with no stated
# fate would silently keep whatever the row had.

_AGENT_ALWAYS_SENT = {"name", "role", "goal", "backstory", "tools"}
_TASK_ALWAYS_SENT = {
    "name",
    "description",
    "expected_output",
    "tools",
    "config",
    "context",
}


def _rows() -> ModuleType:
    _sdk_imports()
    from kasal.sdk import import_rows

    return import_rows


def test_every_agent_field_has_a_stated_fate_on_a_reimport():
    rows = _rows()
    stated = (
        _AGENT_ALWAYS_SENT
        | set(rows.AGENT_UPDATE_DEFAULTS)
        | set(rows.AGENT_CLEARED_WITH_NULL)
        | set(rows.AGENT_NOT_CLEARABLE)
    )
    assert stated == set(AgentUpdate.model_fields)
    assert not set(rows.AGENT_UPDATE_DEFAULTS) & set(rows.AGENT_CLEARED_WITH_NULL)
    assert not set(rows.AGENT_NOT_CLEARABLE) & set(rows.AGENT_CLEARED_WITH_NULL)


def test_a_reimport_puts_back_what_a_new_agent_would_hold():
    rows = _rows()
    fresh = AgentCreate(role="r", goal="g", backstory="b").model_dump()
    templates = {"system_template", "prompt_template", "response_template"}
    for field, value in rows.AGENT_UPDATE_DEFAULTS.items():
        if field in templates:
            # The route drops a null; the engine applies a template only when
            # it is not empty (kernel/agent_builder), so "" is "none".
            assert fresh[field] is None and value == ""
        else:
            assert fresh[field] == value, field


def test_a_reimport_never_leaves_code_execution_on():
    rows = _rows()
    assert rows.AGENT_UPDATE_DEFAULTS["allow_code_execution"] is False
    assert AgentUpdate(allow_code_execution=False).model_dump(exclude_none=True) == {
        "allow_code_execution": False
    }


def test_every_task_field_has_a_stated_fate_on_a_reimport():
    from src.repositories.task_repository import _CONFIG_MIRRORED_FIELDS

    rows = _rows()
    stated = (
        _TASK_ALWAYS_SENT
        | set(rows.TASK_UPDATE_DEFAULTS)
        | set(rows.TASK_CLEARED_WITH_NULL)
        | set(rows.TASK_NOT_CLEARABLE)
        | set(_CONFIG_MIRRORED_FIELDS)  # follow the config, which is replaced
        | {"output"}  # what a run produced
    )
    assert stated == set(TaskUpdate.model_fields)


def test_a_reimport_puts_back_what_a_new_task_would_hold():
    rows = _rows()
    fresh = TaskCreate(name="n", description="d", expected_output="e").model_dump()
    for field, value in rows.TASK_UPDATE_DEFAULTS.items():
        assert fresh[field] == value, field


# -------------------------------------------------------------------- types


def _kind(annotation: object) -> str | None:
    """The simple type a schema field takes: int, bool, str, dict or list."""
    origin = typing.get_origin(annotation)
    if origin in (typing.Union, types.UnionType):
        inner = [a for a in typing.get_args(annotation) if a is not type(None)]
        return _kind(inner[0]) if len(inner) == 1 else None
    if origin in (dict, list):
        return origin.__name__
    return annotation.__name__ if annotation in (int, bool, str) else None


def _declared(schema: type, fields: frozenset | set) -> dict[str, str]:
    kinds = {
        name: _kind(schema.model_fields[name].annotation)
        for name in fields
        if name in schema.model_fields
    }
    return {name: kind for name, kind in kinds.items() if kind}


def test_the_types_the_import_checks_are_the_types_the_agent_schema_takes():
    rows = _rows()
    copied = set(rows._AGENT_COPIED)
    assert rows.AGENT_FIELD_TYPES == _declared(AgentCreate, copied)


def test_the_types_the_import_checks_are_the_types_the_task_schemas_take():
    rows = _rows()
    assert rows.TASK_CONFIG_FIELD_TYPES == _declared(
        TaskConfig, set(rows._TASK_CONFIG_COPIED)
    )
    assert rows.TASK_FIELD_TYPES == _declared(
        TaskCreate, {"tool_configs", "async_execution", "converter_cls"}
    )


def test_the_number_ranges_the_import_checks_are_the_schemas():
    rows = _rows()
    bounds = {}
    for name, field in AgentCreate.model_fields.items():
        low = next((m.ge for m in field.metadata if hasattr(m, "ge")), None)
        high = next((m.le for m in field.metadata if hasattr(m, "le")), None)
        if (low is not None or high is not None) and name in rows._AGENT_COPIED:
            bounds[name] = (low, high)
    assert rows.AGENT_FIELD_BOUNDS == bounds


def test_the_server_names_an_agent_without_a_name_as_the_import_expects():
    rows = _rows()
    assert AgentCreate.model_fields["name"].default == rows.UNNAMED_AGENT


# ------------------------------------------------ the stand-in the SDK tests use


def test_the_fake_server_knows_the_canvas_keys_and_defaults_of_the_real_one():
    from tests.unit.packaging import fake_kasal

    assert fake_kasal.NODE_DATA_KEYS == set(NodeData.model_fields)
    fresh = AgentCreate(role="r", goal="g", backstory="b").model_dump()
    for field, value in fake_kasal.AGENT_DEFAULTS.items():
        if field != "llm":  # the installation's default model, read from its settings
            assert fresh[field] == value, field
    assert fake_kasal.AGENT_TYPES == {
        name: kind
        for name, kind in _declared(AgentCreate, set(AgentCreate.model_fields)).items()
    }


def test_the_fake_server_refuses_the_inputs_the_run_route_refuses():
    from src.services.execution.saved_crew_run import ENGINE_INPUT_KEYS
    from tests.unit.packaging import fake_kasal

    assert fake_kasal.ENGINE_INPUT_KEYS == ENGINE_INPUT_KEYS

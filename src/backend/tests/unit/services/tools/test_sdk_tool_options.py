"""The option names the pip package knows must be the ones the tools take.

`kasal validate` rejects a setting in `kasal.yml` that its tool does not have:
`dryrun: true` on the Metric View Deployer would otherwise be ignored, and the
deployer, whose default is a real deploy, would deploy. The check uses
`kasal.sdk.definitions.TOOL_OPTIONS`, a copy of the option names, because the
pip package's SDK must import without the backend.

This test rebuilds the list from the tools themselves and fails when the copy
has drifted, in either direction: an option a tool gained would be refused as
a typo, and one it lost or renamed would pass and do nothing.

A tool is built as ``tool_class(**tool_config)``, so an option only does
something when the tool takes it from there. What counts as an option:

- for a tool whose constructor moves named keys from ``**kwargs`` into its
  stored configuration (``for key in (...): kwargs.pop(key)``): exactly those
  keys. A field of the argument schema that the constructor does not store is
  an argument the AGENT passes per call (``action`` of the Genie Space Sync);
  set in a configuration it is never read. Likewise a name the tool reads
  through ``_get("...")`` without storing it cannot arrive from a
  configuration at all (the generator's ``manual_overrides`` was one, until
  its constructor took it).
- for a tool without such a constructor, which reads its configuration
  directly: the fields of its argument schema and the names it reads through
  ``_get(...)`` / ``get_filtered_value(...)``.
- for every tool: the keys of its seeded default configuration
  (``seeds/tools.get_tool_configs``; the factory handles the ones a
  constructor does not take), and ``result_as_answer``, which the kernel reads.

So an option is listed only when the tool both accepts it from its
configuration and reads it.
"""

import ast
import inspect
import sys
from pathlib import Path

import pytest

from src.seeds.tools import get_tool_configs, tools_data
from src.services.tools.tool_factory import ToolFactory

_PACKAGING = Path(__file__).resolve().parents[6] / "packaging"

#: Helpers a tool reads one named option through.
_READERS = {"_get", "get_filtered_value"}


def _sdk() -> tuple[dict[str, str], dict[str, frozenset[str]]]:
    if str(_PACKAGING) not in sys.path:
        sys.path.insert(0, str(_PACKAGING))
    from kasal.sdk.definitions import TOOL_OPTIONS, TOOL_TITLES

    return dict(TOOL_TITLES), dict(TOOL_OPTIONS)


def _texts(node: ast.AST, named: dict[str, set[str]]) -> set[str]:
    """The string constants of a tuple/list expression, following names and `+`."""
    if isinstance(node, (ast.Tuple, ast.List)):
        found: set[str] = set()
        for element in node.elts:
            if isinstance(element, ast.Constant) and isinstance(element.value, str):
                found.add(element.value)
            elif isinstance(element, ast.Starred):
                found |= _texts(element.value, named)
        return found
    if isinstance(node, ast.Name):
        return named.get(node.id, set())
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
        return _texts(node.left, named) | _texts(node.right, named)
    return set()


def _takes_from_kwargs(loop: ast.For) -> bool:
    return any(
        isinstance(call, ast.Call)
        and isinstance(call.func, ast.Attribute)
        and call.func.attr in ("pop", "get")
        and getattr(call.func.value, "id", "") == "kwargs"
        for statement in loop.body
        for call in ast.walk(statement)
    )


def _named_tuples(tree: ast.AST) -> dict[str, set[str]]:
    named: dict[str, set[str]] = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.Assign):
            for target in node.targets:
                if isinstance(target, ast.Name):
                    named[target.id] = _texts(node.value, named)
        elif (
            isinstance(node, ast.AnnAssign)
            and isinstance(node.target, ast.Name)
            and node.value is not None
        ):
            named[node.target.id] = _texts(node.value, named)
    return named


def stored_keys(source: str) -> set[str]:
    """The keys a tool's constructor moves from ``**kwargs`` into its configuration."""
    tree = ast.parse(source)
    named = _named_tuples(tree)
    found: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.For) and _takes_from_kwargs(node):
            found |= _texts(node.iter, named)
    return found


def read_keys(source: str) -> set[str]:
    """The option names a tool module reads one by one through a reader helper."""
    found: set[str] = set()
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Call) and node.args:
            name = getattr(node.func, "id", None) or getattr(node.func, "attr", None)
            first = node.args[0]
            if (
                name in _READERS
                and isinstance(first, ast.Constant)
                and isinstance(first.value, str)
            ):
                found.add(first.value)
    return found


def configuration_keys(source: str, schema_fields: set[str]) -> set[str]:
    """What a tool module takes from its configuration AND reads (see the docstring)."""
    stored = stored_keys(source)
    if stored:
        return stored
    return schema_fields | read_keys(source)


def options_of(title: str) -> set[str]:
    """What the tool of this title takes, read from the backend."""
    tool_class = ToolFactory({})._tool_implementations[title]
    schema = tool_class.model_fields["args_schema"].default
    tool_id = next(str(row[0]) for row in tools_data if row[1] == title)
    source = Path(inspect.getsourcefile(tool_class) or "").read_text(encoding="utf-8")
    return (
        configuration_keys(source, set(schema.model_fields))
        | set(get_tool_configs().get(tool_id, {}))
        | {"result_as_answer"}
    )


TITLES, OPTIONS = _sdk()


def test_the_sdk_lists_options_for_every_tool_it_knows_by_title():
    assert set(OPTIONS) == set(TITLES.values())


@pytest.mark.parametrize("title", sorted(OPTIONS))
def test_sdk_tool_options_match_the_tool(title):
    known = set(OPTIONS[title])
    real = options_of(title)

    assert known == real, (
        f"kasal.sdk.definitions.TOOL_OPTIONS[{title!r}] has drifted from the tool.\n"
        f"  the tool takes, the SDK does not list: {sorted(real - known)}\n"
        f"  the SDK lists, the tool does not take: {sorted(known - real)}\n"
        "Update TOOL_OPTIONS in packaging/kasal/sdk/tool_options.py."
    )


def test_the_scan_reads_the_ways_a_tool_stores_and_reads_an_option():
    source = """
_CONFIG_KEYS = ("catalog", "warehouse_id")
_MORE = _CONFIG_KEYS + ("dry_run",)
OTHER = ("not", "config")

class Tool:
    def __init__(self, **kwargs):
        config_keys: tuple = ("tenant_id", *_CONFIG_KEYS)
        for key in config_keys:
            value = kwargs.pop(key, None)
        for key in _MORE:
            if key in kwargs:
                self._default_config[key] = kwargs.get(key)
        for key in ("looped", "without", "kwargs"):
            print(key)
        for key in OTHER:
            self.seen.append(key)

    def _run(self, **kwargs):
        mode = _get("mode")
        token = self.get_filtered_value("access_token", None)
        ignored = other("nope")
        dynamic = _get(name)
"""

    assert stored_keys(source) == {"tenant_id", "catalog", "warehouse_id", "dry_run"}
    assert read_keys(source) == {"mode", "access_token"}


GENERATOR = """
class Tool:
    def __init__(self, **kwargs):
        config_keys = ("catalog", "dry_run")
        for key in config_keys:
            kwargs.pop(key, None)

    def _run(self, **kwargs):
        _get("catalog")
        _get("manual_overrides")
"""
DIRECT = """
class Tool:
    def _run(self, **kwargs):
        get_filtered_value("report_id")
        other("ignored")
"""


def test_a_name_that_is_read_but_never_stored_is_not_an_option():
    """A `_get("manual_overrides")` on a tool whose constructor does not take it."""
    assert configuration_keys(GENERATOR, {"catalog", "action"}) == {
        "catalog",
        "dry_run",
    }


def test_a_tool_that_reads_its_configuration_directly_counts_schema_and_reads():
    assert configuration_keys(DIRECT, {"output_format"}) == {
        "output_format",
        "report_id",
    }


@pytest.mark.parametrize(
    ("title", "option"),
    [
        ("Genie Space Sync", "action"),  # an argument of the call
        ("Genie Space Sync", "confirm_deploy"),  # only the call confirms a deploy
        ("Genie Space Sync", "fabric_token"),
        ("UCMV Workbench", "action"),
    ],
)
def test_what_a_configuration_cannot_set_is_not_listed(title, option):
    assert option not in OPTIONS[title]


@pytest.mark.parametrize(
    ("title", "option"),
    [
        ("Metric View Deployer", "dry_run"),
        ("Metric View Deployer", "min_reconciled_pct"),
        ("UC Metric View Generator", "config_json"),
        ("UC Metric View Generator", "admin_client_secret"),
        ("UC Metric View Generator", "allow_best_effort"),
        ("UC Metric View Generator", "manual_overrides"),
        ("Pipeline Config Generator", "report_id"),
        ("Power BI Report References Tool", "workspace_id"),
        ("Genie Space Sync", "confidential_values"),
    ],
)
def test_what_a_configuration_sets_is_listed(title, option):
    assert option in OPTIONS[title]


def test_the_sdk_names_the_generators_default_translation_model():
    """A benchmark record names the endpoint of a run that sets no `llm_model`."""
    sys.path.insert(0, str(_PACKAGING))
    try:
        from kasal.sdk.tool_options import GENERATOR_DEFAULT_LLM_MODEL
    finally:
        sys.path.remove(str(_PACKAGING))
    from src.services.tools.uc_metric_view_generator_utils.llm_config import (
        build_llm_config,
    )

    config = build_llm_config(
        use_llm=True,
        llm_workspace_url="https://example.com",
        llm_token="x",
        llm_model=None,
        translation_mode=None,
        domain_context=None,
        in_recon_loop=False,
    )
    assert config is not None
    assert config["llm_model"] == GENERATOR_DEFAULT_LLM_MODEL
    seeded = get_tool_configs()["86"]
    assert seeded["use_llm_fallback"] is False, "the SDK reads unset as off"

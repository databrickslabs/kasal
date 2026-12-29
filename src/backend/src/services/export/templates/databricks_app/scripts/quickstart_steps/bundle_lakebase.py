"""Rewrite the Lakebase parts of ``databricks.yml`` as text, so its comments survive.

Two parts change with the Lakebase the app uses: the ``LAKEBASE_*`` env vars in the
app config, and the resource entry the app is granted — ``database`` for a
provisioned instance, ``postgres`` for an autoscaling one. Each rewrite keeps only
the entry that matches and fills it in; the template ships both, one commented out.
"""

import re
from dataclasses import dataclass

# --- the LAKEBASE_* env vars --------------------------------------------------------

_ENV_SECTION_COMMENTS = {
    "autoscaling lakebase config",
    "use for provisioned lakebase resource",
    "provisioned lakebase config",
}
# Only the LAKEBASE_ env vars quickstart manages.
_MANAGED_ENV_VAR = re.compile(
    r"- name: LAKEBASE_(INSTANCE_NAME|AUTOSCALING_ENDPOINT|AUTOSCALING_PROJECT|AUTOSCALING_BRANCH)"
)
_ENV_VALUE_LINE = re.compile(r"\s*(?:#\s*)?(?:value|value_from)\s*:")
_ENV_ENTRY_INDENT = re.compile(r"^(\s+)- name: ")
_DEFAULT_ENV_INDENT = "          "


def _strip_lakebase_env(lines: list[str]) -> tuple[list[str], int | None]:
    """``lines`` without the managed env vars (active or commented, with their value
    lines) and their section comments, plus where the first of them stood."""
    result: list[str] = []
    insert_idx = None
    skip_next_value = False

    for line in lines:
        if skip_next_value:
            skip_next_value = False
            if _ENV_VALUE_LINE.match(line):
                continue
            # Not a value line — fall through to normal processing

        stripped = line.strip()
        is_section = stripped.lstrip("#").strip().lower() in _ENV_SECTION_COMMENTS
        is_managed = bool(_MANAGED_ENV_VAR.search(stripped))
        if is_section or is_managed:
            if insert_idx is None:
                insert_idx = len(result)
            skip_next_value = is_managed
            continue

        result.append(line)

    return result, insert_idx


def _env_indent(lines: list[str]) -> str:
    """The indent of the env var entries around them."""
    for line in lines:
        match = _ENV_ENTRY_INDENT.match(line)
        if match:
            return match.group(1)
    return _DEFAULT_ENV_INDENT


def _lakebase_env_lines(indent: str, lakebase_config: dict) -> list[str]:
    if lakebase_config["type"] == "provisioned":
        return [
            f"{indent}- name: LAKEBASE_INSTANCE_NAME",
            f'{indent}  value: "{lakebase_config["instance_name"]}"',
        ]
    return [
        f"{indent}- name: LAKEBASE_AUTOSCALING_ENDPOINT",
        f'{indent}  value_from: "postgres"',
    ]


def replace_lakebase_env_vars(content: str, lakebase_config: dict) -> str:
    """Remove all Lakebase env var lines and insert only the relevant ones.

    Handles both active and commented-out LAKEBASE_ env vars, plus their
    associated comment lines (e.g. "# Autoscaling Lakebase config"). Content
    with none of them is returned unchanged.
    """
    result, insert_idx = _strip_lakebase_env(content.splitlines())
    if insert_idx is None:
        return content

    new_lines = _lakebase_env_lines(_env_indent(result), lakebase_config)
    return "\n".join(result[:insert_idx] + new_lines + result[insert_idx:]) + "\n"


# --- the resource entry ---------------------------------------------------------------

_RESOURCE_COMMENTS = {
    "autoscaling postgres resource",
    "use for provisioned lakebase resource",
    # Backward compat: old comment text from pre-native-postgres templates
    "autoscaling postgres resource must be added via api after deploy",
    "see: .claude/skills/add-tools/examples/lakebase-autoscaling.md",
    "see: .claude/skills/add-tools/examples/lakebase-autoscaling.yaml",
}
_RESOURCE_ENTRY_INDENT = re.compile(r"^(\s+)- name:")
_ANY_RESOURCE_ENTRY = re.compile(r"\s+- name:")
_DEFAULT_RESOURCE_INDENT = "        "


@dataclass(frozen=True)
class _ResourceKind:
    """One kind of Lakebase resource entry, and the Lakebase type it grants."""

    commented: re.Pattern
    active: re.Pattern
    commented_body_keys: tuple[str, ...]
    config_type: str


_DATABASE = _ResourceKind(
    commented=re.compile(r"\s*#\s*- name: ['\"]?database['\"]?"),
    active=re.compile(r"\s*- name: ['\"]?database['\"]?"),
    commented_body_keys=(
        "database:",
        "instance_name:",
        "database_name:",
        "permission:",
    ),
    config_type="provisioned",
)
_POSTGRES = _ResourceKind(
    commented=re.compile(r"\s*#\s*- name: ['\"]?postgres['\"]?"),
    active=re.compile(r"\s*- name: ['\"]?postgres['\"]?"),
    commented_body_keys=(
        "postgres:",
        "branch:",
        "endpoint:",
        "database:",
        "permission:",
    ),
    config_type="autoscaling",
)


def _bare(line: str) -> str:
    """A line's text without its indent, comment marker and case."""
    return line.strip().lstrip("#").strip().lower()


def _is_entry_body(stripped: str) -> bool:
    """A line inside an active YAML list entry (not the next entry, not a comment)."""
    return bool(stripped) and not stripped.startswith(("-", "#"))


def _is_commented_body(stripped: str, keys: tuple[str, ...]) -> bool:
    return stripped.startswith("#") and any(key in stripped for key in keys)


def _build_postgres_resource_lines(indent: str, lakebase_config: dict) -> list[str]:
    """Build the postgres resource YAML lines from a lakebase config dict.

    DAB requires branch and database fields (not endpoint) for postgres resources.
    """
    lines = [
        f"{indent}- name: 'postgres'",
        f"{indent}  postgres:",
    ]
    if "branch" in lakebase_config:
        lines.append(f'{indent}    branch: "{lakebase_config["branch"]}"')
    if "database" in lakebase_config:
        lines.append(f'{indent}    database: "{lakebase_config["database"]}"')
    lines.append(f"{indent}    permission: 'CAN_CONNECT_AND_CREATE'")
    return lines


def _resource_lines(indent: str, lakebase_config: dict) -> list[str]:
    """The resource entry granting the Lakebase in ``lakebase_config``."""
    if lakebase_config["type"] == "provisioned":
        return [
            f"{indent}- name: 'database'",
            f"{indent}  database:",
            f"{indent}    instance_name: '{lakebase_config['instance_name']}'",
            f"{indent}    database_name: 'databricks_postgres'",
            f"{indent}    permission: 'CAN_CONNECT_AND_CREATE'",
        ]
    return _build_postgres_resource_lines(indent, lakebase_config)


def find_last_resource_insert_idx(lines: list[str]) -> int | None:
    """Find the index after the last resource block entry in the lines list."""
    for idx in range(len(lines) - 1, -1, -1):
        if _ANY_RESOURCE_ENTRY.match(lines[idx]):
            insert_idx = idx + 1
            while insert_idx < len(lines) and _is_entry_body(lines[insert_idx].strip()):
                insert_idx += 1
            return insert_idx
    return None


class _ResourceRewriter:
    """One pass over ``databricks.yml`` lines, replacing the Lakebase resource entries.

    Entries of the configured type are written back filled in; the other type's
    entries, and the Lakebase comments around them, are dropped.
    """

    def __init__(self, lines: list[str], lakebase_config: dict):
        self.lines = lines
        self.config = lakebase_config
        self.result: list[str] = []
        self.found: set[str] = set()  # config types whose entry was in the file
        self.indent: str | None = None
        self.i = 0

    def run(self) -> list[str]:
        while self.i < len(self.lines):
            self._step()
        self._add_missing_entry()
        return self.result

    def _step(self) -> None:
        line = self.lines[self.i]
        stripped = line.strip()
        if self._is_lakebase_comment(stripped):
            self._learn_indent(self.result)
            self.i += 1
            return
        for kind in (_DATABASE, _POSTGRES):
            if kind.commented.match(stripped):
                self._replace_commented_entry(kind)
                return
            if kind.active.match(stripped):
                self._replace_active_entry(kind, line)
                return
        self.result.append(line)
        self.i += 1

    def _is_lakebase_comment(self, stripped: str) -> bool:
        """A Lakebase resource comment, or a bare ``#`` line next to one."""
        if _bare(stripped) in _RESOURCE_COMMENTS:
            return True
        return stripped == "#" and self._next_to_lakebase()

    def _next_to_lakebase(self) -> bool:
        for neighbor in (self.i - 1, self.i + 1):
            if not 0 <= neighbor < len(self.lines):
                continue
            bare = _bare(self.lines[neighbor])
            if bare in _RESOURCE_COMMENTS or "database" in bare or "postgres" in bare:
                return True
        return False

    def _learn_indent(self, lines: list[str]) -> None:
        """Take the resource indent from the last entry in ``lines``, once."""
        if self.indent is not None:
            return
        for prev in reversed(lines):
            match = _RESOURCE_ENTRY_INDENT.match(prev)
            if match:
                self.indent = match.group(1)
                return

    def _replace_commented_entry(self, kind: _ResourceKind) -> None:
        self.found.add(kind.config_type)
        self._learn_indent(self.result)
        self.i += 1
        while self.i < len(self.lines) and _is_commented_body(
            self.lines[self.i].strip(), kind.commented_body_keys
        ):
            self.i += 1
        self._write_entry_if_configured(kind)

    def _replace_active_entry(self, kind: _ResourceKind, line: str) -> None:
        self.found.add(kind.config_type)
        self._learn_indent([line])
        self.i += 1
        while self.i < len(self.lines) and _is_entry_body(self.lines[self.i].strip()):
            self.i += 1
        self._write_entry_if_configured(kind)

    def _write_entry_if_configured(self, kind: _ResourceKind) -> None:
        if self.config["type"] == kind.config_type:
            indent = self.indent or _DEFAULT_RESOURCE_INDENT
            self.result.extend(_resource_lines(indent, self.config))

    def _add_missing_entry(self) -> None:
        """Append the configured entry after the last resource when the file had none.

        An autoscaling entry is only added to a Lakebase-enabled bundle, i.e. one
        that had a database entry.
        """
        wanted = self.config["type"]
        if wanted in self.found:
            return
        if wanted == "autoscaling" and _DATABASE.config_type not in self.found:
            return
        insert_idx = find_last_resource_insert_idx(self.result)
        if insert_idx is None:
            return
        self._learn_indent(self.result[:insert_idx])
        indent = self.indent or _DEFAULT_RESOURCE_INDENT
        self.result[insert_idx:insert_idx] = _resource_lines(indent, self.config)


def replace_lakebase_resource(content: str, lakebase_config: dict) -> str:
    """Update the Lakebase database/postgres resource section in databricks.yml.

    For provisioned: uncomments and fills in the database resource block,
    removes any postgres resource block.
    For autoscaling: fills in the postgres resource block with actual values,
    removes any database resource block.
    """
    lines = _ResourceRewriter(content.splitlines(), lakebase_config).run()
    return "\n".join(lines) + "\n"

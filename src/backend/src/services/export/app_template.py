"""Render the bundled Databricks App template tree into export files.

The tree under ``./templates/databricks_app`` is a CrewAI-adapted copy of
Databricks' official agent-app template. Its files carry ``{{TOKEN}}``
placeholders; :func:`render_template_files` walks the tree, leaves out what must
never ship, and substitutes the tokens the exporter built.
"""

import asyncio
import logging
from pathlib import Path
from typing import Dict, List, Mapping

import aiofiles

logger = logging.getLogger(__name__)

TEMPLATE_DIR = Path(__file__).parent / "templates" / "databricks_app"

#: OS/editor junk that must never be emitted into the exported project (and which
#: would crash the UTF-8 template read if walked).
SKIP_FILES = frozenset({".DS_Store", "Thumbs.db", ".pyc", "CLAUDE.md"})

#: Frontend deps and build artifacts: never templated or shipped — they would
#: bloat the export and could crash the UTF-8 read.
_BUILD_DIRS = frozenset({"node_modules", "dist", ".vite", "build", ".turbo"})

#: The vendored A2UI frontend is emitted VERBATIM by ``a2ui_frontend_files`` (no
#: token substitution — TS must not have {{...}} tokens rewritten), so the
#: template walk skips it to avoid a double emission.
_VERBATIM_PREFIX = "frontend/src/a2ui/"

_EXT_TYPE = {
    ".py": "python",
    ".yaml": "yaml",
    ".yml": "yaml",
    ".md": "markdown",
    ".toml": "toml",
    ".json": "json",
    ".txt": "text",
}


def file_type(rel_path: str) -> str:
    """The export ``type`` of a file, from its extension (``text`` if unknown)."""
    return _EXT_TYPE.get(Path(rel_path).suffix, "text")


def list_files(base: Path) -> List[Path]:
    """Every file under ``base``, sorted. Blocking: call it in a worker thread."""
    return sorted(path for path in base.rglob("*") if path.is_file())


def _output_path(rel: str) -> str:
    """Where a template file lands in the exported project.

    A ``*.template`` file is emitted with its ``.template`` suffix stripped. In
    particular the project manifests ship as ``app.yaml.template``,
    ``databricks.yml.template`` and ``pyproject.toml.template``, NOT under their
    literal names: the Databricks Marketplace resolver recursively scans a
    listing's source tree for app/bundle manifests, and a nested placeholder
    manifest (full of {{TOKEN}}s) makes it stall for 30s (DEADLINE_EXCEEDED).
    Storing them as ``.template`` hides them from that scan while the exported
    project still gets the real filenames.
    """
    return rel[: -len(".template")] if rel.endswith(".template") else rel


def _ships(path: Path, rel: str) -> bool:
    """Whether the template walk emits this file (see the constants above)."""
    parts = set(rel.split("/"))
    return not (
        path.name in SKIP_FILES
        or "__pycache__" in parts
        or bool(parts & _BUILD_DIRS)
        or rel.startswith(_VERBATIM_PREFIX)
    )


async def render_template_files(tokens: Mapping[str, str]) -> List[Dict[str, str]]:
    """Render every shipped template file with ``tokens`` substituted."""
    files: List[Dict[str, str]] = []
    for path in await asyncio.to_thread(list_files, TEMPLATE_DIR):
        rel = path.relative_to(TEMPLATE_DIR).as_posix()
        if not _ships(path, rel):
            continue
        try:
            async with aiofiles.open(path, "r", encoding="utf-8") as f:
                content = await f.read()
        except (UnicodeDecodeError, ValueError):
            # Non-text/binary file (e.g. .DS_Store, an image) — can't be
            # templated, so leave it out rather than crashing the export.
            logger.warning("Skipping non-text template file: %s", rel)
            continue
        for token, value in tokens.items():
            content = content.replace(token, value)
        out_rel = _output_path(rel)
        files.append({"path": out_rel, "content": content, "type": file_type(out_rel)})
    return files

"""Notebook analysis for a job's notebook tasks: parameter lines and guidance.

``get_notebook`` decodes a notebook's source and reports the lines that read
parameters, then tells the caller how to pass ``job_params`` to the job.
"""

from __future__ import annotations

from collections.abc import Mapping

from src.services.tools.databricks_jobs_utils.fields import as_object, as_objects

#: Source fragments that mark a line as parameter handling.
PARAMETER_TERMS = (
    "dbutils.widgets",
    "getargument",
    "json.loads",
    "json.load",
    "json.dumps",
    "search_id",
    "api_key",
    "params",
)
#: How many parameter lines are shown before the rest are counted.
MAX_PATTERN_LINES = 10

_SEARCH_TERMS = ("search", "gmaps", "google_maps", "pagination")
_ETL_TERMS = ("etl", "extract", "transform", "load")

_HEADER = (
    "\n    🔍 Parameter Analysis:\n"
    "\n    ⚠️  IMPORTANT: The tool will automatically wrap your parameters with key 'job_params' as a JSON string.\n"
    "    Your notebook should read this parameter and parse it, e.g.:\n"
    "    ```python\n"
    "    import json\n"
    "    job_params_str = dbutils.widgets.get('job_params')\n"
    "    params = json.loads(job_params_str)\n"
    "    ```\n"
)

_SEARCH_GUIDE = (
    "    Based on notebook name, this appears to be a search/pagination job.\n"
    "    \n"
    "    📋 Recommended parameter structure for 'job_params':\n"
    "    {\n"
    '      "search_id": "unique_identifier",\n'
    '      "search_timestamp": "2024-01-01T00:00:00",\n'
    '      "api_key": "your_api_key",\n'
    '      "max_pages": 5,\n'
    '      "search_params": {\n'
    '        "query": "search term",\n'
    '        "latitude": "47.3769",\n'
    '        "longitude": "8.5417",\n'
    '        "zoom": "14",\n'
    '        "language": "en",\n'
    '        "country": "ch"\n'
    "      }\n"
    "    }\n"
)

_ETL_GUIDE = (
    "    Based on notebook name, this appears to be an ETL job.\n"
    "    \n"
    "    📋 Common ETL parameter structure:\n"
    "    {\n"
    '      "source_path": "/path/to/source",\n'
    '      "target_path": "/path/to/target",\n'
    '      "date_range": "2024-01-01,2024-01-31",\n'
    '      "batch_size": 1000\n'
    "    }\n"
)

_GENERIC_GUIDE = (
    "    💡 General parameter guidelines:\n"
    "    - Use dict format: {'param_name': 'value'} for notebook parameters\n"
    "    - Check the notebook code for dbutils.widgets.get() calls\n"
    "    - Look for getArgument() or similar parameter retrieval functions\n"
    "    - Use 'get_notebook' action to analyze the actual code\n"
)


def notebook_tasks(job: Mapping[str, object]) -> list[Mapping[str, object]]:
    """The tasks of a job that run a notebook."""
    settings = as_object(job.get("settings"))
    return [
        task for task in as_objects(settings.get("tasks")) if "notebook_task" in task
    ]


def parameter_lines(source: str) -> list[str]:
    """Every source line that touches a parameter, numbered from 1."""
    found = []
    for line_num, line in enumerate(source.split("\n"), 1):
        if any(term in line.lower().strip() for term in PARAMETER_TERMS):
            found.append(f"Line {line_num}: {line.strip()}")
    return found


def _pattern_section(source: str) -> str:
    patterns = parameter_lines(source)
    if not patterns:
        return "\n   ℹ️  No obvious parameter patterns found\n"
    output = "\n   🔍 Found parameter-related patterns:\n"
    for pattern in patterns[:MAX_PATTERN_LINES]:
        output += f"     {pattern}\n"
    if len(patterns) > MAX_PATTERN_LINES:
        output += f"     ... and {len(patterns) - MAX_PATTERN_LINES} more\n"
    return output


def notebook_findings(source: str) -> str:
    """The content-size line and the parameter lines of one decoded notebook."""
    return (
        "   ✅ Notebook content retrieved\n"
        f"   📄 Content length: {len(source)} characters\n" + _pattern_section(source)
    )


def parameter_guidance(notebook_path: object) -> str:
    """How to pass ``job_params`` to a notebook, guessed from its path."""
    lowered = str(notebook_path).lower()
    output = _HEADER
    if any(term in lowered for term in _SEARCH_TERMS):
        return output + _SEARCH_GUIDE
    if any(term in lowered for term in _ETL_TERMS):
        return output + _ETL_GUIDE
    return output + _GENERIC_GUIDE

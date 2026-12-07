"""The tool titles the pip package knows must be the titles the seeds create.

`kasal.yml` addresses a tool's settings by its TITLE (`tool_configs` on a task
node is keyed that way), and the headless runner maps titles to tool ids with
`kasal.sdk.definitions.TOOL_TITLES`. That map is a copy, because the pip
package's SDK must import without the backend. A tool renamed in the seeds
would leave the copy pointing at a title no task uses, and the settings for it
would be dropped without an error. This test fails first.
"""

import sys
from pathlib import Path

from src.seeds.tools import tools_data

_PACKAGING = Path(__file__).resolve().parents[5] / "packaging"


def _sdk_tool_titles() -> dict[str, str]:
    if str(_PACKAGING) not in sys.path:
        sys.path.insert(0, str(_PACKAGING))
    from kasal.sdk.definitions import TOOL_TITLES

    return dict(TOOL_TITLES)


def test_sdk_tool_titles_match_the_seeded_tools():
    seeded = {str(row[0]): row[1] for row in tools_data}
    known = _sdk_tool_titles()

    assert known, "the SDK lists no tools"
    assert {tool_id: seeded.get(tool_id) for tool_id in known} == known

"""A combined multi-fact view over the largest group a view holds: the run's files are written.

A made-up model (``multi_fact_many_facts``): the facts (MAX_FACTS_PER_VIEW) share one region
dimension, and one measure sums them all. Joining the facts' names gave the combined view a name of over 255
characters, no file name may have one that long, and the headless run ended "unexpected
OSError" with nothing written.
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

import pytest

from kasal.sdk.artifacts import write_run_outputs
from tests.unit.services.tools.metric_view_utils import multi_fact_many_facts as many


@pytest.fixture(scope="module")
def answer() -> dict[str, Any]:
    return many.generate()


def test_the_writer_writes_the_runs_files(
    answer: dict[str, Any], tmp_path: Path
) -> None:
    combined = many.combined_key(answer)
    assert re.fullmatch(
        rf"multi_fact_\w+_{len(many.FACTS)}_facts_[0-9a-f]{{8}}", combined
    )
    written = write_run_outputs(
        tmp_path,
        execution={"status": "COMPLETED", "result": json.dumps(answer)},
        history=[],
        traces=[],
    )
    names = {p.name for p in written.files}
    assert {"metric_views.json", "result.json"} <= names
    assert f"{combined}.yml" in names and f"{combined}.sql" in names
    assert all(len(name) < 255 for name in names)
    deployable = json.loads((tmp_path / "metric_views.json").read_text())
    assert combined in deployable

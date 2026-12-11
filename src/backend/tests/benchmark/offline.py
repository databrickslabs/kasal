"""Run the benchmark models through the metric view generator, offline.

Offline means: the model definition is read from ``models/<name>/`` (the
generator's JSON input mode), the LLM fallback is off, and nothing is deployed
or compared. No workspace, no Power BI and no credential is needed, and
nothing is stored in the local database.

From ``src/backend``::

    .venv/bin/python -m tests.benchmark.offline            # every model
    .venv/bin/python -m tests.benchmark.offline example_sales --results /tmp/results

Each model gets ``<results>/<date>_<commit>/<model>.json``, and the folder a
``summary.md``. The records are labelled "offline, deterministic translation
only, not reconciled": they say what the rule-based translator covers, not
whether a number agrees with Power BI.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Sequence
from unittest.mock import AsyncMock, patch

BENCHMARK_DIR = Path(__file__).resolve().parent
MODELS_DIR = BENCHMARK_DIR / "models"
RESULTS_DIR = BENCHMARK_DIR / "results"
#: Results of runs with the generator's LLM fallback on (src/docs/powerbi/benchmark.md).
#: Kept apart: this driver and the offline gate read ``RESULTS_DIR`` only.
LLM_RESULTS_DIR = BENCHMARK_DIR / "results_llm"
_REPOSITORY = BENCHMARK_DIR.parents[3]
_PACKAGING = _REPOSITORY / "packaging"
if str(_PACKAGING) not in sys.path:
    sys.path.insert(0, str(_PACKAGING))

from kasal.sdk.benchmark import (  # noqa: E402 - needs the path set above
    BenchmarkRecord,
    build_record,
    write_record,
    write_summary,
)
from kasal.sdk.benchmark.recording import (  # noqa: E402 - needs the path set above
    current_commit,
    today,
)
from kasal.sdk.benchmark.report import count_line  # noqa: E402

#: The files of a model definition, by the generator argument each one fills.
DEFINITION_FILES = {
    "measures_json": "measures.json",
    "mquery_json": "mquery.json",
    "relationships_json": "relationships.json",
    "config_json": "config.json",
}
INVENTORY_FILE = "inventory.json"
#: Where the generated views would go. Nothing is deployed offline.
SCRATCH_CATALOG = "main"
SCRATCH_SCHEMA = "kasal_benchmark"


_RUN_FOLDER = re.compile(r"^\d{4}-\d{2}-\d{2}_.+")


class OfflineRunError(RuntimeError):
    """The generator could not run on a model definition."""


@dataclass(frozen=True)
class OfflineRun:
    """One model through the generator.

    Attributes:
        model: The model's folder name.
        answer: The generator's answer, parsed.
        seconds: How long the generator took.
    """

    model: str
    answer: dict[str, Any]
    seconds: float


def model_names() -> list[str]:
    """The benchmark models: every folder of ``models/`` that holds measures."""
    return sorted(
        path.name
        for path in MODELS_DIR.iterdir()
        if (path / DEFINITION_FILES["measures_json"]).is_file()
    )


def load_definition(model: str) -> dict[str, str]:
    """The generator arguments of one model, each the text of its file."""
    folder = MODELS_DIR / model
    try:
        return {
            argument: (folder / name).read_text(encoding="utf-8")
            for argument, name in DEFINITION_FILES.items()
        }
    except OSError as error:
        raise OfflineRunError(
            f"the model {model!r} is incomplete ({type(error).__name__}: "
            f"{Path(str(error.filename)).name})"
        ) from None


def load_inventory(model: str) -> dict[str, Any]:
    parsed = json.loads((MODELS_DIR / model / INVENTORY_FILE).read_text("utf-8"))
    if not isinstance(parsed, dict):
        raise OfflineRunError(f"{INVENTORY_FILE} of {model!r} is not a JSON object")
    return parsed


def _generate(model: str, **options: Any) -> OfflineRun:
    """Run the generator on one model definition with the given options."""
    from src.services.tools.uc_metric_view_generator_tool import (
        UCMetricViewGeneratorTool,
    )

    definition = load_definition(model)
    started = time.perf_counter()
    # The generator stores each run in the conversion history. A benchmark run
    # is not a conversion of anyone's model: it stores nothing.
    with patch.object(
        UCMetricViewGeneratorTool, "_save_dax_to_conversion_history", AsyncMock()
    ):
        raw = UCMetricViewGeneratorTool()._run(
            **definition,
            catalog=SCRATCH_CATALOG,
            schema_name=SCRATCH_SCHEMA,
            **options,
        )
    seconds = round(time.perf_counter() - started, 2)
    answer = json.loads(raw)
    if not isinstance(answer, dict) or set(answer) == {"error"}:
        raise OfflineRunError(f"the generator failed on {model!r}: {raw[:300]}")
    return OfflineRun(model, answer, seconds)


def generate_offline(model: str) -> OfflineRun:
    """Run the generator on one model definition, deterministic path only.

    Raises:
        OfflineRunError: the definition is incomplete or the generator
            answered with an error.
    """
    return _generate(model, use_llm_fallback=False)


def generate_llm(model: str, endpoint: str) -> OfflineRun:
    """Run the generator on one model definition with the LLM fallback on, at ``endpoint``.

    Raises:
        OfflineRunError: the definition is incomplete or the generator answered
            with an error.
    """
    return _generate(model, use_llm_fallback=True, llm_model=endpoint)


def checkout_commit() -> str | None:
    """The Kasal commit of this checkout (None when it cannot be read)."""
    return current_commit(_REPOSITORY)


def offline_record(
    model: str, *, date: str | None = None, kasal_commit: str | None = None
) -> BenchmarkRecord:
    """The benchmark record of one model's offline run."""
    run = generate_offline(model)
    return build_record(
        model=model,
        date=date or today(),
        generator=run.answer,
        kasal_commit=kasal_commit,
        llm_endpoint=None,  # LLM fallback is off: no endpoint translated anything
        inventory=load_inventory(model),
        run_time_seconds=run.seconds,
    )


def is_deterministic(folder: Path) -> bool:
    """Whether a run folder holds results of this driver: offline, no LLM.

    A folder whose results were translated with a model endpoint, or compared
    with Power BI, is not one: the offline gate compares like with like. A
    result file that cannot be read does not count against the folder.
    """
    for path in folder.glob("*.json"):
        try:
            record = json.loads(path.read_text("utf-8"))
        except (OSError, ValueError):
            continue
        if not isinstance(record, dict):
            continue
        if record.get("llm_endpoint") or record.get("run_kind") != "offline":
            return False
    return True


def latest_results(results_dir: Path = RESULTS_DIR) -> Path | None:
    """The newest run folder of ``results_dir`` that is deterministic (see
    ``is_deterministic``): the latest day, and on one day a clean commit before
    a ``-dirty`` one. ``None`` when there is none.

    Folders are ``<date>_<commit>``. Two clean commits of one day cannot be put
    in order by name: keep one folder per day.
    """
    if not results_dir.is_dir():
        return None
    runs = [
        path
        for path in results_dir.iterdir()
        if path.is_dir() and _RUN_FOLDER.match(path.name) and is_deterministic(path)
    ]
    if not runs:
        return None
    return max(
        runs,
        key=lambda path: (
            path.name.split("_", 1)[0],
            not path.name.endswith("-dirty"),
            path.name,
        ),
    )


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m tests.benchmark.offline",
        description="Run the benchmark models offline and write their results.",
    )
    parser.add_argument("models", nargs="*", help="models to run (default: all)")
    parser.add_argument("--results", type=Path, default=RESULTS_DIR)
    parser.add_argument("--date", help="YYYY-MM-DD (default: today, UTC)")
    parser.add_argument("--commit", help="Kasal commit (default: this checkout's)")
    args = parser.parse_args(argv)

    commit = args.commit or current_commit(_REPOSITORY)
    folder = None
    for model in args.models or model_names():
        record = offline_record(model, date=args.date, kasal_commit=commit)
        path = write_record(args.results, record)
        folder = path.parent
        print(f"{model}: {count_line(record)} -> {path}")
    if folder is not None:
        print(write_summary(folder))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

"""The Power BI migration benchmark: result records and the regression gate.

- ``build_record`` turns the answers of a run's tools into a ``BenchmarkRecord``;
  ``record_from_folders`` reads those answers from the folders ``kasal run`` wrote.
- ``write_record`` and ``write_summary`` write ``<results>/<date>_<commit>/``.
- ``compare`` and ``compare_runs`` are the regression gate.

Nothing here needs the backend, a workspace or Power BI. From a shell::

    python -m kasal.sdk.benchmark record <out-dir> --model <name> --results <dir>
    python -m kasal.sdk.benchmark compare <new run folder> <previous run folder>
"""

from kasal.sdk.benchmark.builder import BuildError, build_record
from kasal.sdk.benchmark.gate import (
    DEFAULT_MARGIN_POINTS,
    GateResult,
    Regression,
    compare,
    compare_runs,
)
from kasal.sdk.benchmark.record import (
    DEFAULT_BAR_PCT,
    VERDICTS,
    BenchmarkRecord,
    MeasureOutcome,
    RecordError,
)
from kasal.sdk.benchmark.recording import (
    BenchmarkRun,
    record_from_folders,
    record_runs,
    write_run_record,
)
from kasal.sdk.benchmark.report import (
    load_record,
    load_run,
    run_folder_name,
    summary_markdown,
    write_record,
    write_summary,
)
from kasal.sdk.benchmark.sources import SourceError, read_run_folder

__all__ = [
    "DEFAULT_BAR_PCT",
    "DEFAULT_MARGIN_POINTS",
    "VERDICTS",
    "BenchmarkRecord",
    "BenchmarkRun",
    "BuildError",
    "GateResult",
    "MeasureOutcome",
    "RecordError",
    "Regression",
    "SourceError",
    "build_record",
    "compare",
    "compare_runs",
    "load_record",
    "load_run",
    "read_run_folder",
    "record_from_folders",
    "record_runs",
    "run_folder_name",
    "summary_markdown",
    "write_record",
    "write_run_record",
    "write_summary",
]

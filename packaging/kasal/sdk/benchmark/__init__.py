"""The Power BI migration benchmark: result records and the regression gate.

- ``build_record`` turns the answers of a run's tools into a ``BenchmarkRecord``;
  ``record_from_folders`` reads those answers from the folders ``kasal run``
  wrote.
- ``reference_answer`` compares the deployed views with a model's reference SQL
  (``load_reference``), on a warehouse (``WarehouseSql``), in the same shape a
  Power BI comparison has.
- ``write_record`` and ``write_summary`` write ``<results>/<date>_<commit>/``.
- ``compare`` and ``compare_runs`` are the regression gate.

Nothing here needs the backend, a workspace or Power BI, except ``WarehouseSql``
when it is given a warehouse. From a shell::

    python -m kasal.sdk.benchmark record <out-dir> --model <name> --results <dir>
    python -m kasal.sdk.benchmark compare-reference <generate-dir> --deploy-dir <dir> \\
        --spec <reference_sql.yml> --warehouse-id <id> --out <file>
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
    COMPARED_WITH_POWER_BI,
    COMPARED_WITH_REFERENCE,
    DEFAULT_BAR_PCT,
    VERDICTS,
    BenchmarkRecord,
    MeasureOutcome,
    RecordError,
)
from kasal.sdk.benchmark.recording import (
    BenchmarkRun,
    load_answer,
    record_from_folders,
    record_runs,
    write_run_record,
)
from kasal.sdk.benchmark.reference import (
    ReferenceCheck,
    ReferenceSpec,
    ReferenceSpecError,
    SqlError,
    SqlRows,
    load_reference,
    parse_reference,
)
from kasal.sdk.benchmark.reference_compare import reference_answer
from kasal.sdk.benchmark.report import (
    load_record,
    load_run,
    run_folder_name,
    summary_markdown,
    write_record,
    write_summary,
)
from kasal.sdk.benchmark.sources import SourceError, read_run_folder
from kasal.sdk.benchmark.warehouse import WarehouseSql

__all__ = [
    "COMPARED_WITH_POWER_BI",
    "COMPARED_WITH_REFERENCE",
    "DEFAULT_BAR_PCT",
    "DEFAULT_MARGIN_POINTS",
    "VERDICTS",
    "BenchmarkRecord",
    "BenchmarkRun",
    "BuildError",
    "GateResult",
    "MeasureOutcome",
    "RecordError",
    "ReferenceCheck",
    "ReferenceSpec",
    "ReferenceSpecError",
    "Regression",
    "SourceError",
    "SqlError",
    "SqlRows",
    "WarehouseSql",
    "build_record",
    "compare",
    "compare_runs",
    "load_answer",
    "load_record",
    "load_reference",
    "load_run",
    "parse_reference",
    "read_run_folder",
    "record_from_folders",
    "record_runs",
    "reference_answer",
    "run_folder_name",
    "summary_markdown",
    "write_record",
    "write_run_record",
    "write_summary",
]

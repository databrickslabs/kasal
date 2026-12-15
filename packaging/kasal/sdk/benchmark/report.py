"""Write and read the result files of a benchmark run.

One run is one folder, ``<results>/<date>_<commit>/``, with one
``<model>.json`` per model and a ``summary.md`` table over all of them.
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Iterable, Mapping

from kasal.sdk.benchmark.record import NOT_TRANSLATED, BenchmarkRecord, RecordError

__all__ = [
    "SUMMARY_FILE",
    "load_record",
    "load_run",
    "run_folder_name",
    "count_line",
    "summary_markdown",
    "write_record",
    "write_summary",
]

SUMMARY_FILE = "summary.md"
_UNSAFE = re.compile(r"[^A-Za-z0-9._-]+")
_UNKNOWN = "n/a"


def _safe(name: str, fallback: str) -> str:
    return _UNSAFE.sub("_", name).strip("._") or fallback


def run_folder_name(date: str, kasal_commit: str | None) -> str:
    """``<date>_<commit>``; ``unknown`` stands for a commit that is not known."""
    return f"{_safe(date, 'undated')}_{_safe(kasal_commit or '', 'unknown')}"


def write_record(results_dir: Path, record: BenchmarkRecord) -> Path:
    """Write ``<results_dir>/<date>_<commit>/<model>.json`` and return its path."""
    folder = Path(results_dir) / run_folder_name(record.date, record.kasal_commit)
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"{_safe(record.model, 'model')}.json"
    text = json.dumps(record.to_dict(), indent=2, ensure_ascii=False)
    path.write_text(text + "\n", encoding="utf-8")
    return path


def load_record(path: Path) -> BenchmarkRecord:
    """Read one result file.

    Raises:
        RecordError: the file cannot be read or is not a benchmark record.
    """
    try:
        data = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError) as error:
        raise RecordError(f"{path} cannot be read ({type(error).__name__})") from None
    try:
        return BenchmarkRecord.from_dict(data)
    except RecordError as error:
        raise RecordError(f"{path}: {error}") from None


def load_run(folder: Path) -> dict[str, BenchmarkRecord]:
    """Every result of one run folder, ``{model: record}``.

    Raises:
        RecordError: the folder does not exist, holds no result, or one of its
            results cannot be read.
    """
    directory = Path(folder)
    if not directory.is_dir():
        raise RecordError(f"{directory} is not a folder of benchmark results")
    records = [load_record(path) for path in sorted(directory.glob("*.json"))]
    if not records:
        raise RecordError(f"{directory} holds no benchmark result (*.json)")
    return {record.model: record for record in records}


def _shown(value: object, unit: str = "") -> str:
    if value is None:
        return _UNKNOWN
    if isinstance(value, float):
        return f"{value:g}{unit}"
    return f"{value}{unit}"


def _cell(text: object) -> str:
    return str(text if text is not None else "").replace("|", "\\|").replace("\n", " ")


def _distinct(values: Iterable[str | None], none: str) -> str:
    found = sorted({value if value else none for value in values})
    return ", ".join(found)


#: Under the header of every summary: what the business figures leave out.
_BUSINESS_NOTE = (
    "Business measures leave out the classes `display` (text built for the page) "
    "and `selected_value` (a slicer reader): a metric view cannot hold them as a "
    "number. The business figures come first; the gate judges the all-measures "
    "figures."
)


def count_line(record: BenchmarkRecord) -> str:
    """The counts of one record for a console: business measures first, then all."""
    share = record.business_share_translated
    share_text = "n/a" if share is None else f"{share:g} %"
    return (
        f"business measures: {record.business_measures_in_scope} in scope, "
        f"{record.business_translated} translated ({share_text}); "
        f"all measures: {record.measures_in_scope} in scope, {record.translated} "
        f"translated, {record.untranslated} untranslated; translated exact "
        f"{_shown(record.translated_exact)}, with a stated difference "
        f"{_shown(record.translated_with_stated_difference)}, approximated "
        f"{_shown(record.translated_approximated)}"
    )


_VERSION_LABEL = re.compile(r"v(\d[\w.+-]*)")


def commit_label(kasal_commit: str | None) -> str:
    """``commit aa142b0b1``, or ``version 2.0.0`` when the wheel carried no commit."""
    if not kasal_commit:
        return "unknown"
    version = _VERSION_LABEL.fullmatch(kasal_commit)
    if version:
        return f"version {version.group(1)}"
    return f"commit {kasal_commit}"


def _header(ordered: list[BenchmarkRecord]) -> list[str]:
    return [
        "# Benchmark results",
        "",
        f"- Date: {_distinct((r.date for r in ordered), _UNKNOWN)}",
        "- Kasal build: "
        + _distinct((commit_label(r.kasal_commit) for r in ordered), "unknown"),
        "- LLM endpoint: "
        + _distinct(
            (r.llm_endpoint for r in ordered), "none (deterministic translation)"
        ),
        f"- Kind of run: {_distinct((r.label for r in ordered), _UNKNOWN)}",
        "",
        f"`{_UNKNOWN}` means the run did not produce the number. It is not zero.",
        "",
        _BUSINESS_NOTE,
        "",
    ]


def _overall_table(ordered: list[BenchmarkRecord], bar: str) -> list[str]:
    lines = [
        "| Model | Business measures | Translated | Share "
        f"| At or above {bar} % | Share at the bar "
        "| All measures | Translated | Compared "
        f"| At or above {bar} % | Share at the bar | Cells compared "
        "| Cells matching | Run time | Exact | Stated difference "
        "| Business exact | Business stated difference | Approximated "
        f"| Business approximated | Approximated at or above {bar} % |",
        "|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|",
    ]
    for record in ordered:
        lines.append(
            f"| {_cell(record.model)} "
            f"| {record.business_measures_in_scope} "
            f"| {record.business_translated} "
            f"| {_shown(record.business_share_translated, ' %')} "
            f"| {_shown(record.business_measures_at_or_above_bar)} "
            f"| {_shown(record.business_share_at_bar, ' %')} "
            f"| {record.measures_in_scope} | {record.translated} "
            f"| {_shown(record.compared)} "
            f"| {_shown(record.measures_at_or_above_bar)} "
            f"| {_shown(record.share_at_bar, ' %')} "
            f"| {_shown(record.cells_compared)} "
            f"| {_shown(record.cells_matching)} "
            f"| {_shown(record.run_time_seconds, ' s')} "
            f"| {_shown(record.translated_exact)} "
            f"| {_shown(record.translated_with_stated_difference)} "
            f"| {_shown(record.business_translated_exact)} "
            f"| {_shown(record.business_translated_with_stated_difference)} "
            f"| {_shown(record.translated_approximated)} "
            f"| {_shown(record.business_translated_approximated)} "
            f"| {_shown(record.approximated_at_or_above_bar)} |"
        )
    return lines


def _class_tables(ordered: list[BenchmarkRecord], bar: str) -> list[str]:
    lines: list[str] = []
    for record in ordered:
        lines += [
            "",
            f"## {record.model}: measures by class",
            "",
            f"| Class | Business | In scope | Translated | At or above {bar} % |",
            "|---|---|---|---|---|",
        ]
        for label, counts in record.by_class.items():
            lines.append(
                f"| {_cell(label)} | {'yes' if counts['business'] else 'no'} "
                f"| {counts['in_scope']} | {counts['translated']} "
                f"| {_shown(counts['at_or_above_bar'])} |"
            )
    return lines


def _untranslated_tables(ordered: list[BenchmarkRecord]) -> list[str]:
    lines: list[str] = []
    for record in ordered:
        missing = [m for m in record.measures if m.verdict == NOT_TRANSLATED]
        if not missing:
            continue
        lines += [
            "",
            f"## {record.model}: untranslated measures",
            "",
            "| Measure | Class | Reason |",
            "|---|---|---|",
        ]
        lines += [
            f"| {_cell(m.name)} | {_cell(m.measure_class or _UNKNOWN)} "
            f"| {_cell(m.reason)} |"
            for m in missing
        ]
    return lines


def summary_markdown(records: Mapping[str, BenchmarkRecord]) -> str:
    """The table of one run, the classes of each model, and what each could not translate."""
    ordered = [records[name] for name in sorted(records)]
    if not ordered:
        return "# Benchmark results\n\nNo result.\n"
    bars = sorted({record.bar_pct for record in ordered})
    bar = f"{bars[0]:g}" if len(bars) == 1 else "/".join(f"{b:g}" for b in bars)
    lines = _header(ordered) + _overall_table(ordered, bar)
    lines += _class_tables(ordered, bar) + _untranslated_tables(ordered)
    return "\n".join(lines) + "\n"


def write_summary(folder: Path) -> Path:
    """Write ``summary.md`` over every result in ``folder`` and return its path."""
    path = Path(folder) / SUMMARY_FILE
    path.write_text(summary_markdown(load_run(folder)), encoding="utf-8")
    return path

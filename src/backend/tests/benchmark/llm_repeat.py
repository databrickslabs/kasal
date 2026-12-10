"""Repeat-run gate: the LLM path run twice on one model must translate the same measures.

A model's translated set should not depend on the run. Two runs of the same definition, with
the LLM fallback on at the same endpoint, are compared by the names of the measures in the
generated views; the gate fails when the sets differ. The difference is printed by name, with the
side it is on, so the cause can be read off the run (batch composition, a decline, a refused
answer).

Opt-in: it calls a live model endpoint (default ``databricks-claude-sonnet-4-5``), and it is not
part of the unit suite. The model call goes through ``LLMManager``, which needs the workspace's
credentials and model catalogue: those exist in an in-process ``kasal run`` (the procedure in
``src/docs/powerbi/benchmark.md``), not in a bare Python process. The probe below says so when
the endpoint does not answer, rather than letting two empty runs agree. From ``src/backend``::

    .venv/bin/python -m tests.benchmark.llm_repeat                  # example_sales, sales_returns_sample
    .venv/bin/python -m tests.benchmark.llm_repeat example_sales --endpoint databricks-claude-sonnet-4-5

Exit status 0 when every model's two runs translate the same measures, 1 otherwise, 2 when a run
could not be made (the endpoint is unreachable, the generator failed).

The comparison (``compare_translated``) is a pure function; the unit tests use it on made-up names.
"""

from __future__ import annotations

import argparse
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable, Sequence

from tests.benchmark.offline import (
    LLM_RESULTS_DIR,
    OfflineRunError,
    checkout_commit,
    generate_llm,
    load_inventory,
)

from kasal.sdk.benchmark import build_record, write_record, write_summary
from kasal.sdk.benchmark.record import NOT_TRANSLATED
from kasal.sdk.benchmark.recording import today

DEFAULT_MODELS = ("example_sales", "sales_returns_sample")
DEFAULT_ENDPOINT = "databricks-claude-sonnet-4-5"
#: The gate's written verdict, beside the records of the first run.
VERDICT_FILE = "repeat_gate.txt"


@dataclass(frozen=True)
class RepeatVerdict:
    """The comparison of two runs of one model.

    Attributes:
        model: The model's folder name.
        first: Names translated by the first run.
        second: Names translated by the second run.
    """

    model: str
    first: frozenset[str]
    second: frozenset[str]

    @property
    def only_first(self) -> tuple[str, ...]:
        return tuple(sorted(self.first - self.second))

    @property
    def only_second(self) -> tuple[str, ...]:
        return tuple(sorted(self.second - self.first))

    @property
    def same(self) -> bool:
        return not self.only_first and not self.only_second

    def line(self) -> str:
        """One line for the console and the verdict file."""
        if self.same:
            return (
                f"{self.model}: same {len(self.first)} translated measures in both runs"
            )
        return (
            f"{self.model}: DIFFERENT ({len(self.first)} then {len(self.second)} translated); "
            f"only in the first run: {list(self.only_first)}; "
            f"only in the second run: {list(self.only_second)}"
        )


def translated_names(measures: Iterable[Any]) -> frozenset[str]:
    """The names of the measures a record counts as translated (any verdict but not translated).

    ``measures`` are the record's ``MeasureOutcome`` objects (``name`` and ``verdict``).
    """
    return frozenset(
        m.name for m in measures if getattr(m, "verdict", None) != NOT_TRANSLATED
    )


def compare_translated(
    model: str, first: Iterable[str], second: Iterable[str]
) -> RepeatVerdict:
    """The repeat-run comparison of one model: the two sets of translated names."""
    return RepeatVerdict(model, frozenset(first), frozenset(second))


def probe_endpoint(endpoint: str) -> None:
    """Raise ``OfflineRunError`` unless the endpoint answers one short call.

    The generator's LLM step fails open (a failed call leaves the measure untranslated), so a
    dead endpoint would give two empty runs that agree. The probe makes that case a failure.
    """
    import asyncio

    from src.services.llm.manager import LLMManager

    try:
        result = asyncio.run(
            LLMManager.completion_with_usage(
                messages=[{"role": "user", "content": "Reply with the word ok."}],
                model=endpoint,
                temperature=0.0,
                max_tokens=8,
            )
        )
    except Exception as error:  # the endpoint is unreachable or refused the call
        raise OfflineRunError(
            f"the endpoint {endpoint!r} did not answer ({type(error).__name__}); the LLM "
            "call needs the workspace credentials and model catalogue of an in-process "
            "`kasal run` (see the module docstring)"
        ) from None
    if not (result or {}).get("content"):
        raise OfflineRunError(f"the endpoint {endpoint!r} answered with no content")


def _translated_of_run(model: str, endpoint: str) -> tuple[frozenset[str], Any]:
    run = generate_llm(model, endpoint)
    record = build_record(
        model=model,
        date=today(),
        generator=run.answer,
        kasal_commit=checkout_commit(),
        llm_endpoint=endpoint,
        inventory=load_inventory(model),
        run_time_seconds=run.seconds,
    )
    return translated_names(record.measures), record


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m tests.benchmark.llm_repeat",
        description="Run the LLM path twice per model and compare the translated measures.",
    )
    parser.add_argument(
        "models",
        nargs="*",
        help="models (default: example_sales, sales_returns_sample)",
    )
    parser.add_argument("--endpoint", default=DEFAULT_ENDPOINT)
    parser.add_argument("--results", type=Path, default=LLM_RESULTS_DIR)
    args = parser.parse_args(argv)

    models = args.models or list(DEFAULT_MODELS)
    verdicts: list[RepeatVerdict] = []
    folder: Path | None = None
    try:
        probe_endpoint(args.endpoint)
        for model in models:
            first, record = _translated_of_run(model, args.endpoint)
            second, _ = _translated_of_run(model, args.endpoint)
            verdict = compare_translated(model, first, second)
            verdicts.append(verdict)
            print(verdict.line())
            folder = write_record(args.results, record).parent
    except OfflineRunError as error:
        print(f"the repeat run could not be made: {error}", file=sys.stderr)
        return 2
    if folder is not None:
        (folder / VERDICT_FILE).write_text(
            "\n".join(v.line() for v in verdicts) + "\n", encoding="utf-8"
        )
        print(write_summary(folder))
    return 0 if all(v.same for v in verdicts) else 1


if __name__ == "__main__":
    raise SystemExit(main())

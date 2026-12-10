"""The exact round of the LLM fallback over one view: families, answer checks, retries.

``dax_llm_fallback.translate_batch_with_llm`` hands its candidates here. The round

1. sends them as families (``dax_llm_families``): dependency-first, grouped by the facts they
   read and the base measures they share, capped; each prompt lists the ``MEASURE()`` names the
   family reads and the measures it reads that have no translation;
2. passes every answer through the guards of ``dax_llm_fallback._apply_parsed`` and then two
   more checks: in a batch, no filter borrowed from another measure of the call
   (``llm_batch_filter_check``), and the shape test (``dax_llm_shape_tests``). A refused answer is
   undone and the measure asked once more ALONE, with the reason (and the failing case) named; a
   second refusal keeps the measure a gap with that reason;
3. routes the declines (``dax_llm_decline_routes``): the requirement the model named is kept in
   the reason, and where Kasal has a route for it the measure is offered once more with the
   route's building block.

The endpoint call and the answer parser live in ``dax_llm_fallback`` (imported lazily: that
module imports this one).
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
from collections import OrderedDict
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field

from .data_classes import TranslationResult
from .dax_llm_decline_retry import RetryBudget, retry_declines
from .dax_llm_decline_retry import restore as _restore
from .dax_llm_decline_retry import snapshot as _snapshot
from .dax_llm_decline_routes import RouteInfo, parse_needs, route_declines
from .dax_llm_families import build_families, family_references
from .dax_llm_prompt_builders import _build_batch_user_prompt
from .dax_llm_shape_tests import shape_test
from .llm_answer_checks import KnownNames
from .llm_batch_filter_check import borrowed_filter_violation

logger = logging.getLogger(__name__)

REJECTED = "LLM translation rejected: "
_RUN_CACHE_MAX = 128


def _key(m: TranslationResult) -> str:
    return m.original_name.strip().lower()


@dataclass
class BatchRound:
    """One view's exact round (module docstring). ``apply``: ``_apply_parsed`` with the view's
    guards bound; ``base_names`` / ``original_to_snake`` are updated in place."""

    table_key: str
    model: str
    table_context: str
    feedback: dict | None
    domain_context: str
    time_intel_enabled: bool
    measure_dax: Mapping[str, str] | None
    known_names: KnownNames | None
    apply: Callable[..., None]
    base_names: set[str]
    original_to_snake: dict[str, str]
    batch_size: int
    approximate: bool = False
    # One measure alone, for what the batch answer left out (``translate_with_llm``).
    translate_one: (
        Callable[[TranslationResult, set[str]], Awaitable[TranslationResult]] | None
    ) = None
    run_cache: OrderedDict = field(default_factory=OrderedDict)
    needs: dict[str, dict[str, str]] = field(default_factory=dict)
    retry_budget: RetryBudget = field(default_factory=RetryBudget)
    newly_translated: set[str] = field(default_factory=set)
    accepted_sql: dict[str, str] = field(default_factory=dict)
    stats: dict[str, int] = field(
        default_factory=lambda: {
            "borrowed": 0,
            "shape_failed": 0,
            "shape_passed": 0,
            "retried": 0,
        }
    )

    # -- what the checks read ------------------------------------------------------------------
    def _cache_key(self, m: TranslationResult) -> str:
        text = (m.dax_expression or "") + "\x00" + self.table_context
        return hashlib.sha256(text.encode()).hexdigest()[:16]

    def _rule_sql(self) -> dict[str, str]:
        """The rules' SQL of the view's measures, by Power BI name."""
        return dict(getattr(self.known_names, "measure_sql", None) or {})

    def _sql_by_view_name(self) -> dict[str, str]:
        out = {
            self.original_to_snake[name].lower(): sql
            for name, sql in self._rule_sql().items()
            if name in self.original_to_snake and sql
        }
        out.update(self.accepted_sql)
        return out

    def _check(
        self, m: TranslationResult, family: list[TranslationResult]
    ) -> tuple[str, str]:
        """(the reason an accepted answer is refused, the case for the retry); ("", "") when it
        stands."""
        neighbours = [
            o.dax_expression for o in family if o is not m and o.dax_expression
        ]
        if neighbours:
            borrowed = borrowed_filter_violation(
                m.dax_expression,
                m.sql_expr or "",
                neighbours,
                self.measure_dax,
                self._rule_sql(),
            )
            if borrowed:
                self.stats["borrowed"] += 1
                return borrowed, (
                    f"{borrowed}. Translate ONLY this measure's own DAX: no filter of another "
                    "measure applies to it."
                )
        outcome = shape_test(
            m.dax_expression,
            m.sql_expr or "",
            fact=self.table_key,
            measure_dax=self.measure_dax,
            measure_sql=self._sql_by_view_name(),
            fact_columns=getattr(self.known_names, "fact", None),
            windowed=bool(m.removed_context or m.window_spec),
        )
        if outcome.failed:
            self.stats["shape_failed"] += 1
            return outcome.detail, outcome.case
        if outcome.status == "passed":
            self.stats["shape_passed"] += 1
        return "", ""

    def _settle(
        self,
        m: TranslationResult,
        family: list[TranslationResult],
        before: Mapping[str, object],
        answer: Mapping[str, object] | None,
    ) -> tuple[str, str]:
        """After an answer was applied: record a decline's requirement, or check an accepted
        answer and undo it when a check refuses it."""
        if not m.is_translatable:
            needs = parse_needs(answer)
            if needs:
                self.needs[_key(m)] = needs
            return "", ""
        reason, case = self._check(m, family)
        if reason:
            _restore(m, before)
            m.skip_reason = f"{REJECTED}{reason}"
            logger.warning(
                "[DAX_LLM] refused the answer for %s: %s", m.original_name, reason
            )
            return reason, case
        self.accepted_sql[m.measure_name.lower()] = m.sql_expr or ""
        return "", ""

    # -- calls ---------------------------------------------------------------------------------
    async def ask(
        self,
        batch: list[TranslationResult],
        notes: Mapping[str, str] | None = None,
        retry: bool = True,
    ) -> None:
        """One call for ``batch`` (cache hits first), each answer applied and checked; a refused
        answer is asked once more alone when ``retry``."""
        from . import dax_llm_fallback as fallback

        refused: list[tuple[TranslationResult, str, str]] = []
        need: list[TranslationResult] = []
        for m in batch:
            cached = None if notes else self.run_cache.get(self._cache_key(m))
            if cached is None:
                need.append(m)
                continue
            before = _snapshot(m)
            self.apply(m, cached)
            reason, case = self._settle(m, [m], before, cached)
            if reason:
                refused.append((m, reason, case))
        singles: list[TranslationResult] = []
        if need:
            snap = set(self.base_names)
            listed, missing = family_references(
                need, snap, self.original_to_snake, self.measure_dax
            )
            prompt = _build_batch_user_prompt(
                need,
                snap,
                self.table_context,
                self.feedback,
                self.domain_context,
                self.time_intel_enabled,
                notes=notes,
                references=listed,
                untranslated_reads=missing,
            )
            response = await fallback._call_llm(
                prompt,
                fallback._SYSTEM_PROMPT_BATCH,
                self.model,
                max_tokens=min(len(need) * 400 + 800, 16000),
            )
            parsed = fallback._parse_batch_response(response.get("content") or "")
            if parsed is None:
                logger.warning(
                    "[DAX_LLM] batch response unparseable for %s; per-measure for %d measure(s)",
                    self.table_key,
                    len(need),
                )
                singles = list(need)
            else:
                by_name = {
                    str(a.get("measure_name", "")).strip().lower(): a for a in parsed
                }
                for m in need:
                    found = by_name.get(_key(m))
                    if found is None:
                        singles.append(m)
                        continue
                    if not notes:
                        if len(self.run_cache) >= _RUN_CACHE_MAX:
                            self.run_cache.popitem(last=False)
                        self.run_cache[self._cache_key(m)] = found
                    before = _snapshot(m)
                    self.apply(m, found, response.get("usage", {}) or {})
                    reason, case = self._settle(m, need, before, found)
                    if reason:
                        refused.append((m, reason, case))
        if singles:
            refused += await self._singles(singles, batch)
        await self._retry_alone(refused, retry)

    async def _singles(
        self, measures: list[TranslationResult], family: list[TranslationResult]
    ) -> list[tuple[TranslationResult, str, str]]:
        """Measures the batch answer left out: one call each (``translate_with_llm``)."""
        one = self.translate_one
        if one is None:
            return []
        befores = [_snapshot(m) for m in measures]
        await asyncio.gather(*(one(m, set(self.base_names)) for m in measures))
        out = []
        for m, before in zip(measures, befores):
            reason, case = self._settle(
                m, [m], before, self.run_cache.get(self._cache_key(m))
            )
            if reason:
                out.append((m, reason, case))
        return out

    async def _retry_alone(
        self, refused: list[tuple[TranslationResult, str, str]], retry: bool
    ) -> None:
        for m, reason, case in refused:
            if not retry:
                m.skip_reason = f"{REJECTED}{reason} (after one retry)"
                continue
            self.stats["retried"] += 1
            await self.ask(
                [m],
                notes={m.original_name: f"PREVIOUS ANSWER REFUSED: {case}"},
                retry=False,
            )

    def _merge(self, measures: list[TranslationResult]) -> None:
        for m in measures:
            if m.is_translatable:
                self.newly_translated.add(_key(m))
                self.base_names.add(m.measure_name)
                self.original_to_snake[m.original_name] = m.measure_name

    async def _ask_route(
        self, chunk: list[TranslationResult], notes: dict[str, str]
    ) -> None:
        await self.ask(chunk, notes=notes)

    async def run(self, candidates: list[TranslationResult]) -> set[str]:
        """The round over ``candidates`` (module docstring). Returns the lower-case Power BI
        names translated."""
        families = build_families(
            candidates,
            self.table_key,
            getattr(self.known_names, "other_facts", None) or (),
            cap=self.batch_size,
        )
        logger.info(
            "[DAX_LLM] %d measure(s) of %s in %d famil%s",
            len(candidates),
            self.table_key,
            len(families),
            "y" if len(families) == 1 else "ies",
        )
        for family in families:
            await self.ask(family)
            self._merge(family)
        info = RouteInfo(
            translated=self.original_to_snake,
            fact_columns=getattr(self.known_names, "fact", None),
            table_context=self.table_context,
            time_intel_enabled=self.time_intel_enabled,
            approximate=bool(self.approximate),
            view_names=frozenset(self.base_names),
        )
        await route_declines(
            candidates, self.needs, info, self._ask_route, self.batch_size
        )
        # One more exact offer, alone, to each declined measure that is not structural
        # (dax_llm_decline_retry): the translations of this round are in base_names by now.
        self._merge(candidates)
        recovered = await retry_declines(
            candidates, self.needs, self.ask, self.retry_budget
        )
        if recovered:
            self._merge(candidates)
        self.stats["declined_recovered"] = recovered
        if any(self.stats.values()):
            logger.info(
                "[DAX_LLM] answer checks for %s: %s", self.table_key, self.stats
            )
        return self.newly_translated

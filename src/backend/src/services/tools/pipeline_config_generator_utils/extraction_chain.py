"""The Power BI extraction chain of a config-gen run (API 1-4 and their fallbacks).

Mixed into ``PipelineConfigGeneratorTool``. API 1 and 2 (relationships, measures) are XMLA
fetches retried once with a Service Principal token. API 3 reads the model: the Admin
Scanner, then Fabric TMDL, then the Admin Scanner again with a Service Principal token, each
filling only what is still missing. The measures fall back to the admin scan, the DAX-quality
guard retries a degraded extraction, and API 4 reads the report definition. Every step
leaves its result on the ``ConfigGenRun``; a failure is a warning, never an abort.
"""

import logging
from collections.abc import Callable
from typing import TYPE_CHECKING, Optional

from src.services.tools.pipeline_config_generator_utils.credentials import (
    PbiCredential,
    sp_admin_credential,
    sp_data_credential,
)
from src.services.tools.pipeline_config_generator_utils.extraction_outcome import (
    model_definition_warning,
)
from src.services.tools.pipeline_config_generator_utils.extraction_steps import (
    MEASURES,
    RELATIONSHIPS,
    XmlaStep,
    fetch_report_definition,
    measures_from_admin_tables,
    resolve_report_id,
)
from src.services.tools.pipeline_config_generator_utils.measure_quality import (
    dax_quality,
    degraded_dax_message,
    is_degraded,
)
from src.services.tools.pipeline_config_generator_utils.run_state import ConfigGenRun

# The tool's logger, as ``extraction_steps`` does: the run logs as one stream.
logger = logging.getLogger("src.services.tools.pipeline_config_generator_tool")


class PbiExtractionMixin:
    """API 1-4 with their fallback chains; the tool provides ``_resolve_token``."""

    if TYPE_CHECKING:

        @staticmethod
        def _resolve_token(*, credential: PbiCredential, label: str) -> str: ...

    def _sp_data_token(self, run: ConfigGenRun) -> Optional[str]:
        """Lazily mint, once per run, a Service Principal token for the data path."""
        inputs = run.inputs
        if not inputs.client_secret:
            return None
        cache = run.sp_data_token_cache
        if "tok" not in cache:
            try:
                cache["tok"] = self._resolve_token(
                    credential=sp_data_credential(inputs), label="data-SP-fallback"
                )
            except Exception as e:
                logger.warning(
                    "[PipelineConfigGen] SP data-token fallback failed: %s",
                    e,
                    exc_info=True,
                )
                cache["tok"] = None
        return cache["tok"]

    def _extract_pbi_artifacts(self, run: ConfigGenRun) -> None:
        """Run API 1-4 and their fallbacks, leaving the raw artifacts on ``run``."""
        self._extract_relationships_and_measures(run)
        self._scan_admin_model(run)
        self._measures_from_admin_scan(run)
        self._guard_measure_dax(run)
        self._resolve_report(run)

    def _extract_relationships_and_measures(self, run: ConfigGenRun) -> None:
        """API 1 (relationships) and API 2 (measures and DAX), both XMLA."""
        run.relationships = self._fetch_with_sp_fallback(
            run,
            RELATIONSHIPS,
            lambda token: run.gen.extract_relationships(
                token, run.workspace_id, run.dataset_id
            ),
        )
        # Measure DAX feeds switch_decompositions / filter_sets / measure_resolutions,
        # so the SP fallback matters most here.
        run.measures = self._fetch_with_sp_fallback(
            run,
            MEASURES,
            lambda token: run.gen.extract_measures(
                token, run.workspace_id, run.dataset_id
            ),
        )

    def _fetch_with_sp_fallback(
        self, run: ConfigGenRun, step: XmlaStep, fetch: Callable[[str], list[dict]]
    ) -> list[dict]:
        """Run one XMLA fetch; on failure retry once with the Service Principal token.

        The Execute Queries / XMLA endpoints are often rejected for Service Account
        (ROPC) tokens. Each fetch already retries a transient failure. Returns ``[]``
        when every attempt fails and records why in ``run.warnings`` and, under
        ``step.noun``, in ``run.failed`` (``extraction_outcome`` decides what that means).
        """
        label, noun = step.label, step.noun
        try:
            logger.info("[PipelineConfigGen] %s...", step.start)
            rows = fetch(run.token)
            logger.info("[PipelineConfigGen]   → %s %s", len(rows), noun)
            return rows
        except Exception as e:
            logger.warning("[PipelineConfigGen] %s failed: %s", label, e, exc_info=True)
            sp_tok = self._sp_data_token(run)
            if not sp_tok:
                run.failed[noun] = f"{label} failed: {e}"
                run.warnings.append(run.failed[noun])
                return []
            try:
                logger.info(
                    "[PipelineConfigGen] %s: retrying with Service Principal...",
                    step.tag,
                )
                rows = fetch(sp_tok)
                logger.info(
                    "[PipelineConfigGen]   → %s %s (SP fallback)", len(rows), noun
                )
                return rows
            except Exception as e2:
                msg = f"{label} failed (SA + SP): {e2}"
                logger.warning("[PipelineConfigGen] %s", msg, exc_info=True)
                run.warnings.append(msg)
                run.failed[noun] = msg
                return []

    def _scan_admin_model(self, run: ConfigGenRun) -> None:
        """API 3: Admin Scanner, then Fabric TMDL, then an SP Admin Scanner retry."""
        self._scan_admin_tables(run)
        self._fallback_fabric_tmdl(run)
        self._fallback_admin_scanner_sp(run)

    def _scan_admin_tables(self, run: ConfigGenRun) -> None:
        """Admin Scanner (workspace scan). Not fatal: it rejects Service Account tokens."""
        logger.info("[PipelineConfigGen] API 3: Admin Scanner (workspace scan)...")
        try:
            run.scan_result = run.gen.trigger_admin_scan(
                run.admin_token, run.workspace_id
            )
            run.admin_tables = run.gen.parse_admin_tables(
                run.scan_result, dataset_id=run.dataset_id
            )
            if run.admin_tables:
                run.admin_tables_source = "admin scanner"
            run.expressions = run.gen.parse_admin_expressions(
                run.scan_result, dataset_id=run.dataset_id
            )
            if run.expressions:
                run.expressions_source = "admin scanner"
            logger.info(
                "[PipelineConfigGen]   → %s tables, %s shared expressions (admin scanner)",
                len(run.admin_tables),
                len(run.expressions),
            )
        except Exception as e:
            msg = f"API 3 (Admin Scanner) failed: {e}"
            logger.warning("[PipelineConfigGen] %s", msg, exc_info=True)
            run.warnings.append(msg)

    def _fetch_model_tmdl(self, run: ConfigGenRun) -> list[dict] | None:
        """The model's TMDL parts (Fabric getDefinition; a transient failure is asked again).

        Asked once per run. A failure is never silent: it is a warning, and when it may pass
        on a rerun also ``run.tmdl_failure``, which makes the answer ``degraded``.
        """
        inputs = run.inputs
        run.tmdl_tried = True
        token = run.gen.get_fabric_token(
            inputs.tenant_id,
            inputs.client_id,
            inputs.client_secret,
            username=inputs.username,
            password=inputs.password,
        )
        fetched = run.gen.fetch_tmdl(token, run.workspace_id, run.dataset_id)
        if fetched.parts:
            return list(fetched.parts)
        msg = model_definition_warning(
            fetched.reason or "no definition parts", fetched.transient
        )
        logger.warning("[PipelineConfigGen] %s", msg)
        run.warnings.append(msg)
        if fetched.transient:
            run.tmdl_failure = fetched.reason
        return None

    def _fallback_fabric_tmdl(self, run: ConfigGenRun) -> None:
        """Fabric TMDL fills whichever of tables or expressions is still missing.

        Each tier only fills what is still empty; it never overwrites a good result
        from an earlier tier.
        """
        if run.model_complete():
            return
        logger.info(
            "[PipelineConfigGen] Admin scan tables/expressions incomplete — trying Fabric TMDL fallback..."
        )
        try:
            tmdl_parts = self._fetch_model_tmdl(run)
            if not tmdl_parts:
                return
            run.tmdl_parts = tmdl_parts
            run.fill_gaps(
                "Fabric TMDL",
                lambda: run.gen.parse_tmdl_to_admin_tables(
                    tmdl_parts, dataset_id=run.dataset_id
                ),
                lambda: run.gen.parse_tmdl_expressions(tmdl_parts),
            )
            logger.info(
                "[PipelineConfigGen]   → %s tables, %s shared expressions (Fabric TMDL)",
                len(run.admin_tables),
                len(run.expressions),
            )
        except Exception as e:
            msg = f"Fabric TMDL fallback failed: {e}"
            logger.warning("[PipelineConfigGen] %s", msg, exc_info=True)
            run.warnings.append(msg)

    def _fallback_admin_scanner_sp(self, run: ConfigGenRun) -> None:
        """Retry the Admin Scanner with an SP token, when an admin secret exists.

        Covers a workspace that is not Fabric-enabled, where TMDL is unavailable
        and a Service Account cannot use the Admin Scanner.
        """
        inputs = run.inputs
        if run.model_complete() or not inputs.admin_client_secret:
            return
        logger.info(
            "[PipelineConfigGen] Tables/expressions still incomplete — retrying Admin Scanner with Service Principal..."
        )
        try:
            sp_admin_token = self._resolve_token(
                credential=sp_admin_credential(inputs), label="admin-SP-fallback"
            )
            run.scan_result = run.gen.trigger_admin_scan(
                sp_admin_token, run.workspace_id
            )
            run.fill_gaps(
                "SP fallback",
                lambda: run.gen.parse_admin_tables(
                    run.scan_result, dataset_id=run.dataset_id
                ),
                lambda: run.gen.parse_admin_expressions(
                    run.scan_result, dataset_id=run.dataset_id
                ),
            )
            logger.info(
                "[PipelineConfigGen]   → %s tables, %s shared expressions (SP fallback)",
                len(run.admin_tables),
                len(run.expressions),
            )
        except Exception as e:
            msg = f"Service Principal Admin Scanner fallback failed: {e}"
            logger.warning("[PipelineConfigGen] %s", msg, exc_info=True)
            run.warnings.append(msg)

    def _measures_from_admin_scan(self, run: ConfigGenRun) -> None:
        """If API 1+2 returned no measures, take them from the admin scan."""
        if run.measures or not run.admin_tables:
            return
        logger.info(
            "[PipelineConfigGen] Extracting measures from admin scan (XMLA fallback)..."
        )
        run.measures.extend(measures_from_admin_tables(run.admin_tables))
        logger.info(
            "[PipelineConfigGen]   → %s measures from admin scan", len(run.measures)
        )

    def _guard_measure_dax(self, run: ConfigGenRun) -> None:
        """DAX-quality guard: retry a degraded extraction, then warn loudly.

        Measure extraction can "succeed" with bare column references instead of
        DAX. The downstream pipeline then emits plausible but wrong measures, so the
        run is never quietly shipped as good.
        """
        with_real, total = dax_quality(run.measures)
        if is_degraded(with_real, total):
            logger.warning(
                "[PipelineConfigGen] DAX-quality guard: only %s/%s measures have real DAX — attempting re-extraction via SP + DAX INFO path",
                with_real,
                total,
            )
            # The DMV / Execute Queries path can return bare DAX for some token
            # types or under throttling, so retry with the SP data token.
            retry_tok = self._sp_data_token(run) or run.token
            try:
                retried = run.gen.extract_measures(
                    retry_tok, run.workspace_id, run.dataset_id
                )
                r_real, r_total = dax_quality(retried)
                if r_real > with_real:
                    logger.info(
                        "[PipelineConfigGen]   → re-extraction improved DAX: %s/%s (was %s/%s)",
                        r_real,
                        r_total,
                        with_real,
                        total,
                    )
                    run.measures = retried
                    with_real, total = r_real, r_total
            except Exception as e:
                logger.warning(
                    "[PipelineConfigGen] DAX re-extraction failed: %s", e, exc_info=True
                )
        run.with_real_dax = with_real
        run.dax_degraded = is_degraded(with_real, total)
        if run.dax_degraded:
            msg = degraded_dax_message(with_real, total)
            logger.error("[PipelineConfigGen] %s", msg)
            run.warnings.append(msg)
        else:
            logger.info(
                "[PipelineConfigGen] DAX-quality OK: %s/%s measures carry real DAX",
                with_real,
                total,
            )

    def _resolve_report(self, run: ConfigGenRun) -> None:
        """API 4: report definition (PBIR visual bindings), auto-discovering report_id.

        The visual bindings carry the full measure DAX, so running without one
        silently degrades measure quality.
        """
        resolve_report_id(run)
        if not run.report_id:
            return
        fetch_report_definition(run, run.report_id)
        # Business-usage signal: which page/visual each measure is drawn on. Same
        # PBIR parts API 4 already fetched, no extra call. Never fatal.
        try:
            from src.services.powerbi.visual_usage import derive_visual_usage_index

            run.visual_usage_index = derive_visual_usage_index(run.report_def)
            logger.info(
                "[PipelineConfigGen]   → visual usage for %s field(s)",
                len(run.visual_usage_index),
            )
        except Exception as e:
            logger.warning(
                "[PipelineConfigGen] Visual usage extraction failed: %s",
                e,
                exc_info=True,
            )

"""What a Power BI call that kept failing means for the run's answer.

Every call is retried on a transient failure (``services/powerbi/http_retry``).
One that still fails used to leave an empty input behind and a line in
``warnings``; the run then completed on a model that was only partly read, and
its numbers (measures in scope, views, translated measures) looked like those
of the whole model.

Three outcomes, by what depends on the input:

- **error**: nothing is generated. *Relationships* are structural: joins,
  measure allocation and cross-table measures are derived from them, and there
  is no second source for them. A model whose relationships could not be read
  must not be processed as if it had none. A call that worked and returned no
  rows is a model without relationships, and is not a failure. *Measures* that
  could be read neither through the query API nor from the scan leave nothing
  to convert.
- **degraded**: the answer is returned and names the input under ``degraded``,
  so a caller can tell a complete extraction from a partial one.
  ``table_sources``: neither the Admin Scanner, the Fabric definition nor the
  service-principal retry gave a table's Power Query. Those tiers are the
  documented fallbacks for one another and stay as they are; only when all of
  them come back empty is the model incomplete (the metric view generator would
  build views only for the tables that hold measures).
  ``model_definition``: the model's TMDL definition (Fabric getDefinition) kept
  failing in a way that may pass (throttled, a server error, an operation that
  failed or timed out) after it was asked again. The config is then missing the
  calculated columns, fiscal calendars and measure descriptions only the TMDL
  carries; a definition that is not available at all (a workspace that is not
  Fabric-enabled, no permission) is a warning, as it will not change on a rerun.
- **warning**: everything else. A failed tier next to a successful one, measures
  taken from the scan instead of the query API, a report definition that is not
  available, an optional enrichment that did not apply.
"""

from collections.abc import Mapping, Sequence

RELATIONSHIPS = "relationships"
MEASURES = "measures"
TABLE_SOURCES = "table_sources"
MODEL_DEFINITION = "model_definition"
_DETAIL_CHARS = 300


def extraction_error(
    failed: Mapping[str, str], measures: Sequence[object]
) -> str | None:
    """The error to return instead of an answer, or ``None``.

    Args:
        failed: Input name -> the last failure of the call that reads it, for
            each call that failed with every credential and after the retries.
        measures: The measures the run holds after its fallbacks.
    """
    detail = failed.get(RELATIONSHIPS)
    if detail is not None:
        return (
            "The model's relationships could not be read from Power BI: the call "
            "kept failing after it was retried. Nothing was generated, because "
            "joins, measure allocation and cross-table measures are derived from "
            "the relationships, and the result would describe a model without "
            "them. Run it again; if it keeps failing, check that the non-admin "
            "credential may run queries on the dataset. "
            f"Detail: {detail[:_DETAIL_CHARS]}"
        )
    detail = failed.get(MEASURES)
    if detail is not None and not measures:
        return (
            "The model's measures could not be read from Power BI: the call kept "
            "failing after it was retried, and the model scan held none either. "
            "Nothing was generated. Run it again; if it keeps failing, check that "
            "the non-admin credential may run queries on the dataset. "
            f"Detail: {detail[:_DETAIL_CHARS]}"
        )
    return None


def degraded_inputs(
    admin_tables: object, model_definition_failure: str = ""
) -> list[str]:
    """The inputs that are missing from an answer that is returned all the same.
    ``model_definition_failure``: why the TMDL could not be read, when that may pass."""
    missing = [] if admin_tables else [TABLE_SOURCES]
    return missing + ([MODEL_DEFINITION] if model_definition_failure else [])


def model_definition_warning(reason: str, transient: bool) -> str:
    """The warning for a model definition (TMDL) that could not be read."""
    what = (
        "kept failing after it was asked again"
        if transient
        else "is not available to this credential (is the workspace Fabric-enabled?)"
    )
    return (
        f"The model's definition (TMDL) {what}: the config has no calculated columns, "
        "fiscal calendars or measure descriptions from it"
        + (" — run it again" if transient else "")
        + f". Detail: {' '.join(reason.split())[:_DETAIL_CHARS]}"
    )

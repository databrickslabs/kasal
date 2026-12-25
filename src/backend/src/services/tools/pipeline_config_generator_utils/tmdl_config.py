"""The config keys only the model definition carries: date tables, calculated columns and
their column kinds (TMDL and the Admin Scanner), fiscal calendars, measure formats.

The tool runs each step fail-open; these functions only read and write.
"""

from src.services.tools.pipeline_config_generator_utils.run_state import ConfigGenRun


def harvest_tmdl_signals(run: ConfigGenRun, config: dict) -> None:
    """Read the TMDL parts: date tables and column kinds into ``config``; calculated
    columns, fiscal calendars and measure metadata onto ``run``."""
    from src.services.tools.metric_view_utils.tmdl_enrichment import (
        detect_fiscal_calendar_tables,
        extract_calculated_columns_from_tmdl,
        extract_column_kinds_from_tmdl,
        extract_date_tables_from_tmdl,
        harvest_measure_metadata_from_tmdl,
    )

    # Marked date tables (dataCategory: Time): dimensions, not facts, to the
    # multi-fact grouping (multi_fact_dimensions.py).
    date_tables = extract_date_tables_from_tmdl(run.tmdl_parts)
    if date_tables:
        config["date_tables"] = date_tables

    run.calculated_columns = extract_calculated_columns_from_tmdl(run.tmdl_parts)
    # The kinds of the columns those formulas read (the Admin Scanner adds its own).
    tmdl_kinds = extract_column_kinds_from_tmdl(
        run.tmdl_parts, run.calculated_columns.keys()
    )
    if tmdl_kinds:
        config["calculated_column_kinds"] = tmdl_kinds
    run.fiscal_calendars = detect_fiscal_calendar_tables(
        run.tmdl_parts, run.calculated_columns
    )
    run.measure_metadata = harvest_measure_metadata_from_tmdl(run.tmdl_parts)


def merge_scanned_columns(run: ConfigGenRun, config: dict) -> None:
    """The Admin Scanner's calculated columns join ``run.calculated_columns`` (TMDL keeps
    precedence per table), and its column kinds ``config['calculated_column_kinds']``.
    """
    from src.services.powerbi.scan_calculated_columns import (
        merge_calculated_columns,
        scan_calculated_columns,
        scan_column_kinds,
    )

    scanned = scan_calculated_columns(run.scan_result, run.dataset_id)
    if not scanned:
        return
    run.calculated_columns = merge_calculated_columns(run.calculated_columns, scanned)
    kinds = scan_column_kinds(
        run.scan_result, run.calculated_columns.keys(), run.dataset_id
    )
    if kinds:  # the scan's kind wins over TMDL's for a column both describe
        merged = dict(config.get("calculated_column_kinds") or {})
        for table, by_column in kinds.items():
            merged[table] = {**merged.get(table, {}), **by_column}
        config["calculated_column_kinds"] = merged


def apply_tmdl_signals(run: ConfigGenRun, config: dict) -> None:
    """Write what the model definition gave into ``config``: calculated columns (S6), the
    PBI formatString of each measure, and the fiscal calendar tables (S9)."""
    if run.calculated_columns:  # S6
        config["calculated_columns"] = run.calculated_columns
    if run.measure_metadata:  # display format from the PBI formatString
        from src.services.tools.metric_view_utils.tmdl_enrichment import (
            pbi_format_strings_from_harvest,
        )

        config["measure_format_strings"] = pbi_format_strings_from_harvest(
            run.measure_metadata
        )
    if run.fiscal_calendars:  # S9
        _stamp_fiscal_calendars(run.fiscal_calendars, config)


def _stamp_fiscal_calendars(fiscal_calendars: dict, config: dict) -> None:
    time_dimension = config.setdefault("time_dimension", {})
    if isinstance(time_dimension, dict) and "pbi_period_format" not in time_dimension:
        time_dimension["pbi_period_format"] = "date_to_fiscper"
        time_dimension["fiscal_calendar_tables"] = sorted(fiscal_calendars.keys())
    config["fiscal_calendar_tables"] = {
        tbl: info.get("indicators", []) for tbl, info in fiscal_calendars.items()
    }

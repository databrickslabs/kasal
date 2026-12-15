"""Read mode without the loop: a column Delta refuses gets its physical name in DDL and YAML.

b42bfe833 names a column Delta refuses (``Time Period``) physically (``time_period``) in the DDL
and in every reference, from one map (``column_renames``) built over the views' known columns.
Its first pass took the names of an embedded table from an explicit ``mquery_expressions``
argument, which the generator never passes (it reads the M from the config's
``table_mquery_expressions``), and without the reconciliation loop no column was ever probed.
So the live run emitted ``Time Period`` and the materialized view failed with
DELTA_INVALID_CHARACTERS_IN_COLUMN_NAMES (Selector_Time_Period, Mapping_KBI_*, CRI_Performance).

The columns read off the DDL (``declared_layer_columns``) now feed the same map, exactly as the
columns the loop probes do.
"""

from types import SimpleNamespace

from src.services.tools.metric_view_utils.mquery_parser import MQueryParser
from src.services.tools.metric_view_utils.pipeline import MetricViewPipeline
from src.services.tools.metric_view_utils.source_layer_check import (
    check_source_layer_references,
)
from src.services.tools.uc_metric_view_generator_utils.pipeline_run import (
    declared_layer_columns,
)

from .test_source_layer_physical_names import EMBEDDED_M

MQUERY = [
    {"table_name": "Plant", "transpiled_sql": EMBEDDED_M, "validation_passed": "Yes"}
]
CONFIG = {
    "read_from_source_layer": True,
    "table_mquery_expressions": {"Plant": EMBEDDED_M},
}


def _pipeline(source_columns: dict | None) -> MetricViewPipeline:
    pipeline = MetricViewPipeline(
        mapping=[],
        mquery_tables=MQueryParser().parse_json(MQUERY),
        config=dict(CONFIG),
        source_columns=source_columns,
    )
    pipeline.run()
    pipeline.emit_all_yaml(catalog="tgt", schema="ucmv")
    return pipeline


def _declared() -> dict:
    parsed = SimpleNamespace(
        mquery_tables=MQueryParser().parse_json(MQUERY), scan_data={}
    )
    return declared_layer_columns(parsed, dict(CONFIG))


def test_the_declared_columns_carry_the_embedded_names():
    assert _declared()["Plant"] == ["Plant Name", "KBI (Value)"]


def test_without_columns_the_refused_name_reaches_the_ddl():
    """The bug as it was: nothing renames, and the check names the column."""
    pipeline = _pipeline(None)
    assert pipeline.column_renames == {}
    report = check_source_layer_references({}, pipeline.source_layer_views)
    assert any("Plant Name" in p for p in report["source_layer"])


def test_with_declared_columns_the_ddl_exposes_physical_names():
    pipeline = _pipeline(_declared())
    assert pipeline.column_renames["Plant"] == {
        "plant name": "plant_name",
        "kbi (value)": "kbi_value",
    }
    ddl = pipeline.source_layer_views["Plant"]["ddl"]
    assert "`plant name` AS plant_name" in ddl
    report = check_source_layer_references({}, pipeline.source_layer_views)
    assert report["source_layer"] == []

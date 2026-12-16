"""Power BI source -> DAX / SQL / UC Metrics: the measure is not lost on the way.

Live, the DAX output was silently wrong: the connector built each KPI from the
parser's base formula only (filters=[]), and the DAX path regenerated DAX from
that, so ``CALCULATE([CFR_Actual]*[OT_Actual], ...)`` came out as
``SUM(table[[CFR_Actual]*[OT_Actual]])`` with its filters gone. The measure
names were stripped of punctuation, and every UC Metrics measure was put under
the source table of the first one.
"""

from unittest.mock import patch

from src.services.converters.base.connectors import ConnectorType
from src.services.converters.base.models import KPI, KPIDefinition
from src.services.converters.formats.powerbi import PowerBIConnector
from src.services.converters.pipeline import ConversionPipeline, OutboundFormat

DIFOT = "CALCULATE ( [CFR_Actual] * [OT_Actual], KEEPFILTERS ( Dim[Flag] = 1 ) )"


def _kpi(name, dax, source, sql=None, home="Measures"):
    kpi = KPI(
        description=name,
        technical_name=name.lower().replace(" ", "_"),
        formula="[CFR_Actual]*[OT_Actual]",
        source_table=source,
    )
    kpi._advanced_parsing = {
        "transpiled_sql": sql,
        "is_transpilable": bool(sql),
        "transpilability_reason": None if sql else "no pattern",
        "measure_name": name,
        "dax_expression": dax,
        "home_table": home,
    }
    return kpi


def _definition(*kpis):
    return KPIDefinition(description="d", technical_name="d", kpis=list(kpis))


def test_powerbi_to_dax_emits_the_original_expression_and_name():
    definition = _definition(_kpi("DIFOT_Actual (%)", DIFOT, "FT_Orders"))
    out = ConversionPipeline()._convert_to_format(
        definition, OutboundFormat.DAX, {}, inbound_type=ConnectorType.POWERBI
    )
    assert out == [
        {
            "name": "DIFOT_Actual (%)",
            "expression": DIFOT,
            "description": None,
            "table": "Measures",
        }
    ]


def test_powerbi_to_sql_keeps_the_original_name_for_display():
    definition = _definition(
        _kpi("Sales volume in bottles(M)", "SUM(F[v])", "F", "SUM(`v`)")
    )
    out = ConversionPipeline()._convert_to_format(
        definition, OutboundFormat.SQL, {}, inbound_type=ConnectorType.POWERBI
    )
    assert out[0]["name"] == "Sales volume in bottles(M)"


def test_powerbi_to_uc_metrics_one_source_per_table():
    definition = _definition(
        _kpi(
            "Tgt_sum",
            "SUM(FT_Target[target_value])",
            "FT_Target",
            "SUM(`target_value`)",
        ),
        _kpi("Sales volume in bottles(M)", "SUM(FT_PE009[v])", "FT_PE009", "SUM(`v`)"),
        _kpi("QFS", "SUM(FT_QSE[x])", "FT_QSE"),  # a gap
    )
    yaml = ConversionPipeline()._convert_to_format(
        definition,
        OutboundFormat.UC_METRICS,
        {"catalog": "cat", "schema": "sch"},
        inbound_type=ConnectorType.POWERBI,
    )
    docs = [d for d in yaml.split("\n---\n")]
    assert len(docs) == 3
    by_source = {
        next(ln for ln in d.splitlines() if ln.startswith("source:")): d for d in docs
    }
    tgt = by_source["source: cat.sch.FT_Target"]
    assert "SUM(`target_value`)" in tgt and "SUM(`v`)" not in tgt
    pe = by_source["source: cat.sch.FT_PE009"]
    # an identifier-safe name, the original kept as the comment
    assert "- name: sales_volume_in_bottles_m\n" in pe
    assert "# Sales volume in bottles(M)" in pe
    assert "# GAP: QFS" in by_source["source: cat.sch.FT_QSE"]


@patch.object(PowerBIConnector, "_execute_dax_query")
def test_connector_keeps_the_original_measure(mock_execute):
    connector = PowerBIConnector(
        semantic_model_id="m", group_id="w", access_token="t", use_system_schema=False
    )
    connector._connected = True
    mock_execute.return_value = [
        {
            "[Name]": "DIFOT_Actual (%)",
            "[Table]": "Measures",
            "[Expression]": DIFOT,
            "[IsHidden]": False,
        }
    ]
    kpi = connector.extract_measures()[0]
    assert kpi._advanced_parsing["measure_name"] == "DIFOT_Actual (%)"
    assert kpi._advanced_parsing["dax_expression"] == DIFOT
    assert kpi._advanced_parsing["home_table"] == "Measures"

"""A combined (two-fact) view is compared on one of its facts; its base measures are not."""

from src.services.tools.metric_view_utils.reconciliation.mapping import (
    load_mapping_dict,
)
from src.services.tools.metric_view_utils.reconciliation.mapping_assembly import (
    assemble_mappings,
)

KEY = "combined_factsales_facttarget"
YAML = """version: '1.1'
source: cat.sch.src_combined_factsales_facttarget
dimensions:
  - name: region
    expr: source.Region
  - name: fiscper
    expr: source.CalMonth
measures:
  - name: attainment
    expr: SUM(source.Amount) / NULLIF(SUM(source.Budget), 0)
  - name: budget_total
    expr: SUM(source.Budget)
"""
RESOLVED = {
    KEY: [
        {
            "measure_name": "attainment",
            "original_name": "Attainment",
            "dax_expression": "DIVIDE(SUM(FactSales[Amount]), SUM(FactTarget[Budget]))",
        }
    ]
}
MODEL = {"dataset_id": "ds", "workspace_id": "ws"}


def _assemble(pbi_fact_by_view):
    return assemble_mappings(
        {KEY: YAML},
        RESOLVED,
        {KEY: "cat.sch.combined_factsales_facttarget"},
        {},
        MODEL,
        pbi_fact_by_view=pbi_fact_by_view,
    )


def test_combined_view_is_bound_to_its_first_fact_and_compares_only_translated_measures():
    mappings, gaps = _assemble({KEY: "FactSales"})
    assert gaps == {}
    mapping = load_mapping_dict(mappings[KEY])
    assert mapping.binding.pbi_fact_table == "FactSales"
    assert mapping.binding.ucmv_table == "cat.sch.combined_factsales_facttarget"
    # budget_total reads the second fact's column: it is not compared against FactSales
    assert [m.ucmv_measure for m in mapping.measures] == ["attainment"]


def test_without_a_binding_the_view_keeps_its_own_key_and_base_measures():
    mappings, _ = _assemble({})
    mapping = load_mapping_dict(mappings[KEY])
    assert mapping.binding.pbi_fact_table == KEY
    assert "budget_total" in [m.ucmv_measure for m in mapping.measures]

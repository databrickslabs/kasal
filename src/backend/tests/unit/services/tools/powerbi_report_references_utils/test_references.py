"""Tests for powerbi_report_references_utils.references: the measures, tables and columns a visual references."""

import json

from src.services.tools.powerbi_report_references_utils.references import (
    deep_search_references,
    extract_from_container_objects,
    extract_from_data_transforms,
    extract_from_expression,
    extract_from_projections,
    extract_from_prototype_query,
    extract_from_query_definition,
    extract_visual_references,
)


class TestExtractVisualReferences:

    def test_empty_visuals_returns_empty(self):
        result = extract_visual_references([])
        assert result == []

    def test_visual_with_no_config_returns_entry(self):
        visual = {
            "id": "v1",
            "page_id": "p1",
            "type": "card",
            "name": "V1",
            "config": {},
        }
        result = extract_visual_references([visual])
        assert len(result) == 1
        assert result[0]["visual_id"] == "v1"
        assert result[0]["measures"] == []
        assert result[0]["tables"] == []

    def test_visual_with_query_definition_measures(self):
        config = {
            "visual": {
                "queryDefinition": {
                    "from": [{"entity": "Sales"}],
                    "select": [{"measure": {"property": "Total Revenue"}}],
                }
            }
        }
        visual = {
            "id": "v1",
            "page_id": "p1",
            "type": "card",
            "name": "V1",
            "config": config,
        }
        result = extract_visual_references([visual])
        assert "Total Revenue" in result[0]["measures"]
        assert "Sales" in result[0]["tables"]

    def test_visual_with_string_config_parsed(self):
        config_dict = {"visual": {"queryDefinition": {"from": [], "select": []}}}
        config_str = json.dumps(config_dict)
        visual = {
            "id": "v2",
            "page_id": "p1",
            "type": "card",
            "name": "V2",
            "config": config_str,
        }
        result = extract_visual_references([visual])
        assert len(result) == 1
        assert result[0]["visual_id"] == "v2"

    def test_multiple_visuals(self):
        visuals = [
            {
                "id": f"v{i}",
                "page_id": "p1",
                "type": "card",
                "name": f"V{i}",
                "config": {},
            }
            for i in range(3)
        ]
        result = extract_visual_references(visuals)
        assert len(result) == 3


class TestExtractFromQueryDefinition:

    def test_empty_query_def(self):
        measures, tables, columns = set(), set(), set()
        extract_from_query_definition({}, measures, tables, columns)
        assert measures == set()
        assert tables == set()

    def test_from_clause_populates_tables(self):
        query_def = {"from": [{"entity": "Sales"}, {"entity": "Date"}]}
        measures, tables, columns = set(), set(), set()
        extract_from_query_definition(query_def, measures, tables, columns)
        assert "Sales" in tables
        assert "Date" in tables

    def test_select_clause_populates_measures(self):
        query_def = {"select": [{"measure": {"property": "Total Revenue"}}]}
        measures, tables, columns = set(), set(), set()
        extract_from_query_definition(query_def, measures, tables, columns)
        assert "Total Revenue" in measures

    def test_select_clause_populates_columns(self):
        query_def = {"select": [{"column": {"property": "Region", "entity": "Sales"}}]}
        measures, tables, columns = set(), set(), set()
        extract_from_query_definition(query_def, measures, tables, columns)
        assert "Region" in columns
        assert "Sales" in tables


class TestExtractFromContainerObjects:

    def test_empty_container_objects(self):
        measures, tables, columns = set(), set(), set()
        extract_from_container_objects({}, measures, tables, columns)
        assert measures == set()

    def test_extracts_measure_from_expression(self):
        container_objects = {
            "filter": [
                {
                    "properties": {
                        "filter": {"expr": {"Measure": {"Property": "Revenue"}}}
                    }
                }
            ]
        }
        measures, tables, columns = set(), set(), set()
        extract_from_container_objects(container_objects, measures, tables, columns)
        assert "Revenue" in measures

    def test_non_list_value_skipped(self):
        container_objects = {"config": "not a list"}
        measures, tables, columns = set(), set(), set()
        extract_from_container_objects(container_objects, measures, tables, columns)
        assert measures == set()


class TestExtractFromProjections:

    def test_empty_projections(self):
        measures, tables, columns = set(), set(), set()
        extract_from_projections({}, measures, tables, columns)
        assert measures == set()

    def test_values_role_adds_measure(self):
        projections = {"Values": [{"queryRef": "Sales.Revenue"}]}
        measures, tables, columns = set(), set(), set()
        extract_from_projections(projections, measures, tables, columns)
        assert "Sales" in tables
        assert "Revenue" in measures

    def test_category_role_adds_column(self):
        projections = {"Category": [{"queryRef": "Date.Year"}]}
        measures, tables, columns = set(), set(), set()
        extract_from_projections(projections, measures, tables, columns)
        assert "Date" in tables
        assert "Year" in columns

    def test_field_with_measure_property(self):
        projections = {
            "Values": [
                {
                    "field": {
                        "Measure": {
                            "Property": "Total Sales",
                            "Expression": {"SourceRef": {"Entity": "FactSales"}},
                        }
                    }
                }
            ]
        }
        measures, tables, columns = set(), set(), set()
        extract_from_projections(projections, measures, tables, columns)
        assert "Total Sales" in measures
        assert "FactSales" in tables

    def test_field_with_column_property(self):
        projections = {
            "Category": [
                {
                    "field": {
                        "Column": {
                            "Property": "Region",
                            "Expression": {"SourceRef": {"Entity": "DimGeography"}},
                        }
                    }
                }
            ]
        }
        measures, tables, columns = set(), set(), set()
        extract_from_projections(projections, measures, tables, columns)
        assert "Region" in columns
        assert "DimGeography" in tables

    def test_non_list_role_skipped(self):
        projections = {"Values": "not a list"}
        measures, tables, columns = set(), set(), set()
        extract_from_projections(projections, measures, tables, columns)
        assert measures == set()

    def test_query_ref_without_dot_skipped(self):
        projections = {"Values": [{"queryRef": "NoDotHere"}]}
        measures, tables, columns = set(), set(), set()
        extract_from_projections(projections, measures, tables, columns)
        assert measures == set()
        assert tables == set()


class TestExtractFromPrototypeQuery:

    def test_empty_prototype_query(self):
        measures, tables, columns = set(), set(), set()
        extract_from_prototype_query({}, measures, tables, columns)
        assert measures == set()

    def test_from_clause_populates_tables(self):
        pq = {"From": [{"Entity": "Sales", "Name": "s"}], "Select": []}
        measures, tables, columns = set(), set(), set()
        extract_from_prototype_query(pq, measures, tables, columns)
        assert "Sales" in tables

    def test_select_measure_ref(self):
        pq = {
            "From": [{"Entity": "Sales", "Name": "s"}],
            "Select": [
                {
                    "Measure": {
                        "Property": "Total Revenue",
                        "Expression": {"SourceRef": {"Source": "s"}},
                    },
                    "Name": "Sales.Total Revenue",
                }
            ],
        }
        measures, tables, columns = set(), set(), set()
        extract_from_prototype_query(pq, measures, tables, columns)
        assert "Total Revenue" in measures
        assert "Sales" in tables

    def test_select_column_ref(self):
        pq = {
            "From": [{"Entity": "Date", "Name": "d"}],
            "Select": [
                {
                    "Column": {
                        "Property": "Year",
                        "Expression": {"SourceRef": {"Source": "d"}},
                    },
                    "Name": "Date.Year",
                }
            ],
        }
        measures, tables, columns = set(), set(), set()
        extract_from_prototype_query(pq, measures, tables, columns)
        assert "Year" in columns
        assert "Date" in tables

    def test_lowercase_from_and_select_supported(self):
        pq = {
            "from": [{"entity": "Fact", "name": "f"}],
            "select": [{"Measure": {"Property": "Metric"}}],
        }
        measures, tables, columns = set(), set(), set()
        extract_from_prototype_query(pq, measures, tables, columns)
        assert "Fact" in tables
        assert "Metric" in measures

    def test_entity_directly_in_source_ref(self):
        pq = {
            "From": [],
            "Select": [
                {
                    "Measure": {
                        "Property": "Metric",
                        "Expression": {"SourceRef": {"Entity": "DirectEntity"}},
                    }
                }
            ],
        }
        measures, tables, columns = set(), set(), set()
        extract_from_prototype_query(pq, measures, tables, columns)
        assert "DirectEntity" in tables


class TestExtractFromDataTransforms:

    def test_empty_data_transforms(self):
        measures, tables, columns = set(), set(), set()
        extract_from_data_transforms({}, measures, tables, columns)
        assert tables == set()

    def test_selects_with_table_field(self):
        dt = {
            "selects": [{"displayName": "Sales.Revenue", "queryName": "Sales.Revenue"}]
        }
        measures, tables, columns = set(), set(), set()
        extract_from_data_transforms(dt, measures, tables, columns)
        assert "Sales" in tables
        assert "Revenue" in columns

    def test_query_metadata_binding_projections(self):
        dt = {
            "selects": [{"displayName": "T1.Col1", "queryName": "T1.Col1"}],
            "queryMetadata": {
                "Binding": {"Primary": {"Groupings": [{"Projections": [0]}]}}
            },
        }
        measures, tables, columns = set(), set(), set()
        extract_from_data_transforms(dt, measures, tables, columns)
        assert "T1" in tables

    def test_projection_index_out_of_range(self):
        dt = {
            "selects": [{"displayName": "T1.Col1"}],
            "queryMetadata": {
                "Binding": {
                    "Primary": {
                        "Groupings": [{"Projections": [99]}]  # index > len(selects)
                    }
                }
            },
        }
        measures, tables, columns = set(), set(), set()
        # Should not raise
        extract_from_data_transforms(dt, measures, tables, columns)

    def test_selects_without_dot_skipped(self):
        dt = {"selects": [{"displayName": "NoDot", "queryName": "NoDot"}]}
        measures, tables, columns = set(), set(), set()
        extract_from_data_transforms(dt, measures, tables, columns)
        assert tables == set()


class TestExtractFromExpression:

    def test_empty_expr(self):
        measures, tables, columns = set(), set(), set()
        extract_from_expression({}, measures, tables, columns)
        assert measures == set()

    def test_non_dict_ignored(self):
        measures, tables, columns = set(), set(), set()
        extract_from_expression("not a dict", measures, tables, columns)
        assert measures == set()

    def test_measure_extracted(self):
        expr = {"Measure": {"Property": "Revenue"}}
        measures, tables, columns = set(), set(), set()
        extract_from_expression(expr, measures, tables, columns)
        assert "Revenue" in measures

    def test_column_extracted_with_source(self):
        expr = {
            "Column": {
                "Property": "Region",
                "Expression": {"SourceRef": {"Entity": "Sales"}},
            }
        }
        measures, tables, columns = set(), set(), set()
        extract_from_expression(expr, measures, tables, columns)
        assert "Region" in columns
        assert "Sales" in tables

    def test_nested_dict_recursed(self):
        expr = {"outer": {"Measure": {"Property": "NestedMeasure"}}}
        measures, tables, columns = set(), set(), set()
        extract_from_expression(expr, measures, tables, columns)
        assert "NestedMeasure" in measures

    def test_list_values_recursed(self):
        expr = {"items": [{"Measure": {"Property": "ListMeasure"}}]}
        measures, tables, columns = set(), set(), set()
        extract_from_expression(expr, measures, tables, columns)
        assert "ListMeasure" in measures


class TestDeepSearchReferences:

    def test_empty_obj(self):
        measures, tables, columns = set(), set(), set()
        deep_search_references({}, measures, tables, columns)
        assert measures == set()

    def test_entity_key_adds_table(self):
        obj = {"entity": "SalesTable"}
        measures, tables, columns = set(), set(), set()
        deep_search_references(obj, measures, tables, columns)
        assert "SalesTable" in tables

    def test_measure_key_adds_measure(self):
        obj = {"measure": "Revenue"}
        measures, tables, columns = set(), set(), set()
        deep_search_references(obj, measures, tables, columns)
        assert "Revenue" in measures

    def test_column_key_adds_column(self):
        obj = {"column": "Region"}
        measures, tables, columns = set(), set(), set()
        deep_search_references(obj, measures, tables, columns)
        assert "Region" in columns

    def test_queryref_with_dot(self):
        obj = {"queryRef": "Sales.Revenue"}
        measures, tables, columns = set(), set(), set()
        deep_search_references(obj, measures, tables, columns)
        assert "Sales" in tables
        assert "Revenue" in columns

    def test_displayname_with_dot(self):
        obj = {"displayName": "Sales.Revenue"}
        measures, tables, columns = set(), set(), set()
        deep_search_references(obj, measures, tables, columns)
        assert "Sales" in tables

    def test_underscore_entity_skipped(self):
        obj = {"entity": "_internal"}
        measures, tables, columns = set(), set(), set()
        deep_search_references(obj, measures, tables, columns)
        assert tables == set()

    def test_nested_list_recursed(self):
        obj = [{"entity": "NestedTable"}]
        measures, tables, columns = set(), set(), set()
        deep_search_references(obj, measures, tables, columns)
        assert "NestedTable" in tables

    def test_max_depth_prevents_infinite_recursion(self):
        # Build deeply nested structure
        obj: dict = {}
        current = obj
        for _ in range(20):
            current["nested"] = {}
            current = current["nested"]
        current["entity"] = "DeepTable"

        measures, tables, columns = set(), set(), set()
        # Should not raise RecursionError
        deep_search_references(obj, measures, tables, columns, depth=0)

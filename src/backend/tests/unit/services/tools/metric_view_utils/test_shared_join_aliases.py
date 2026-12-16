"""Two Power BI tables that share one join alias (C_Dim_Plant and Dim_Plant are both
``dim_plant``): the dimensions of a join are the table's it reads, and a column only the other
table has gets a join of its own in read mode (live round 3: FIELD_NOT_FOUND plant_desc).
"""

from types import SimpleNamespace

from src.services.tools.metric_view_utils.data_classes import (
    MetricViewSpec,
    TableInfo,
    TranslationResult,
)
from src.services.tools.metric_view_utils.join_detector import JoinDetector
from src.services.tools.metric_view_utils.shared_join_aliases import (
    join_table,
    split_shared_alias,
    tables_by_alias,
)
from src.services.tools.metric_view_utils.source_layer_binding import (
    bind_metric_views,
    binding_report_lines,
)

PLANT_COLUMNS = ["plant", "city", "plant_txtmd"]
JKM = {
    "C_Dim_Plant": {
        "alias": "dim_plant",
        "join_key": "plant",
        "dim_columns": ["plant", "plant_desc"],
    },
    "Dim_Plant": {
        "alias": "dim_plant",
        "join_key": "plant",
        "dim_columns": PLANT_COLUMNS,
    },
}


def _table(name, source, group_by=(), is_fact=True):
    return TableInfo(
        table_name=name,
        source_table=source,
        aggregate_columns=[{"name": "v", "source_col": "v"}] if is_fact else [],
        group_by_columns=list(group_by),
        calculated_columns=[],
        is_fact=is_fact,
        full_sql="",
    )


def _measure(name, sql):
    return TranslationResult(
        measure_name=name,
        original_name=name,
        sql_expr=sql,
        is_translatable=True,
        skip_reason="",
        dax_expression="",
        confidence="high",
        category="dax",
    )


def _spec(joins, dims, measures=()):
    return MetricViewSpec(
        fact_table_key="fact_pe002",
        source_table="cat.sch.pe002",
        view_name="fact_pe002",
        comment="",
        joins=joins,
        dimensions=dims,
        measures=list(measures),
        untranslatable=[],
    )


class TestJoinTable:
    def test_alias_of_one_table(self):
        jkm = {"Dim_X": {"alias": "dim_x"}}
        assert join_table({"name": "dim_x"}, jkm) == "Dim_X"
        assert join_table({"name": "other"}, jkm) is None

    def test_pinned_table_wins(self):
        join = {"name": "dim_plant", "_pbi_table": "Dim_Plant", "source": "x.y.z"}
        assert join_table(join, JKM) == "Dim_Plant"

    def test_placeholder_source_names_the_table(self):
        """The config generator's enrichment join reads <catalog>.<schema>.<snake of table>."""
        join = {"name": "dim_plant", "source": "cat.sch.dim_plant"}
        assert join_table(join, JKM) == "Dim_Plant"
        join = {"name": "dim_plant", "source": "cat.sch.c_dim_plant"}
        assert join_table(join, JKM) == "C_Dim_Plant"

    def test_raw_source_names_the_table(self):
        raw = {"C_Dim_Plant": "prod.md.c_plant", "Dim_Plant": "prod.md.plant"}
        assert join_table(
            {"name": "dim_plant", "source": "prod.md.plant"}, JKM, raw
        ) == ("Dim_Plant")

    def test_nothing_tells_them_apart_first_table_as_before(self):
        assert join_table({"name": "dim_plant", "source": "(SELECT 1)"}, JKM) == (
            "C_Dim_Plant"
        )

    def test_tables_by_alias_keeps_map_order(self):
        assert tables_by_alias(JKM) == {"dim_plant": ["C_Dim_Plant", "Dim_Plant"]}


class TestDimensionsOfASharedAlias:
    def test_enrichment_join_gets_the_dimensions_of_its_own_table(self):
        """Before: the join to Dim_Plant got C_Dim_Plant's plant_desc (first in the map)."""
        tables = {"fact": _table("fact", "cat.sch.fact", ["plant"])}
        detector = JoinDetector(tables, {"join_key_map": JKM})
        join = {
            "name": "dim_plant",
            "source": "cat.sch.dim_plant",
            "join_on": "source.plant = dim_plant.plant",
        }
        names = [d["name"] for d in detector.get_dim_dimensions([join], tables["fact"])]
        assert names == PLANT_COLUMNS

    def test_detector_joins_an_alias_once(self):
        """Both tables key on the fact's plant: one join, the first table's, as before."""
        tables = {
            "fact": _table("fact", "cat.sch.fact", ["plant"]),
            "C_Dim_Plant": _table("C_Dim_Plant", "cat.sch.plant", is_fact=False),
            "Dim_Plant": _table("Dim_Plant", "cat.sch.plant", is_fact=False),
        }
        detector = JoinDetector(tables, {"join_key_map": JKM})
        joins = detector.detect("fact", [], tables["fact"])
        assert [(j["name"], j["_pbi_table"]) for j in joins] == [
            ("dim_plant", "C_Dim_Plant")
        ]
        names = [d["name"] for d in detector.get_dim_dimensions(joins, tables["fact"])]
        assert names == ["plant", "plant_desc"]

    def test_unshared_alias_unchanged(self):
        tables = {"fact": _table("fact", "cat.sch.fact", ["k"])}
        jkm = {"Dim_X": {"alias": "dim_x", "join_key": "k", "dim_columns": ["a"]}}
        detector = JoinDetector(tables, {"join_key_map": jkm})
        dims = detector.get_dim_dimensions(
            [{"name": "dim_x", "source": "anything"}], tables["fact"]
        )
        assert [d["expr"] for d in dims] == ["dim_x.a"]


VIEWS = {
    "C_Dim_Plant": "tgt.ucmv.src_c_dim_plant",
    "Dim_Plant": "tgt.ucmv.src_dim_plant",
}
CANDIDATES = {
    "C_Dim_Plant": frozenset({"plant", "plant_desc"}),
    "Dim_Plant": frozenset(PLANT_COLUMNS),
}
JOIN = {
    "name": "dim_plant",
    "source": VIEWS["Dim_Plant"],
    "join_on": "source.plant = dim_plant.plant",
}


class TestSplitSharedAlias:
    def test_column_only_the_other_table_has_gets_its_own_join(self):
        spec = _spec(
            [dict(JOIN)],
            [
                {"name": "city", "expr": "dim_plant.city"},
                {"name": "plant_desc", "expr": "dim_plant.plant_desc"},
            ],
            [
                _measure(
                    "n", "COUNT(DISTINCT dim_plant.plant_desc) + 0 * dim_plant.city"
                )
            ],
        )
        out, joins, split = split_shared_alias(
            spec, spec.joins, "dim_plant", "Dim_Plant", CANDIDATES, VIEWS
        )
        assert split.added == {"c_dim_plant": "C_Dim_Plant"}
        assert not split.unresolved
        added = joins[-1]
        assert added["source"] == VIEWS["C_Dim_Plant"]
        assert added["join_on"] == "source.plant = c_dim_plant.plant"
        assert [d["expr"] for d in out.dimensions] == [
            "dim_plant.city",
            "c_dim_plant.plant_desc",
        ]
        assert out.measures[0].sql_expr == (
            "COUNT(DISTINCT c_dim_plant.plant_desc) + 0 * dim_plant.city"
        )
        # the input is not changed
        assert spec.dimensions[1]["expr"] == "dim_plant.plant_desc"
        assert len(spec.joins) == 1

    def test_nothing_to_split_when_the_target_has_every_column(self):
        spec = _spec([dict(JOIN)], [{"name": "city", "expr": "dim_plant.city"}])
        out, joins, split = split_shared_alias(
            spec, spec.joins, "dim_plant", "Dim_Plant", CANDIDATES, VIEWS
        )
        assert out is spec and joins == spec.joins
        assert not split.added and not split.unresolved

    def test_other_table_without_a_view_is_named(self):
        spec = _spec([dict(JOIN)], [{"name": "d", "expr": "dim_plant.plant_desc"}])
        _out, joins, split = split_shared_alias(
            spec,
            spec.joins,
            "dim_plant",
            "Dim_Plant",
            CANDIDATES,
            {"Dim_Plant": VIEWS["Dim_Plant"]},
        )
        assert len(joins) == 1
        assert "has no source-layer view" in split.unresolved["dim_plant.plant_desc"]

    def test_other_table_without_the_join_key_is_named(self):
        candidates = {**CANDIDATES, "C_Dim_Plant": frozenset({"plant_desc"})}
        spec = _spec([dict(JOIN)], [{"name": "d", "expr": "dim_plant.plant_desc"}])
        _out, joins, split = split_shared_alias(
            spec, spec.joins, "dim_plant", "Dim_Plant", candidates, VIEWS
        )
        assert len(joins) == 1
        assert "lacks the join key (plant)" in split.unresolved["dim_plant.plant_desc"]

    def test_column_no_table_has_is_left_alone(self):
        spec = _spec([dict(JOIN)], [{"name": "x", "expr": "dim_plant.openhub"}])
        _out, joins, split = split_shared_alias(
            spec, spec.joins, "dim_plant", "Dim_Plant", CANDIDATES, VIEWS
        )
        assert len(joins) == 1
        assert "no other table of the alias has it" in (
            split.unresolved["dim_plant.openhub"]
        )


def _ddl(select):
    return {"ddl": f"CREATE VIEW v\nAS\n{select}", "todo_steps": [], "error": None}


def test_binding_adds_the_join_and_reports_it():
    """Read mode, the live round-3 shape: the view reads Dim_Plant's columns and
    C_Dim_Plant's plant_desc through one alias. Dim_Plant wins the alias; plant_desc moves
    to a join of its own instead of failing on deploy."""
    spec = _spec(
        [{**JOIN, "source": "cat.sch.dim_plant"}],
        [
            {"name": "city", "expr": "dim_plant.city"},
            {"name": "plant_txtmd", "expr": "dim_plant.plant_txtmd"},
            {"name": "plant_desc", "expr": "dim_plant.plant_desc"},
        ],
    )
    layer = {
        "fact_pe002": _ddl("SELECT * FROM cat.sch.pe002"),
        "C_Dim_Plant": _ddl(
            "select distinct plant, plant_txtmd as plant_desc from cat.sch.plant"
        ),
        "Dim_Plant": _ddl("SELECT * FROM (select distinct * from cat.sch.plant) _s"),
    }
    bound, report = bind_metric_views(
        {"fact_pe002": spec},
        layer,
        catalog="tgt",
        schema="ucmv",
        naming="src_prefix",
        raw_by_key={"fact_pe002": "cat.sch.pe002"},
        calc_columns={},
        join_key_map=JKM,
    )
    out = bound["fact_pe002"]
    assert [(j["name"], j["source"]) for j in out.joins] == [
        ("dim_plant", "tgt.ucmv.src_dim_plant"),
        ("c_dim_plant", "tgt.ucmv.src_c_dim_plant"),
    ]
    assert out.dimensions[-1]["expr"] == "c_dim_plant.plant_desc"
    assert report.split_joins == {"fact_pe002": {"c_dim_plant": "C_Dim_Plant"}}
    assert report.to_dict()["split_joins"] == report.split_joins
    lines = "\n".join(binding_report_lines(report))
    assert "join `c_dim_plant` added for the columns only `C_Dim_Plant` has" in lines


def test_binding_without_a_shared_alias_is_unchanged():
    jkm = {"Dim_X": {"alias": "dim_x", "join_key": "k", "dim_columns": ["a"]}}
    spec = _spec(
        [{"name": "dim_x", "source": "cat.sch.x", "join_on": "source.k = dim_x.k"}],
        [{"name": "a", "expr": "dim_x.a"}],
    )
    layer = {"fact_pe002": _ddl("SELECT * FROM t"), "Dim_X": _ddl("SELECT k, a FROM x")}
    bound, report = bind_metric_views(
        {"fact_pe002": spec},
        layer,
        catalog="tgt",
        schema="ucmv",
        naming="src_prefix",
        raw_by_key={"fact_pe002": "cat.sch.pe002", "Dim_X": "cat.sch.x"},
        calc_columns={},
        join_key_map=jkm,
    )
    assert [j["name"] for j in bound["fact_pe002"].joins] == ["dim_x"]
    assert not report.split_joins and not report.unresolved_shared_reads


def test_enrichment_join_over_a_shared_alias_is_tagged_with_its_table():
    from src.services.tools.metric_view_utils.table_structure import (
        build_table_structure,
    )

    tables = {"fact_pe002": _table("fact_pe002", "cat.sch.pe002", ["x"])}
    detector = JoinDetector(tables, {"join_key_map": JKM})
    translator = SimpleNamespace(set_source_col_map=lambda _m: None)
    structure = build_table_structure(
        "fact_pe002",
        tables["fact_pe002"],
        [],
        translator=translator,  # type: ignore[arg-type]
        join_detector=detector,
        enrichment_joins={
            "fact_pe002": [
                {
                    "name": "dim_plant",
                    "source": "cat.sch.dim_plant",
                    "join_on": "source.plant = dim_plant.plant",
                    "dim_columns": ["city"],
                }
            ]
        },
        inactive_rels=[],
        mquery_tables=tables,
        inner_dim_joins=False,
        dimension_exclusions={},
    )
    assert structure.joins[0]["_pbi_table"] == "Dim_Plant"
    names = {d["name"] for d in structure.dimensions}
    assert "plant_desc" not in names and "plant_txtmd" in names

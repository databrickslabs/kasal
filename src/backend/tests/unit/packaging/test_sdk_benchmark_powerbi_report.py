"""The benchmark report folder: its PBIR parts, its bindings to the model, the publish.

The folder is checked against the example_sales model it reports on. Fakes only:
no network, no workspace, no credential.
"""

import base64
import json
import re
import shutil
from pathlib import Path
from typing import Any

import pytest

from kasal.sdk.benchmark.powerbi_publish import PublishError
from kasal.sdk.benchmark.powerbi_report import (
    REQUIRED_PARTS,
    publish_report,
    read_published,
    report_parts,
)

MODEL_DIR = (
    Path(__file__).resolve().parents[3]
    / "tests"
    / "benchmark"
    / "models"
    / "example_sales"
)
REPORT_DIR = MODEL_DIR / "report"
DATASET = "00000000-0000-0000-0000-000000000002"
WORKSPACE = "00000000-0000-0000-0000-000000000001"
REPORT = "00000000-0000-0000-0000-000000000003"
SCHEMA_HOST = "https://developer.microsoft.com/json-schemas/fabric/item/report/"


def _decode(part: dict[str, str]) -> Any:
    return json.loads(base64.b64decode(part["payload"]).decode("utf-8"))


def _by_path(parts: list[dict[str, str]]) -> dict[str, Any]:
    return {part["path"]: _decode(part) for part in parts}


def _load(relative: str) -> Any:
    return json.loads((REPORT_DIR / relative).read_text(encoding="utf-8"))


def _visual_files() -> list[Path]:
    return sorted((REPORT_DIR / "definition" / "pages").rglob("visual.json"))


def _model_columns() -> dict[str, set[str]]:
    """Each table of the model with its columns, read from the SELECT list of its query."""
    tables: dict[str, set[str]] = {}
    for entry in json.loads((MODEL_DIR / "mquery.json").read_text(encoding="utf-8")):
        select = re.search(
            r"SELECT\s+(.*?)\s+FROM\s", entry["transpiled_sql"], re.I | re.S
        )
        assert select, entry["table_name"]
        tables[entry["table_name"]] = {
            item.split()[-1].strip("`") for item in select.group(1).split(",")
        }
    return tables


def _measures() -> dict[str, str]:
    return {
        m["original_name"]: m["proposed_allocation"]
        for m in json.loads((MODEL_DIR / "measures.json").read_text(encoding="utf-8"))
    }


# --- the folder ----------------------------------------------------------------------


def test_the_folder_becomes_pbir_parts_bound_to_the_published_model() -> None:
    parts = report_parts(REPORT_DIR, DATASET)
    paths = {part["path"] for part in parts}
    assert set(REQUIRED_PARTS) <= paths
    assert all(part["payloadType"] == "InlineBase64" for part in parts)
    assert all(
        p == "definition.pbir" or (p.startswith("definition/") and p.endswith(".json"))
        for p in paths
    )
    pbir = _by_path(parts)["definition.pbir"]
    assert pbir["datasetReference"] == {
        "byConnection": {"connectionString": f"semanticmodelid={DATASET}"}
    }
    assert "00000000-0000-0000-0000-000000000000" not in json.dumps(pbir)


def test_every_report_file_names_its_schema_and_no_other_address() -> None:
    files = [p for p in REPORT_DIR.rglob("*") if p.is_file()]
    assert files
    for path in files:
        text = path.read_text(encoding="utf-8")
        data = json.loads(text)
        assert data["$schema"].startswith(SCHEMA_HOST) or data["$schema"].startswith(
            "https://developer.microsoft.com/json-schemas/fabric/item/report/definitionProperties/"
        ), path.name
        assert text.count("https://") == text.count('"$schema"'), path.name


def test_no_visual_names_a_schema_inside_its_visual_object() -> None:
    """The service refuses it: "Property '$schema' has not been defined" at visual.$schema."""
    for path in _visual_files():
        visual = json.loads(path.read_text(encoding="utf-8"))["visual"]
        assert "$schema" not in visual, path.parent.name


def test_pages_and_visuals_and_the_bookmark_are_named_as_their_folders() -> None:
    pages_dir = REPORT_DIR / "definition" / "pages"
    folders = sorted(p.name for p in pages_dir.iterdir() if p.is_dir())
    pages_meta = _load("definition/pages/pages.json")
    assert sorted(pages_meta["pageOrder"]) == folders
    assert pages_meta["activePageName"] in folders
    for folder in folders:
        page = json.loads(
            (pages_dir / folder / "page.json").read_text(encoding="utf-8")
        )
        assert page["name"] == folder
        for visual in (pages_dir / folder / "visuals").iterdir():
            assert (
                json.loads((visual / "visual.json").read_text(encoding="utf-8"))["name"]
                == visual.name
            )
    bookmarks = _load("definition/bookmarks/bookmarks.json")["items"]
    assert [b["name"] for b in bookmarks] == ["bm_nation_view"]
    assert (
        _load("definition/bookmarks/bm_nation_view.bookmark.json")["name"]
        == "bm_nation_view"
    )


def test_the_report_has_the_required_visuals_a_bookmark_and_a_drill_through_page() -> (
    None
):
    types = [
        json.loads(p.read_text(encoding="utf-8"))["visual"]["visualType"]
        for p in _visual_files()
    ]
    assert {"card", "clusteredBarChart", "lineChart", "slicer", "tableEx"} <= set(types)
    pages = sorted((REPORT_DIR / "definition" / "pages").glob("*/page.json"))
    assert len(pages) == 3
    bindings = [
        json.loads(p.read_text(encoding="utf-8")).get("pageBinding", {}).get("type")
        for p in pages
    ]
    assert bindings.count("Drillthrough") == 1


def test_every_field_is_a_column_or_a_measure_of_the_model() -> None:
    columns = _model_columns()
    measures = _measures()
    checked = 0
    for path in _visual_files():
        query = json.loads(path.read_text(encoding="utf-8"))["visual"].get("query", {})
        for role in query.get("queryState", {}).values():
            for projection in role["projections"]:
                field = projection["field"]
                if "Column" in field:
                    ref = field["Column"]
                    entity, prop = (
                        ref["Expression"]["SourceRef"]["Entity"],
                        ref["Property"],
                    )
                    assert prop in columns[entity], (path.parent.name, entity, prop)
                else:
                    ref = field["Measure"]
                    entity, prop = (
                        ref["Expression"]["SourceRef"]["Entity"],
                        ref["Property"],
                    )
                    assert measures.get(prop) == entity, (path.parent.name, prop)
                checked += 1
    assert checked >= 12


def test_the_drill_through_field_is_a_column_of_the_model() -> None:
    page = _load("definition/pages/customer_detail/page.json")
    for parameter in page["pageBinding"]["parameters"]:
        ref = parameter["fieldExpr"]["Column"]
        assert (
            ref["Property"]
            in _model_columns()[ref["Expression"]["SourceRef"]["Entity"]]
        )


# --- refusals ----------------------------------------------------------------------------


def test_the_definition_version_matches_the_schemas_of_its_parts() -> None:
    """Published with ``version: 1.0.0`` and 2.0.0 page and visual schemas, the report
    never left its loading state in Power BI and was exported as blank pages (seen on
    2026-12-09). With 2.0.0 the same parts render."""
    assert _load("definition/version.json")["version"] == "2.0.0"
    parts = [_load("definition/pages/overview/page.json")]
    parts += [json.loads(path.read_text(encoding="utf-8")) for path in _visual_files()]
    assert {part["$schema"].split("/")[-2] for part in parts} == {"2.0.0"}


def test_no_table_column_is_marked_active() -> None:
    """``active`` belongs to a drill level of a chart axis. On one column of a table it
    left the table's other columns, its measures, undisplayed in Power BI."""
    for path in _visual_files():
        visual = json.loads(path.read_text(encoding="utf-8"))["visual"]
        if visual["visualType"] != "tableEx":
            continue
        projections = visual["query"]["queryState"]["Values"]["projections"]
        assert len(projections) > 1
        assert not [p for p in projections if "active" in p], path.parent.name


def test_a_model_id_that_is_not_a_guid_is_refused() -> None:
    with pytest.raises(PublishError, match="not a GUID"):
        report_parts(REPORT_DIR, "semanticmodelid; drop")


def test_a_missing_report_folder_is_refused(tmp_path) -> None:  # type: ignore[no-untyped-def]
    with pytest.raises(PublishError, match="no report folder"):
        report_parts(tmp_path / "absent", DATASET)


def test_a_file_outside_the_format_is_refused(tmp_path) -> None:  # type: ignore[no-untyped-def]
    folder = tmp_path / "report"
    shutil.copytree(REPORT_DIR, folder)
    (folder / "notes.txt").write_text("unreviewed", encoding="utf-8")
    with pytest.raises(PublishError, match="outside PBIR: notes.txt"):
        report_parts(folder, DATASET)


def test_a_missing_required_file_is_refused(tmp_path) -> None:  # type: ignore[no-untyped-def]
    folder = tmp_path / "report"
    shutil.copytree(REPORT_DIR, folder)
    (folder / "definition" / "pages" / "pages.json").unlink()
    with pytest.raises(PublishError, match="lacks definition/pages/pages.json"):
        report_parts(folder, DATASET)


def test_read_published_takes_the_workspace_and_the_model(tmp_path) -> None:  # type: ignore[no-untyped-def]
    good = tmp_path / "published.json"
    good.write_text(
        json.dumps({"workspace_id": WORKSPACE, "dataset_id": DATASET}), encoding="utf-8"
    )
    assert read_published(good) == (WORKSPACE, DATASET)
    bad = tmp_path / "bad.json"
    bad.write_text(json.dumps({"workspace_id": WORKSPACE}), encoding="utf-8")
    with pytest.raises(PublishError, match="dataset_id"):
        read_published(bad)


# --- the publish, with a fake ----------------------------------------------------------


class FakeReports:
    def __init__(self, existing: str | None = None) -> None:
        self.existing = existing
        self.created: list[tuple[str, str, list[dict[str, str]]]] = []

    def report_id(self, workspace_id: str, name: str) -> str | None:
        return self.existing

    def create_report(
        self, workspace_id: str, name: str, parts: list[dict[str, str]]
    ) -> str:
        self.created.append((workspace_id, name, parts))
        return REPORT


def test_publish_report_creates_the_report_bound_to_the_model() -> None:
    api = FakeReports()
    report = publish_report(
        api,
        workspace_id=WORKSPACE,
        name="kasal_benchmark_example_sales_report",
        report_dir=REPORT_DIR,
        dataset_id=DATASET,
    )
    assert report == REPORT
    ((workspace, name, parts),) = api.created
    assert (workspace, name) == (WORKSPACE, "kasal_benchmark_example_sales_report")
    assert _by_path(parts)["definition.pbir"]["datasetReference"]["byConnection"] == {
        "connectionString": f"semanticmodelid={DATASET}"
    }


@pytest.mark.parametrize("name", ["sales_report", "kasal_benchmark report"])
def test_publish_report_refuses_a_name_outside_the_prefix(name: str) -> None:
    api = FakeReports()
    with pytest.raises(PublishError, match="must start with"):
        publish_report(
            api,
            workspace_id=WORKSPACE,
            name=name,
            report_dir=REPORT_DIR,
            dataset_id=DATASET,
        )
    assert api.created == []


def test_publish_report_never_overwrites_a_report_of_that_name() -> None:
    api = FakeReports(existing=REPORT)
    with pytest.raises(PublishError, match="already in the workspace"):
        publish_report(
            api,
            workspace_id=WORKSPACE,
            name="kasal_benchmark_example_sales_report",
            report_dir=REPORT_DIR,
            dataset_id=DATASET,
        )
    assert api.created == []

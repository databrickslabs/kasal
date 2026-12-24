"""Publishing a benchmark model to Power BI: the TMSL, the REST calls and the orchestration.

Everything here runs on fakes: a transport that answers each URL, and a SQL
executor that returns the rows. No network, no workspace, no credential.
"""

import base64
import json
from pathlib import Path
from typing import Any

import pytest

from kasal.sdk.benchmark import cli
from kasal.sdk.benchmark.powerbi_api import ApiError, PowerBiApi, http_transport
from kasal.sdk.benchmark.powerbi_model import (
    ModelColumn,
    PowerBiModelError,
    bim_parts,
    build_model,
    column_type,
    m_expression,
    table_from_source,
)
from kasal.sdk.benchmark.powerbi_publish import (
    PublishError,
    build_definition,
    drop_model,
    publish_model,
)

MODEL_DIR = (
    Path(__file__).resolve().parents[3]
    / "tests"
    / "benchmark"
    / "models"
    / "example_sales"
)
WORKSPACE = "00000000-0000-0000-0000-000000000001"
DATASET = "00000000-0000-0000-0000-000000000002"
SECRET = "not-a-real-secret-value"


# --- the model ---------------------------------------------------------------------


def test_column_types_map_databricks_types_to_tmsl() -> None:
    assert column_type("BIGINT") == "int64"
    assert column_type("int") == "int64"
    assert column_type("DOUBLE") == "double"
    assert column_type("DECIMAL(12,2)") == "double"
    assert column_type("DATE") == "dateTime"
    assert column_type("TIMESTAMP") == "dateTime"
    assert column_type("STRING") == "string"
    with pytest.raises(PowerBiModelError):
        column_type("ARRAY<INT>")


def test_m_expression_renders_typed_rows_with_nulls_and_escaped_text() -> None:
    table = table_from_source(
        "Dim Things",
        columns=[
            ModelColumn("key", "BIGINT"),
            ModelColumn("label", "STRING"),
            ModelColumn("when", "DATE"),
            ModelColumn("amount", "DOUBLE"),
        ],
        rows=[
            ("1", 'say "hi"', "2020-01-02", "1.5"),
            ("2", None, None, "0.25"),
        ],
        source="x.y.z",
    )
    lines = m_expression(table)
    text = "\n".join(lines)
    assert lines[0] == "let"
    assert "key = Int64.Type" in text
    assert "label = text" in text
    assert "when = datetime" in text
    assert '{1, "say ""hi""", #datetime(2020, 1, 2, 0, 0, 0), 1.5},' in text
    # Inside `type table [...]` a primitive type is named bare: the Power Query
    # engine refused `label = type text` with "Token ',' expected".
    assert "= type " not in text
    # A DATE is written as a datetime: a #date value in the datetime column was
    # loaded as blank, and the refresh failed on the calendar's key.
    assert "#date(" not in text
    assert "{2, null, null, 0.25}" in text
    assert lines[-2:] == ["in", "    Source"]


def test_m_expression_quotes_names_that_are_not_identifiers() -> None:
    table = table_from_source(
        "T",
        columns=[ModelColumn("net revenue", "DOUBLE")],
        rows=[("3.0",)],
        source="x",
    )
    assert '#"net revenue" = number' in "\n".join(m_expression(table))


def test_m_expression_refuses_a_value_that_is_not_a_number() -> None:
    table = table_from_source(
        "T", columns=[ModelColumn("n", "BIGINT")], rows=[("1.5",)], source="x"
    )
    with pytest.raises(PowerBiModelError):
        m_expression(table)


def test_build_model_has_tables_relationships_and_measures() -> None:
    fact = table_from_source(
        "Fact_Sales",
        columns=[ModelColumn("customer_key", "BIGINT")],
        rows=[("1",)],
        source="x",
    )
    dim = table_from_source(
        "Dim_Customer", columns=[ModelColumn("customer_key", "BIGINT")], rows=[("1",)], source="y"
    )
    model = build_model(
        name="kasal_benchmark_test",
        tables=[fact, dim],
        relationships=[
            {
                "from_table": "Fact_Sales",
                "from_column": "customer_key",
                "to_table": "Dim_Customer",
                "to_column": "customer_key",
                "from_cardinality": "Many",
                "to_cardinality": "One",
                "is_active": True,
            }
        ],
        measures={"Fact_Sales": [{"name": "Order Count", "expression": "COUNTROWS(Fact_Sales)"}]},
    )
    tables = {t["name"]: t for t in model["model"]["tables"]}
    assert tables["Fact_Sales"]["measures"] == [
        {"name": "Order Count", "expression": "COUNTROWS(Fact_Sales)"}
    ]
    assert tables["Dim_Customer"].get("measures") is None
    assert tables["Fact_Sales"]["partitions"][0]["source"]["type"] == "m"
    (relation,) = model["model"]["relationships"]
    assert relation["fromCardinality"] == "many"
    assert relation["toCardinality"] == "one"


def test_build_model_refuses_a_relationship_to_an_unknown_table() -> None:
    fact = table_from_source("Fact", columns=[ModelColumn("k", "BIGINT")], rows=[("1",)], source="x")
    with pytest.raises(PowerBiModelError):
        build_model(
            name="kasal_benchmark_test",
            tables=[fact],
            relationships=[
                {"from_table": "Fact", "from_column": "k", "to_table": "Nope", "to_column": "k"}
            ],
            measures={},
        )


def test_bim_parts_carry_the_model_as_base64_json() -> None:
    model = {"name": "m", "model": {"tables": []}}
    parts = {p["path"]: p for p in bim_parts(model)}
    assert set(parts) == {"model.bim", "definition.pbism"}
    decoded = json.loads(base64.b64decode(parts["model.bim"]["payload"]))
    assert decoded == model
    assert all(p["payloadType"] == "InlineBase64" for p in parts.values())


# --- the REST calls ----------------------------------------------------------------


class Transport:
    """Answers each (method, url) from a script; records every call."""

    def __init__(self, *answers: tuple[int, dict[str, str], Any]) -> None:
        self.answers = list(answers)
        self.calls: list[tuple[str, str, dict[str, str], bytes | None]] = []

    def __call__(self, method, url, headers, body):  # type: ignore[no-untyped-def]
        self.calls.append((method, url, dict(headers), body))
        status, headers_out, data = self.answers.pop(0)
        raw = data if isinstance(data, bytes) else json.dumps(data).encode("utf-8")
        return status, headers_out, raw


def token_answer() -> tuple[int, dict[str, str], Any]:
    return 200, {}, {"access_token": "t-" + SECRET}


def api_with(*answers: tuple[int, dict[str, str], Any]) -> tuple[PowerBiApi, Transport, list[float]]:
    transport = Transport(*answers)
    waits: list[float] = []
    api = PowerBiApi(
        tenant_id="00000000-0000-0000-0000-00000000000a",
        client_id="00000000-0000-0000-0000-00000000000b",
        client_secret=SECRET,
        transport=transport,
        sleep=waits.append,
    )
    return api, transport, waits


def test_create_model_returns_the_id_of_a_201() -> None:
    api, transport, _ = api_with(
        token_answer(), (201, {}, {"id": DATASET, "displayName": "kasal_benchmark_x"})
    )
    assert api.create_model(WORKSPACE, "kasal_benchmark_x", []) == DATASET
    method, url, headers, body = transport.calls[1]
    assert (method, url) == ("POST", f"https://api.fabric.microsoft.com/v1/workspaces/{WORKSPACE}/semanticModels")
    assert headers["Authorization"] == "Bearer t-" + SECRET
    assert json.loads(body)["displayName"] == "kasal_benchmark_x"


def test_create_model_waits_for_a_202_operation_and_reads_its_result() -> None:
    operation = "https://api.fabric.microsoft.com/v1/operations/op-1"
    api, transport, waits = api_with(
        token_answer(),
        (202, {"Location": operation}, {}),
        (200, {}, {"status": "Running"}),
        (200, {}, {"status": "Succeeded"}),
        (200, {}, {"id": DATASET}),
    )
    assert api.create_model(WORKSPACE, "kasal_benchmark_x", []) == DATASET
    assert transport.calls[-1][1] == operation + "/result"
    assert waits, "the poll loop waits between the status checks"


def test_create_model_reports_the_service_reason_without_the_token() -> None:
    operation = "https://api.fabric.microsoft.com/v1/operations/op-2"
    failed = {
        "status": "Failed",
        "error": {
            "errorCode": "Dataset_Import_FailedToImportDataset",
            "message": "Model count exceed the maximum limit",
        },
    }
    api, _, _ = api_with(
        token_answer(), (202, {"Location": operation}, {}), (200, {}, failed)
    )
    with pytest.raises(ApiError) as raised:
        api.create_model(WORKSPACE, "kasal_benchmark_x", [])
    assert "Dataset_Import_FailedToImportDataset" in str(raised.value)
    assert "Model count exceed the maximum limit" in str(raised.value)
    assert SECRET not in str(raised.value)


def test_a_throttled_call_is_retried_after_the_service_asks() -> None:
    api, transport, waits = api_with(
        token_answer(),
        (429, {"Retry-After": "7"}, {"message": "slow down"}),
        (200, {}, {"value": []}),
    )
    assert api.dataset_id(WORKSPACE, "kasal_benchmark_x") is None
    assert waits == [7.0]
    assert len(transport.calls) == 3


def test_a_sign_in_failure_names_the_step_and_not_the_secret() -> None:
    api, _, _ = api_with((401, {}, {"error": "invalid_client", "error_description": "bad secret"}))
    with pytest.raises(ApiError) as raised:
        api.dataset_id(WORKSPACE, "kasal_benchmark_x")
    assert "sign-in failed with HTTP 401" in str(raised.value)
    assert SECRET not in str(raised.value)


def test_dataset_id_finds_the_name_and_refuses_duplicates() -> None:
    listing = {"value": [{"id": DATASET, "name": "kasal_benchmark_x"}, {"id": "other", "name": "y"}]}
    api, _, _ = api_with(token_answer(), (200, {}, listing))
    assert api.dataset_id(WORKSPACE, "kasal_benchmark_x") == DATASET
    twice = {"value": [{"id": "a", "name": "n"}, {"id": "b", "name": "n"}]}
    api2, _, _ = api_with(token_answer(), (200, {}, twice))
    with pytest.raises(ApiError):
        api2.dataset_id(WORKSPACE, "n")


def test_refresh_reports_the_reason_of_a_failed_refresh() -> None:
    reason = json.dumps(
        {
            "errorCode": "ModelRefresh_ShortMessage_ProcessingError",
            "errorDescription": "Column '<oii>date</oii>' contains blank values",
        }
    )
    api, _, _ = api_with(
        token_answer(),
        (202, {}, {}),
        (200, {}, {"value": [{"status": "Failed", "serviceExceptionJson": reason}]}),
    )
    with pytest.raises(ApiError) as caught:
        api.refresh(WORKSPACE, DATASET)
    message = str(caught.value)
    assert "ModelRefresh_ShortMessage_ProcessingError" in message
    assert "Column 'date' contains blank values" in message


def test_refresh_returns_failed_when_the_service_gives_no_reason() -> None:
    api, _, _ = api_with(
        token_answer(), (202, {}, {}), (200, {}, {"value": [{"status": "Failed"}]})
    )
    assert api.refresh(WORKSPACE, DATASET) == "Failed"


def test_refresh_polls_until_the_refresh_ends() -> None:
    api, transport, waits = api_with(
        token_answer(),
        (202, {}, {}),
        (200, {}, {"value": [{"status": "Unknown"}]}),
        (200, {}, {"value": [{"status": "Completed"}]}),
    )
    assert api.refresh(WORKSPACE, DATASET) == "Completed"
    assert transport.calls[1][0] == "POST"
    assert waits


def test_execute_returns_the_first_table_rows() -> None:
    answer = {"results": [{"tables": [{"rows": [{"[check]": 3}]}]}]}
    api, transport, _ = api_with(token_answer(), (200, {}, answer))
    assert api.execute(WORKSPACE, DATASET, 'EVALUATE ROW("check", 3)') == [{"[check]": 3}]
    assert json.loads(transport.calls[1][3])["queries"][0]["query"].startswith("EVALUATE")


def test_execute_refuses_an_answer_with_an_error() -> None:
    answer = {"results": [{"error": {"code": "x"}}]}
    api, _, _ = api_with(token_answer(), (200, {}, answer))
    with pytest.raises(ApiError):
        api.execute(WORKSPACE, DATASET, "EVALUATE {}")


def test_delete_model_calls_the_fabric_delete() -> None:
    api, transport, _ = api_with(token_answer(), (200, {}, {}))
    api.delete_model(WORKSPACE, DATASET)
    assert transport.calls[1][0] == "DELETE"
    assert transport.calls[1][1].endswith(f"/semanticModels/{DATASET}")


# --- publishing --------------------------------------------------------------------


class FakeSql:
    """Answers DESCRIBE and SELECT for the source tables of the example model."""

    def __init__(self) -> None:
        self.statements: list[str] = []
        self.columns: dict[str, list[tuple[str, str]]] = {
            "dim_customer": [("customer_key", "BIGINT"), ("nation", "STRING")],
            "fact_sales": [("order_key", "BIGINT"), ("net_revenue", "DOUBLE"), ("order_date", "DATE")],
            "dim_calendar": [("date", "DATE")],
            "sales_targets": [("region", "STRING"), ("year", "INT"), ("target_revenue", "DOUBLE")],
        }

    def rows(self, statement: str) -> list[dict[str, str | None]]:
        self.statements.append(statement)
        if statement.startswith("DESCRIBE TABLE"):
            table = statement.split(".")[-1].removeprefix("src_")
            out = [{"col_name": n, "data_type": t} for n, t in self.columns[table]]
            return out + [{"col_name": "", "data_type": ""}, {"col_name": "# Partition", "data_type": ""}]
        table = statement.split("FROM ")[1].split(" ")[0].split(".")[-1].removeprefix("src_")
        names = [n for n, _ in self.columns[table]]
        return [
            {name: ("1" if name != "order_date" and name != "date" else "2020-01-02") for name in names}
            for _ in range(2)
        ]


def test_build_definition_reads_the_source_tables_with_the_prefix() -> None:
    sql = FakeSql()
    model, tables = build_definition(
        MODEL_DIR,
        executor=sql,
        model_name="kasal_benchmark_example_sales",
        source_schema="scratch.schema",
        table_prefix="src_",
    )
    assert {t.name for t in tables} == {"Fact_Sales", "Dim_Customer", "Dim_Calendar", "Sales_Targets"}
    assert any("FROM scratch.schema.src_fact_sales" in s for s in sql.statements)
    names = {t["name"] for t in model["model"]["tables"]}
    assert "Dim_Calendar" in names
    fact = next(t for t in model["model"]["tables"] if t["name"] == "Fact_Sales")
    measure_names = [m["name"] for m in fact["measures"]]
    assert "Net Revenue" in measure_names and "Revenue vs Target %" in measure_names
    assert len(model["model"]["relationships"]) == 2


class PublishApi:
    """A stand-in for PowerBiApi: records the calls, answers the publish sequence."""

    def __init__(self, existing: str | None = None, refresh: str = "Completed") -> None:
        self.existing = existing
        self.refresh_status = refresh
        self.created: list[tuple[str, str]] = []
        self.deleted: list[tuple[str, str]] = []

    def dataset_id(self, workspace_id: str, name: str) -> str | None:
        return self.existing

    def create_model(self, workspace_id: str, name: str, parts: list[dict[str, str]]) -> str:
        self.created.append((workspace_id, name))
        assert {p["path"] for p in parts} == {"model.bim", "definition.pbism"}
        return DATASET

    def refresh(self, workspace_id: str, dataset_id: str) -> str:
        return self.refresh_status

    def execute(self, workspace_id: str, dataset_id: str, dax: str) -> list[dict[str, Any]]:
        assert "COUNTROWS('Fact_Sales')" in dax
        return [{"[check]": 2}]

    def delete_model(self, workspace_id: str, model_id: str) -> None:
        self.deleted.append((workspace_id, model_id))


def test_publish_model_publishes_refreshes_and_checks() -> None:
    api = PublishApi()
    published = publish_model(
        MODEL_DIR,
        api=api,  # type: ignore[arg-type]
        executor=FakeSql(),
        workspace_id=WORKSPACE,
        model_name="kasal_benchmark_example_sales",
        source_schema="scratch.schema",
    )
    assert api.created == [(WORKSPACE, "kasal_benchmark_example_sales")]
    assert published.refresh_status == "Completed"
    assert published.check_value == "2"
    assert published.rows_per_table["Fact_Sales"] == 2
    assert published.as_json()["dataset_id"] == DATASET


def test_publish_model_refuses_a_name_outside_the_prefix() -> None:
    with pytest.raises(PublishError):
        publish_model(
            MODEL_DIR,
            api=PublishApi(),  # type: ignore[arg-type]
            executor=FakeSql(),
            workspace_id=WORKSPACE,
            model_name="example_sales",
            source_schema="scratch.schema",
        )


def test_publish_model_never_overwrites_an_existing_model() -> None:
    api = PublishApi(existing=DATASET)
    with pytest.raises(PublishError, match="already in the workspace"):
        publish_model(
            MODEL_DIR,
            api=api,  # type: ignore[arg-type]
            executor=FakeSql(),
            workspace_id=WORKSPACE,
            model_name="kasal_benchmark_example_sales",
            source_schema="scratch.schema",
        )
    assert api.created == []


def test_publish_model_fails_when_the_refresh_does_not_complete() -> None:
    with pytest.raises(PublishError, match="ended as Failed"):
        publish_model(
            MODEL_DIR,
            api=PublishApi(refresh="Failed"),  # type: ignore[arg-type]
            executor=FakeSql(),
            workspace_id=WORKSPACE,
            model_name="kasal_benchmark_example_sales",
            source_schema="scratch.schema",
        )


def test_drop_model_deletes_only_the_named_benchmark_model() -> None:
    api = PublishApi(existing=DATASET)
    assert drop_model(api, workspace_id=WORKSPACE, model_name="kasal_benchmark_example_sales")  # type: ignore[arg-type]
    assert api.deleted == [(WORKSPACE, DATASET)]
    with pytest.raises(PublishError):
        drop_model(api, workspace_id=WORKSPACE, model_name="internal_model")  # type: ignore[arg-type]
    assert drop_model(PublishApi(), workspace_id=WORKSPACE, model_name="kasal_benchmark_x") is False  # type: ignore[arg-type]


def test_cli_publish_needs_the_service_principal_in_the_environment(monkeypatch, tmp_path) -> None:  # type: ignore[no-untyped-def]
    for name in ("TENANT_ID", "CLIENT_ID", "CLIENT_SECRET"):
        monkeypatch.delenv(f"KASAL_SECRET_{name}", raising=False)
    code = cli.main(
        [
            "publish-powerbi",
            str(MODEL_DIR),
            "--name",
            "kasal_benchmark_example_sales",
            "--workspace-id",
            WORKSPACE,
            "--source-schema",
            "s.t",
            "--warehouse-id",
            "w",
            "--out",
            str(tmp_path / "o.json"),
        ]
    )
    assert code == cli.EXIT_USAGE


def test_http_transport_refuses_a_non_http_scheme_before_any_request():
    # The scheme check runs before httpx is asked for anything.
    with pytest.raises(ValueError, match="non-HTTP"):
        http_transport("GET", "file:///etc/passwd", {}, None)

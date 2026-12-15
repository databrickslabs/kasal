"""Publishing a benchmark model when the name is taken by a race, or a step fails.

The service is a fake: it answers the name lookups, the create, the refresh, the
check and the delete as the tests script them. No network, no workspace.
"""

from typing import Any

import pytest

from kasal.sdk.benchmark.powerbi_api import ApiError
from kasal.sdk.benchmark.powerbi_publish import (
    PublishError,
    _smoke_check,
    publish_model,
)

from .test_sdk_benchmark_powerbi import DATASET, MODEL_DIR, WORKSPACE, FakeSql

NAME = "kasal_benchmark_example_sales"


class ScriptedApi:
    """Answers the publish sequence; the second name lookup is the re-check after create."""

    def __init__(
        self,
        *,
        recheck: str | BaseException | None = DATASET,
        refresh: str = "Completed",
        check_rows: list[dict[str, Any]] | None = None,
        delete_error: BaseException | None = None,
    ) -> None:
        self.recheck = recheck
        self.refresh_status = refresh
        self.check_rows = [{"[check]": 2}] if check_rows is None else check_rows
        self.delete_error = delete_error
        self.lookups = 0
        self.created: list[str] = []
        self.deleted: list[str] = []
        self.daxes: list[str] = []

    def dataset_id(self, workspace_id: str, display_name: str) -> str | None:
        self.lookups += 1
        if self.lookups == 1:
            return None  # the check before the create: the name is free
        if isinstance(self.recheck, BaseException):
            raise self.recheck
        return self.recheck

    def create_model(
        self, workspace_id: str, name: str, parts: list[dict[str, str]]
    ) -> str:
        self.created.append(name)
        return DATASET

    def refresh(self, workspace_id: str, dataset_id: str) -> str:
        return self.refresh_status

    def execute(
        self, workspace_id: str, dataset_id: str, dax: str
    ) -> list[dict[str, Any]]:
        self.daxes.append(dax)
        return self.check_rows

    def delete_model(self, workspace_id: str, model_id: str) -> None:
        if self.delete_error is not None:
            raise self.delete_error
        self.deleted.append(model_id)


def publish(api: ScriptedApi) -> Any:
    return publish_model(
        MODEL_DIR,
        api=api,  # type: ignore[arg-type]
        executor=FakeSql(),
        workspace_id=WORKSPACE,
        model_name=NAME,
        source_schema="scratch.schema",
    )


# --- the name, checked again after the create ----------------------------------------


def test_a_second_model_of_the_same_name_after_the_create_is_refused_and_ours_removed() -> (
    None
):
    api = ScriptedApi(recheck="other-model-id")

    with pytest.raises(PublishError, match="more than one|another model"):
        publish(api)

    assert api.created == [NAME]
    assert api.deleted == [DATASET]  # only the model this call created
    assert api.daxes == []  # nothing refreshed or checked


def test_an_ambiguous_name_lookup_after_the_create_is_refused_and_ours_removed() -> (
    None
):
    api = ScriptedApi(recheck=ApiError("2 semantic models are named 'x'"))

    with pytest.raises(PublishError, match="two semantic models|semantic models"):
        publish(api)

    assert api.deleted == [DATASET]


def test_a_single_model_after_the_create_publishes_normally() -> None:
    api = ScriptedApi(recheck=DATASET)

    published = publish(api)

    assert published.dataset_id == DATASET
    assert api.deleted == []


# --- a failed step after the create leaves nothing behind -----------------------------


def test_a_failed_refresh_deletes_the_model_this_call_created() -> None:
    api = ScriptedApi(refresh="Failed")

    with pytest.raises(PublishError, match="ended as Failed") as raised:
        publish(api)

    assert api.deleted == [DATASET]
    assert "deleted" in str(raised.value)


def test_a_failed_check_deletes_the_model_this_call_created() -> None:
    api = ScriptedApi(check_rows=[])

    with pytest.raises(PublishError, match="no row"):
        publish(api)

    assert api.deleted == [DATASET]


def test_when_the_cleanup_also_fails_the_id_is_named_and_the_exit_is_an_error() -> None:
    api = ScriptedApi(
        refresh="Failed", delete_error=ApiError("the service refused the delete")
    )

    with pytest.raises(PublishError) as raised:
        publish(api)

    message = str(raised.value)
    assert "ended as Failed" in message
    assert DATASET in message  # the id to remove by hand
    assert "remove it by hand" in message


# --- the check's table name is escaped -----------------------------------------------


def test_the_check_query_escapes_an_apostrophe_in_the_table_name() -> None:
    api = ScriptedApi()

    value = _smoke_check(api, WORKSPACE, DATASET, "O'Brien")  # type: ignore[arg-type]

    assert value == "2"
    assert api.daxes == ["EVALUATE ROW(\"check\", COUNTROWS('O''Brien'))"]


def test_the_check_query_of_a_plain_table_name_is_unchanged() -> None:
    api = ScriptedApi()

    _smoke_check(api, WORKSPACE, DATASET, "Fact_Sales")  # type: ignore[arg-type]

    assert api.daxes == ["EVALUATE ROW(\"check\", COUNTROWS('Fact_Sales'))"]

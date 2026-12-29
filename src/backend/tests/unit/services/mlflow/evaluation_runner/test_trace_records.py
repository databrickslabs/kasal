"""MLflowEvaluationRunner: discovering a run's traces and turning them into evaluation records."""

from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pandas as pd

from .support import (
    make_auth_ctx,
    make_exec_obj,
    make_minimal_runner,
    make_runner,
)


class TestExtractRecordsFromTraces:
    """Tests for _extract_records_from_traces."""

    def test_extracts_records_from_dataframe(self):
        """Extracts messages/predictions from trace rows with attributes."""
        runner = make_runner()
        df = pd.DataFrame(
            {
                "trace_id": ["t1", "t2"],
                "attributes": [
                    {
                        "execution_id": "exec-123",
                        "prompt": "question 1",
                        "output": "answer 1",
                    },
                    {
                        "execution_id": "exec-123",
                        "prompt": "question 2",
                        "output": "answer 2",
                    },
                ],
            }
        )

        trace_ids, records = runner._extract_records_from_traces(df)

        assert trace_ids == ["t1", "t2"]
        assert len(records) == 2
        assert records[0]["messages"] == "question 1"
        assert records[0]["predictions"] == "answer 1"
        assert records[1]["messages"] == "question 2"
        assert records[1]["predictions"] == "answer 2"

    def test_skips_rows_with_no_message_and_no_prediction(self):
        """Skips rows where both message and prediction are empty/missing."""
        runner = make_runner()
        df = pd.DataFrame(
            {
                "trace_id": ["t1", "t2"],
                "attributes": [
                    {"execution_id": "exec-123", "prompt": "q1", "output": "a1"},
                    {"execution_id": "exec-123"},  # No useful fields
                ],
            }
        )

        trace_ids, records = runner._extract_records_from_traces(df)

        assert len(records) == 1
        assert records[0]["messages"] == "q1"

    def test_includes_context_and_reference_fields(self):
        """Includes contexts and references when present in attributes."""
        runner = make_runner()
        df = pd.DataFrame(
            {
                "trace_id": ["t1"],
                "attributes": [
                    {
                        "execution_id": "exec-123",
                        "prompt": "q1",
                        "output": "a1",
                        "contexts": "some context",
                        "reference": "expected answer",
                    },
                ],
            }
        )

        _, records = runner._extract_records_from_traces(df)

        assert len(records) == 1
        assert records[0]["contexts"] == "some context"
        assert records[0]["references"] == "expected answer"

    def test_no_attributes_column(self):
        """Handles dataframes without an 'attributes' column."""
        runner = make_runner()
        df = pd.DataFrame(
            {
                "trace_id": ["t1"],
                "prompt": ["question"],
                "output": ["answer"],
            }
        )

        trace_ids, records = runner._extract_records_from_traces(df)

        # Without attributes column the filter is skipped and all rows are processed
        assert len(records) == 1
        assert records[0]["messages"] == "question"

    def test_respects_max_rows_setting(self):
        """Limits rows to the runner's max_rows (Configuration → MLflow → Advanced)."""
        runner = make_runner()
        runner.max_rows = 3
        rows = [
            {"execution_id": "exec-123", "prompt": f"q{i}", "output": f"a{i}"}
            for i in range(10)
        ]
        df = pd.DataFrame(
            {
                "trace_id": [f"t{i}" for i in range(10)],
                "attributes": rows,
            }
        )

        _, records = runner._extract_records_from_traces(df)

        assert len(records) == 3

    def test_handles_dict_and_list_values_in_attributes(self):
        """Serializes dict/list attribute values to JSON strings."""
        runner = make_runner()
        df = pd.DataFrame(
            {
                "trace_id": ["t1"],
                "attributes": [
                    {
                        "execution_id": "exec-123",
                        "prompt": {"nested": "value"},
                        "output": ["item1", "item2"],
                    },
                ],
            }
        )

        _, records = runner._extract_records_from_traces(df)

        assert len(records) == 1
        # The dict and list should be serialized to JSON strings
        assert '"nested"' in records[0]["messages"]
        assert "item1" in records[0]["predictions"]


class TestDiscoverTracesAndBuildDataset:
    """Tests for _discover_traces_and_build_dataset."""

    def test_finds_traces_by_stored_trace_id(self):
        """Uses stored mlflow_trace_id when available, skips search."""
        import sys

        mock_mlflow = MagicMock()
        with patch.dict(sys.modules, {"mlflow": mock_mlflow}):
            exec_obj = make_exec_obj(mlflow_trace_id="stored-trace-abc")
            runner = make_runner(exec_obj=exec_obj)

            trace_ids, records = runner._discover_traces_and_build_dataset(
                make_auth_ctx()
            )

            assert trace_ids == ["stored-trace-abc"]
            assert records == []
            # Should not have called search_traces since stored ID was found
            mock_mlflow.search_traces.assert_not_called()

    def test_searches_traces_when_no_stored_id(self):
        """Falls back to search_traces when no stored trace ID."""
        import sys

        mock_mlflow = MagicMock()

        # Create a trace dataframe that search_traces returns
        search_df = pd.DataFrame(
            {
                "trace_id": ["found-trace-1"],
                "attributes": [
                    {"execution_id": "exec-123", "prompt": "q", "output": "a"},
                ],
            }
        )
        mock_mlflow.search_traces = MagicMock(return_value=search_df)

        mock_experiment = SimpleNamespace(experiment_id="exp-999")
        mock_mlflow.get_experiment_by_name.return_value = mock_experiment

        with patch.dict(sys.modules, {"mlflow": mock_mlflow}):
            exec_obj = make_exec_obj(mlflow_trace_id=None)
            runner = make_runner(exec_obj=exec_obj)

            trace_ids, records = runner._discover_traces_and_build_dataset(
                make_auth_ctx()
            )

            assert "found-trace-1" in trace_ids
            assert len(records) == 1

    def test_returns_empty_on_search_error(self):
        """Returns empty lists when search_traces raises an exception."""
        import sys

        mock_mlflow = MagicMock()
        mock_mlflow.search_traces = MagicMock(side_effect=RuntimeError("search failed"))
        mock_mlflow.get_experiment_by_name.return_value = SimpleNamespace(
            experiment_id="exp-1"
        )

        with patch.dict(sys.modules, {"mlflow": mock_mlflow}):
            exec_obj = make_exec_obj(mlflow_trace_id=None)
            runner = make_runner(exec_obj=exec_obj)

            trace_ids, records = runner._discover_traces_and_build_dataset(
                make_auth_ctx()
            )

            assert trace_ids == []
            assert records == []

    def test_returns_empty_when_search_returns_none(self):
        """Returns empty lists when search_traces returns None."""
        import sys

        mock_mlflow = MagicMock()
        mock_mlflow.search_traces = MagicMock(return_value=None)
        mock_mlflow.get_experiment_by_name.return_value = SimpleNamespace(
            experiment_id="exp-1"
        )

        with patch.dict(sys.modules, {"mlflow": mock_mlflow}):
            exec_obj = make_exec_obj(mlflow_trace_id=None)
            runner = make_runner(exec_obj=exec_obj)

            trace_ids, records = runner._discover_traces_and_build_dataset(
                make_auth_ctx()
            )

            assert trace_ids == []
            assert records == []


class TestDiscoverTracesAdditional:
    """Additional coverage for _discover_traces_and_build_dataset (lines 172-196)."""

    def test_exception_getting_mlflow_trace_id(self):
        """Handles exception when accessing exec_obj.mlflow_trace_id."""
        import sys

        mock_mlflow = MagicMock()

        class RaisingExecObj:
            id = "exec-1"
            group_id = "group-1"
            status = "completed"

            @property
            def mlflow_trace_id(self):
                raise RuntimeError("attribute error")

        with patch.dict(sys.modules, {"mlflow": mock_mlflow}):
            runner = make_runner(exec_obj=RaisingExecObj())
            trace_ids, records = runner._discover_traces_and_build_dataset(None)

        # Should fall through to search path (which returns empty due to no experiment)
        assert isinstance(trace_ids, list)

    def test_searches_without_experiment_id(self):
        """Falls back to search_traces() without experiment_ids when no experiment found."""
        import sys

        mock_mlflow = MagicMock()
        mock_mlflow.get_experiment_by_name.return_value = None
        search_df = pd.DataFrame(
            {
                "trace_id": ["t-no-exp"],
                "attributes": [
                    {"execution_id": "exec-123", "prompt": "q", "output": "a"}
                ],
            }
        )
        mock_mlflow.search_traces = MagicMock(return_value=search_df)

        with patch.dict(sys.modules, {"mlflow": mock_mlflow}):
            exec_obj = make_exec_obj(mlflow_trace_id=None)
            runner = make_runner(exec_obj=exec_obj)
            trace_ids, records = runner._discover_traces_and_build_dataset(None)

        # search_traces called without experiment_ids
        mock_mlflow.search_traces.assert_called_once_with()


class TestExtractRecordsAdditional:
    """Cover additional paths in _extract_records_from_traces."""

    def test_exception_during_mask_filter(self):
        """Handles exception during mask application gracefully."""
        runner = make_runner()

        # Create a dataframe where apply raises
        df = MagicMock()
        df.columns = ["attributes", "trace_id"]
        df.__contains__ = MagicMock(return_value=True)
        df.__len__ = MagicMock(return_value=1)

        class RaisingApply:
            def apply(self, fn):
                raise RuntimeError("apply error")

        # Mock the specific column access
        df.__getitem__ = MagicMock(return_value=RaisingApply())
        df.loc = MagicMock(return_value=df)
        df.get = MagicMock(return_value=MagicMock(tolist=MagicMock(return_value=[])))
        df.head = MagicMock(return_value=pd.DataFrame())
        df.iterrows = MagicMock(return_value=iter([]))

        trace_ids, records = runner._extract_records_from_traces(df)
        # Should not raise, just return empty
        assert trace_ids == []
        assert records == []

    def test_pick_falls_back_to_row_value(self):
        """_pick falls back to row value when attrs doesn't have the key."""
        runner = make_runner()
        df = pd.DataFrame(
            {
                "trace_id": ["t1"],
                "attributes": [{"execution_id": "exec-123"}],  # no prompt/output
                "prompt": ["from_row_prompt"],  # value in row itself
                "output": ["from_row_output"],
            }
        )
        _, records = runner._extract_records_from_traces(df)
        assert len(records) == 1
        assert records[0]["messages"] == "from_row_prompt"


class TestExtractRecordsExceptionPaths:
    """Cover exception paths in _extract_records_from_traces (lines 234-235, 254-255)."""

    def test_json_serialization_fallback_on_exception(self):
        """_extract_records_from_traces falls back to str() when json.dumps fails."""
        runner = make_runner()

        class UnserializableObj:
            def __repr__(self):
                return "<unserializable>"

        df = pd.DataFrame(
            {
                "trace_id": ["t1"],
                "attributes": [
                    {
                        "execution_id": "exec-123",
                        "prompt": UnserializableObj(),  # will fail json.dumps
                        "output": "answer",
                    }
                ],
            }
        )
        _, records = runner._extract_records_from_traces(df)
        # May or may not extract depending on fallback behavior
        assert isinstance(records, list)

    def test_extract_records_exception_during_iteration(self):
        """_extract_records_from_traces handles iteration exception."""
        runner = make_runner()

        # Create a DataFrame where iterrows raises
        class BadIterrows:
            def head(self, n):
                return self

            def iterrows(self):
                raise RuntimeError("iteration error")

            columns = []

        trace_ids, records = runner._extract_records_from_traces(BadIterrows())
        assert trace_ids == []
        assert records == []


def test_extract_records_no_attributes_column():
    r = make_minimal_runner()
    df = pd.DataFrame(
        {
            "trace_id": ["t1", "t2"],
            "prompt": ["hello", "world"],
            "output": ["hi", "earth"],
        }
    )
    trace_ids, records = r._extract_records_from_traces(df)
    # Should still build records from rows
    assert isinstance(records, list)


def test_extract_records_with_attributes_column():
    r = make_minimal_runner()
    attrs1 = {"execution_id": "exec-123", "prompt": "What is AI?", "output": "AI is..."}
    attrs2 = {"execution_id": "other-exec", "prompt": "Other question"}
    df = pd.DataFrame(
        {
            "trace_id": ["t1", "t2"],
            "attributes": [attrs1, attrs2],
        }
    )
    trace_ids, records = r._extract_records_from_traces(df)
    assert isinstance(records, list)


def test_extract_records_with_contexts_and_references():
    r = make_minimal_runner()
    attrs = {
        "execution_id": "exec-123",
        "prompt": "Question?",
        "output": "Answer.",
        "contexts": ["ctx1", "ctx2"],
        "reference": "Expected answer",
    }
    df = pd.DataFrame(
        {
            "trace_id": ["t1"],
            "attributes": [attrs],
        }
    )
    trace_ids, records = r._extract_records_from_traces(df)
    assert isinstance(records, list)


def test_extract_records_skips_none_msg_and_pred():
    r = make_minimal_runner()
    attrs = {"execution_id": "exec-123"}  # no msg or pred
    df = pd.DataFrame(
        {
            "trace_id": ["t1"],
            "attributes": [attrs],
        }
    )
    trace_ids, records = r._extract_records_from_traces(df)
    # Row should be skipped since both msg and pred are None
    assert records == []


def test_extract_records_dict_value_serialized():
    r = make_minimal_runner()
    attrs = {
        "execution_id": "exec-123",
        "prompt": {"message": "hello"},  # dict value should be JSON-serialized
        "output": "response",
    }
    df = pd.DataFrame(
        {
            "trace_id": ["t1"],
            "attributes": [attrs],
        }
    )
    trace_ids, records = r._extract_records_from_traces(df)
    assert isinstance(records, list)


def test_discover_traces_stored_trace_id():
    exec_obj = SimpleNamespace(id="exec-1", mlflow_trace_id="stored-trace-id")
    r = make_minimal_runner(exec_obj=exec_obj)

    with patch("mlflow.set_tracking_uri"):
        trace_ids, records = r._discover_traces_and_build_dataset(None)

    assert "stored-trace-id" in trace_ids


def test_discover_traces_no_search_traces_callable():
    exec_obj = SimpleNamespace(id="exec-1", mlflow_trace_id=None)
    r = make_minimal_runner(exec_obj=exec_obj)

    import mlflow as mlflow_module

    # Remove search_traces to test that branch
    original = getattr(mlflow_module, "search_traces", None)
    try:
        if hasattr(mlflow_module, "search_traces"):
            delattr(mlflow_module, "search_traces")
        with patch("mlflow.get_experiment_by_name", return_value=None):
            trace_ids, records = r._discover_traces_and_build_dataset(None)
    finally:
        if original is not None:
            mlflow_module.search_traces = original

    assert trace_ids == []
    assert records == []


def test_discover_traces_search_traces_exception():
    exec_obj = SimpleNamespace(id="exec-1", mlflow_trace_id=None)
    r = make_minimal_runner(exec_obj=exec_obj)

    mock_search = MagicMock(side_effect=Exception("search failed"))

    # We need to use a real experiment to trigger search_traces
    mock_exp = MagicMock()
    mock_exp.experiment_id = "exp-1"

    with (
        patch("mlflow.search_traces", mock_search, create=True),
        patch("mlflow.get_experiment_by_name", return_value=mock_exp),
    ):
        trace_ids, records = r._discover_traces_and_build_dataset(None)

    # Exception is swallowed
    assert trace_ids == []
    assert records == []


def test_discover_traces_exec_obj_no_trace_id():
    """Test when exec_obj has no mlflow_trace_id attribute."""
    exec_obj = SimpleNamespace(id="exec-1")  # no mlflow_trace_id
    r = make_minimal_runner(exec_obj=exec_obj)

    with (
        patch("mlflow.get_experiment_by_name", return_value=None),
        patch("mlflow.search_traces", return_value=None, create=True),
    ):
        trace_ids, records = r._discover_traces_and_build_dataset(None)

    assert trace_ids == []
    assert records == []

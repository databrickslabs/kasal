"""CI/CD artifact aggregation for a finished flow (parent process)."""

import json
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from src.services.flow_builder import cicd_artifacts as C

_URL = "https://example.com/download/1"
_ART = {"cicd_download_url": _URL, "cicd_type": "genie", "cicd_name": "Space"}


class TestParseArtifact:
    def test_dict_output(self):
        assert C.parse_artifact(dict(_ART)) == _ART

    def test_json_string_and_double_encoded_string(self):
        once = json.dumps(_ART)
        assert C.parse_artifact(once) == _ART
        assert C.parse_artifact(json.dumps(once)) == _ART

    @pytest.mark.parametrize("inner", [json.dumps(_ART), dict(_ART)])
    def test_trace_content_wrapper(self, inner):
        assert C.parse_artifact({"content": inner}) == _ART

    def test_serialized_space_is_kept(self):
        art = {**_ART, "cicd_serialized_space": {"tables": []}}
        assert C.parse_artifact(art)["cicd_serialized_space"] == {"tables": []}

    def test_missing_type_and_name_default_to_empty(self):
        assert C.parse_artifact({"cicd_download_url": _URL}) == {
            "cicd_download_url": _URL,
            "cicd_type": "",
            "cicd_name": "",
        }

    @pytest.mark.parametrize(
        "output",
        [{"content": [1, 2]}, {"other": 1}, "[1, 2]", {"cicd_download_url": ""}],
    )
    def test_no_artifact(self, output):
        assert C.parse_artifact(output) is None

    def test_invalid_json_raises_value_error(self):
        with pytest.raises(ValueError):
            C.parse_artifact("{not json")


class TestCollectArtifacts:
    def test_first_occurrence_wins_and_garbage_is_skipped(self):
        other = {**_ART, "cicd_download_url": "https://example.com/download/2"}
        outputs = [json.dumps(_ART), "{broken", {**_ART, "cicd_name": "dup"}, other]
        assert C.collect_artifacts(outputs) == [_ART, other]

    def test_unhashable_url_skips_that_output_only(self):
        """One malformed output must not drop every other artifact of the run."""
        bad = {"cicd_download_url": ["not", "a", "url"]}
        assert C.collect_artifacts([bad, dict(_ART)]) == [_ART]


class TestAttachArtifacts:
    def test_dict_result_gains_key_in_place(self):
        result = {"answer": 1}
        assert C.attach_artifacts(result, [_ART]) is result
        assert result["_cicd_all"] == [_ART]

    def test_json_object_string_is_re_encoded(self):
        out = json.loads(C.attach_artifacts(json.dumps({"answer": 1}), [_ART]))
        assert out == {"answer": 1, "_cicd_all": [_ART]}

    @pytest.mark.parametrize("text", ["plain prose", "[1, 2]", "3"])
    def test_other_strings_are_wrapped(self, text):
        out = json.loads(C.attach_artifacts(text, [_ART]))
        assert out == {"_result": text, "_cicd_all": [_ART]}

    def test_other_results_pass_through(self):
        assert C.attach_artifacts(None, [_ART]) is None


@pytest.mark.asyncio
async def test_with_cicd_artifacts_reads_the_runs_traces():
    @asynccontextmanager
    async def _session():
        yield object()

    service = MagicMock()
    service.return_value.outputs_containing = AsyncMock(return_value=[json.dumps(_ART)])
    with (
        patch("src.db.session.routed_scoped_session", _session),
        patch("src.services.trace.service.ExecutionTraceService", service),
    ):
        out = await C.with_cicd_artifacts("exec-1", {"answer": 1})

    service.return_value.outputs_containing.assert_awaited_once_with(
        "exec-1", "cicd_download_url"
    )
    assert out == {"answer": 1, "_cicd_all": [_ART]}


@pytest.mark.asyncio
async def test_with_cicd_artifacts_without_artifacts_returns_result_unchanged():
    @asynccontextmanager
    async def _session():
        yield object()

    service = MagicMock()
    service.return_value.outputs_containing = AsyncMock(return_value=[])
    with (
        patch("src.db.session.routed_scoped_session", _session),
        patch("src.services.trace.service.ExecutionTraceService", service),
    ):
        assert await C.with_cicd_artifacts("exec-1", "text") == "text"

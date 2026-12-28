"""What a crew skipped on checkpoint resume hands on (skipped_crew_output)."""

from types import SimpleNamespace

import pytest

from src.services.flow_builder.modules import skipped_crew_output as skipped
from src.services.flow_builder.modules.skip_placeholder import skipped_crew_of


def _flow(state=None, method_outputs=None):
    return SimpleNamespace(state=state, _method_outputs=method_outputs)


class TestCachedOutput:
    def test_persisted_method_outputs_come_first(self):
        flow = _flow({"m": "from state"}, {"m": "persisted"})
        assert skipped.cached_crew_output(flow, "m", "Crew", 1) == "persisted"

    @pytest.mark.parametrize(
        ("key", "value"),
        [
            ("m", "by method"),
            ("Crew", "by crew"),
            ("crew_1_output", "by sequence"),
            ("m_output", "by output key"),
            ("previous_output", "previous"),
        ],
    )
    def test_state_keys_in_order(self, key, value):
        flow = _flow({key: value})
        assert skipped.cached_crew_output(flow, "m", "Crew", 1) == value

    def test_an_object_state_is_read_by_attribute(self):
        flow = _flow(SimpleNamespace(Crew="attr"))
        assert skipped.cached_crew_output(flow, "m", "Crew", 1) == "attr"

    def test_the_given_output_is_the_last_resort(self):
        flow = _flow({})
        assert skipped.cached_crew_output(flow, "m", "Crew", 1, "given") == "given"
        assert skipped.cached_crew_output(flow, "m", "Crew", 1) is None


class TestRestoredOutput:
    def test_the_checkpoint_output_wins(self):
        flow = _flow({"m": "stale"})
        assert (
            skipped.restored_output(
                flow, "checkpoint", method_name="m", crew_name="Crew", crew_sequence=1
            )
            == "checkpoint"
        )

    def test_nothing_stored_gives_the_placeholder(self):
        output = skipped.restored_output(
            _flow({}), None, method_name="m", crew_name="Crew", crew_sequence=1
        )
        assert skipped_crew_of(output) == "Crew"

    def test_the_output_is_stored_for_downstream_crews(self):
        flow = _flow({})
        skipped.store_restored_output(
            flow, "out", "listener_0", "Crew", as_previous=True
        )
        assert flow.state == {
            "listener_0": "out",
            "Crew": "out",
            "previous_output": "out",
        }
        start = _flow({})
        skipped.store_restored_output(start, "out", "sp_0", "Crew", as_previous=False)
        assert "previous_output" not in start.state

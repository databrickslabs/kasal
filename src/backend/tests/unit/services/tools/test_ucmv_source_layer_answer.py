"""The generator's answer says whether the metric views read the source layer.

The DDL is emitted in every run (the reconciliation loop's probe uses it), so the answer carries
``source_layer_read_mode`` next to it: the deployer creates the layer only when that is true.
"""

from src.services.tools.uc_metric_view_generator_utils.source_layer_steps import (
    SourceLayerOutputs,
    build_source_layer_outputs,
)


def _build(config):
    return build_source_layer_outputs(
        pipeline=None,
        mquery_tables={},
        config=config,
        catalog="cat",
        schema="sch",
        yaml_output={},
        validate_against_pbi=False,
        access_token=None,
        workspace_id=None,
        dataset_id=None,
        pbi_api_base_url=None,
    )


def test_read_mode_on_is_reported_in_the_answer():
    outputs = _build({"read_from_source_layer": True})
    assert outputs.answer()["source_layer_read_mode"] is True


def test_read_mode_off_is_reported_as_false():
    assert _build({}).answer()["source_layer_read_mode"] is False
    assert (
        _build({"read_from_source_layer": "false"}).answer()["source_layer_read_mode"]
        is False
    )


def test_answer_keys_are_the_five_the_generator_returns():
    assert set(SourceLayerOutputs().answer()) == {
        "source_layer_ddl",
        "source_layer_read_mode",
        "source_column_check",
        "pbi_only_ingestion_tasks",
        "pbi_validation",
    }


def test_the_column_check_runs_in_read_mode_only():
    from src.services.tools.uc_metric_view_generator_utils.source_layer_steps import (
        checked_references,
    )

    ddl = {
        "T": {
            "ddl": "CREATE VIEW `c`.`s`.`src_t`\nAS\nSELECT a FROM x",
            "error": None,
        }
    }
    yaml_text = "version: '1.1'\nsource: c.s.src_t\nmeasures:\n  - name: m\n    expr: SUM(source.b)\n"
    report = checked_references({"T": yaml_text}, ddl)
    assert report["problems"] == {
        "T": ["measure m reads source.b, which src_t does not have"]
    }
    assert _build({}).answer()["source_column_check"] == {}

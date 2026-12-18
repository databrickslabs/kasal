"""The ``ucmv_output`` a flow hands a tool: in config -> generator -> validator -> deployer
the deployer is handed the validator's answer, which has the YAML but not the source layer;
the layer is taken from the generator answer it carries the views of."""

from src.services.flow_builder.modules.handoff_json import (
    ucmv_output_payload,
    wants_ucmv_output,
)

YAML = {"FT_A": "version: 1.1", "FT_B": "version: 1.1"}
GENERATOR = {
    "yaml": YAML,
    "sql": {},
    "source_layer_ddl": {"FT_A": {"ddl": "CREATE VIEW x\nAS\nSELECT 1"}},
    "source_layer_read_mode": True,
}
VALIDATOR = {"summary": {}, "yaml": YAML}


def test_the_validator_answer_gets_the_generator_source_layer():
    payload = ucmv_output_payload(VALIDATOR, [VALIDATOR, GENERATOR])
    assert payload["source_layer_ddl"] == GENERATOR["source_layer_ddl"]
    assert payload["source_layer_read_mode"] is True
    assert payload["summary"] == {} and "source_layer_ddl" not in VALIDATOR


def test_an_answer_with_its_own_layer_is_unchanged():
    assert ucmv_output_payload(GENERATOR, [GENERATOR]) is GENERATOR


def test_a_layer_of_other_views_is_not_taken():
    other = {**GENERATOR, "yaml": {"FT_A": "version: 1.1"}}  # lacks FT_B
    assert ucmv_output_payload(VALIDATOR, [VALIDATOR, other]) is VALIDATOR


def test_no_generator_answer_leaves_it_as_it_is():
    assert ucmv_output_payload(VALIDATOR, [VALIDATOR]) is VALIDATOR
    assert ucmv_output_payload({"yaml": {}}, [GENERATOR]) == {"yaml": {}}


def test_wants_ucmv_output():
    assert wants_ucmv_output({"ucmv_output": None})
    assert wants_ucmv_output({"ucmv_output": "null"})
    assert not wants_ucmv_output({"ucmv_output": '{"yaml": {}}'})
    assert not wants_ucmv_output({"ucmv_output": None, "yaml_specs_json": '{"a": 1}'})
    assert wants_ucmv_output({"ucmv_output": "", "yaml_specs_json": "{}"})

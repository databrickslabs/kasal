"""The generate run hands its source-layer DDL to the deploy run as ``source_layer_ddl.json``.

The file exists whenever the generator answered, so the deploy run's ``${output:...}`` resolves;
it holds the DDL only when the metric views read the layer, and ``{}`` otherwise.
"""

import json

from kasal.sdk.artifacts import write_run_outputs
from kasal.sdk.handoff import SOURCE_LAYER_FILE, source_layer_text

DDL = {
    "Dim": {
        "ddl": "CREATE OR REPLACE MATERIALIZED VIEW `cat`.`sch`.`src_dim` AS SELECT 1",
        "todo_steps": [],
        "error": None,
    }
}
YAML = {"sales": "version: 1.1\nsource: cat.sch.src_dim\n"}


def _answer(read_mode, ddl=DDL) -> dict:
    answer = {"yaml": YAML, "sql": {"sales": "CREATE OR REPLACE VIEW ..."}}
    if read_mode is not None:
        answer["source_layer_read_mode"] = read_mode
    if ddl is not None:
        answer["source_layer_ddl"] = ddl
    return answer


def _write(tmp_path, answer, secrets=()):
    return write_run_outputs(
        tmp_path,
        execution={"execution_id": "run-1", "status": "COMPLETED", "result": answer},
        history=[],
        traces=[],
        secrets=secrets,
    )


def test_read_mode_on_writes_the_layer_ddl_for_the_deploy_run(tmp_path):
    written = _write(tmp_path, _answer(True))
    assert (tmp_path / SOURCE_LAYER_FILE).is_file()
    assert json.loads((tmp_path / SOURCE_LAYER_FILE).read_text()) == DDL
    assert written.skipped == ()


def test_read_mode_off_writes_an_empty_map_not_the_ddl(tmp_path):
    _write(tmp_path, _answer(False))
    assert json.loads((tmp_path / SOURCE_LAYER_FILE).read_text()) == {}


def test_an_answer_without_the_read_mode_key_writes_an_empty_map(tmp_path):
    _write(tmp_path, _answer(None))
    assert json.loads((tmp_path / SOURCE_LAYER_FILE).read_text()) == {}


def test_no_generator_answer_writes_no_file(tmp_path):
    _write(tmp_path, {"unrelated": True})
    assert not (tmp_path / SOURCE_LAYER_FILE).exists()


def test_a_layer_ddl_that_holds_a_credential_is_not_written(tmp_path):
    secret = "s3cr3t-value-for-the-test"
    leaking = {
        "Dim": {
            "ddl": "CREATE OR REPLACE VIEW `cat`.`sch`.`src_dim` AS SELECT '"
            + secret
            + "' AS x",
            "error": None,
        }
    }
    written = _write(tmp_path, _answer(True, leaking), secrets=(secret,))
    assert not (tmp_path / SOURCE_LAYER_FILE).exists()
    assert SOURCE_LAYER_FILE in written.skipped


def test_source_layer_text_is_none_without_an_answer():
    assert source_layer_text({}) is None
    assert json.loads(source_layer_text(_answer(True))) == DDL
    assert json.loads(source_layer_text(_answer(False))) == {}

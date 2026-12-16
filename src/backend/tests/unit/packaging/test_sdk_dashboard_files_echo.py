"""A tool that echoes the input it was handed does not leave that input's files.

The UCMV Genie Config Generator answers with its ``ucmv_output``, the deployer's
answer it was given; ``out/genie_config/deployed_views.json`` was written from
it as if the Genie config run had deployed the views.
"""

import json

from kasal.sdk.dashboard_files import DEPLOYED_VIEWS_FILE, dashboard_texts
from tests.unit.packaging.test_sdk_dashboard_chain import DEPLOY, MAPPING, REPORT

GENIE_CONFIG = {
    "space_title": "Sales",
    "catalog": "main",
    "schema_name": "example_schema",
    "additional_tables": "",
    "ucmv_output": json.dumps(DEPLOY),
}


def test_an_echoed_deploy_answer_writes_no_deployed_views():
    assert dashboard_texts(GENIE_CONFIG, []) == {}


def test_echoed_report_and_mappings_write_nothing():
    echoed = {
        "summary": {},
        "report_references_json": json.dumps(REPORT),
        "visual_mappings_json": json.dumps(MAPPING),
    }
    assert dashboard_texts(echoed, []) == {}


def test_the_deployers_own_answer_still_writes_it():
    assert DEPLOYED_VIEWS_FILE in dashboard_texts(DEPLOY, [])
    assert DEPLOYED_VIEWS_FILE in dashboard_texts({"content": json.dumps(DEPLOY)}, [])
    assert DEPLOYED_VIEWS_FILE in dashboard_texts(GENIE_CONFIG, [DEPLOY])

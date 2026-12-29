"""quickstart's databricks.yml rewrite: only the Lakebase the app uses stays, filled in."""

import pytest

# The template's ``scripts`` package is imported by the ``quickstart`` fixture; this
# import is what places the suite beside the exporter that ships it.
from src.services.export.databricks_app_exporter import TEMPLATE_DIR

BUNDLE = """resources:
  apps:
    my_bundle:
      config:
        env:
          - name: MLFLOW_EXPERIMENT_ID
            value_from: "experiment"
          # Provisioned Lakebase config
          - name: LAKEBASE_INSTANCE_NAME
            value: "<your-lakebase-instance-name>"
          # Autoscaling Lakebase config
          # - name: LAKEBASE_AUTOSCALING_ENDPOINT
          #   value_from: "postgres"
          - name: CHAT_APP_PORT
            value: "3000"

      resources:
        - name: 'experiment'
          experiment:
            experiment_id: ""
        # Use for provisioned lakebase resource
        - name: 'database'
          database:
            instance_name: '<your-lakebase-instance-name>'
            database_name: 'databricks_postgres'
            permission: 'CAN_CONNECT_AND_CREATE'
        #
        # Autoscaling postgres resource
        # - name: 'postgres'
        #   postgres:
        #     branch: ""
        #     database: ""
        #     permission: 'CAN_CONNECT_AND_CREATE'

targets:
  dev:
    default: true
"""

PROVISIONED = {"type": "provisioned", "instance_name": "db1"}
AUTOSCALING = {
    "type": "autoscaling",
    "endpoint": "projects/p/branches/b/endpoints/primary",
    "branch": "projects/p/branches/b",
    "database": "projects/p/branches/b/databases/d",
}


@pytest.fixture
def bundle_lakebase(quickstart):
    assert (TEMPLATE_DIR / "scripts" / "quickstart_steps").is_dir()
    return quickstart("quickstart_steps.bundle_lakebase")


def rewrite(module, content, config):
    content = module.replace_lakebase_env_vars(content, config)
    return module.replace_lakebase_resource(content, config)


class TestEnvVars:
    def test_provisioned_keeps_only_the_instance_name(self, bundle_lakebase):
        out = bundle_lakebase.replace_lakebase_env_vars(BUNDLE, PROVISIONED)
        assert (
            '          - name: LAKEBASE_INSTANCE_NAME\n            value: "db1"' in out
        )
        assert "LAKEBASE_AUTOSCALING_ENDPOINT" not in out
        assert "Lakebase config" not in out
        # The env vars around them are untouched.
        assert '- name: CHAT_APP_PORT\n            value: "3000"' in out

    def test_autoscaling_reads_the_endpoint_from_the_postgres_resource(
        self, bundle_lakebase
    ):
        out = bundle_lakebase.replace_lakebase_env_vars(BUNDLE, AUTOSCALING)
        assert (
            '          - name: LAKEBASE_AUTOSCALING_ENDPOINT\n            value_from: "postgres"'
        ) in out
        assert "LAKEBASE_INSTANCE_NAME" not in out

    def test_a_bundle_without_lakebase_env_vars_is_returned_unchanged(
        self, bundle_lakebase
    ):
        content = "resources:\n  apps: {}"
        assert (
            bundle_lakebase.replace_lakebase_env_vars(content, PROVISIONED) == content
        )


class TestResourceEntry:
    def test_provisioned_fills_the_database_entry_and_drops_postgres(
        self, bundle_lakebase
    ):
        out = bundle_lakebase.replace_lakebase_resource(BUNDLE, PROVISIONED)
        assert (
            "        - name: 'database'\n"
            "          database:\n"
            "            instance_name: 'db1'\n"
            "            database_name: 'databricks_postgres'\n"
            "            permission: 'CAN_CONNECT_AND_CREATE'\n"
        ) in out
        assert "# - name: 'postgres'" not in out
        assert "postgres resource" not in out
        assert "lakebase resource" not in out

    def test_autoscaling_fills_the_postgres_entry_and_drops_database(
        self, bundle_lakebase
    ):
        out = bundle_lakebase.replace_lakebase_resource(BUNDLE, AUTOSCALING)
        assert (
            "        - name: 'postgres'\n"
            "          postgres:\n"
            '            branch: "projects/p/branches/b"\n'
            '            database: "projects/p/branches/b/databases/d"\n'
            "            permission: 'CAN_CONNECT_AND_CREATE'\n"
        ) in out
        assert "- name: 'database'" not in out
        assert "instance_name" not in out

    def test_switching_back_to_provisioned_restores_the_database_entry(
        self, bundle_lakebase
    ):
        autoscaled = rewrite(bundle_lakebase, BUNDLE, AUTOSCALING)
        out = rewrite(bundle_lakebase, autoscaled, PROVISIONED)
        assert "instance_name: 'db1'" in out
        assert "- name: 'postgres'" not in out
        assert "- name: LAKEBASE_INSTANCE_NAME" in out

    def test_a_rewrite_is_idempotent(self, bundle_lakebase):
        for config in (PROVISIONED, AUTOSCALING):
            once = rewrite(bundle_lakebase, BUNDLE, config)
            assert rewrite(bundle_lakebase, once, config) == once

    def test_a_bundle_without_lakebase_gets_no_postgres_entry(self, bundle_lakebase):
        content = (
            "resources:\n"
            "  apps:\n"
            "    a:\n"
            "      resources:\n"
            "        - name: 'experiment'\n"
            "          experiment:\n"
            '            experiment_id: ""\n'
        )
        assert (
            bundle_lakebase.replace_lakebase_resource(content, AUTOSCALING) == content
        )

    def test_a_bundle_without_a_database_entry_gets_one_after_the_last_resource(
        self, bundle_lakebase
    ):
        content = (
            "      resources:\n"
            "        - name: 'experiment'\n"
            "          experiment:\n"
            '            experiment_id: ""\n'
            "\n"
            "targets: {}\n"
        )
        out = bundle_lakebase.replace_lakebase_resource(content, PROVISIONED)
        assert out == (
            "      resources:\n"
            "        - name: 'experiment'\n"
            "          experiment:\n"
            '            experiment_id: ""\n'
            "        - name: 'database'\n"
            "          database:\n"
            "            instance_name: 'db1'\n"
            "            database_name: 'databricks_postgres'\n"
            "            permission: 'CAN_CONNECT_AND_CREATE'\n"
            "\n"
            "targets: {}\n"
        )

    def test_the_insert_point_is_after_the_last_entry_body(self, bundle_lakebase):
        lines = ["  - name: a", "    x: 1", "  - name: b", "    y: 2", "", "z: 3"]
        assert bundle_lakebase.find_last_resource_insert_idx(lines) == 4
        assert bundle_lakebase.find_last_resource_insert_idx(["a: 1"]) is None

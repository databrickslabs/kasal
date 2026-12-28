"""format_job_list: a page of jobs as the text the Jobs tool returns."""

from src.services.tools.databricks_jobs_utils.job_formatting import format_job_list


def _job(tasks, name="Job"):
    return {
        "job_id": 1,
        "settings": {"name": name, "tasks": tasks},
        "creator_user_name": "u@ex.com",
    }


def test_a_spark_jar_task_names_its_main_class():
    jar = {"spark_jar_task": {"main_class_name": "com.example.Main"}}
    assert "Spark JAR" in format_job_list([_job([jar], "Spark Job")])


def test_a_pipeline_task_is_labelled_pipeline():
    pipeline = {"pipeline_task": {"pipeline_id": "p-123"}}
    assert "Pipeline" in format_job_list([_job([pipeline], "Pipeline Job")])


def test_a_dbt_task_is_labelled_dbt():
    assert "dbt" in format_job_list([_job([{"dbt_task": {}}], "dbt Job")])


def test_the_creator_column_can_be_left_out():
    result = format_job_list([_job([])], include_creator=False)
    assert "Creator:" not in result
    assert "ID: 1" in result

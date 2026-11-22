"""DAG integrity tests — run inside the Airflow image (CI and `docker compose run --rm airflow-test`)."""

from pathlib import Path

import pytest
from airflow.models.dagbag import DagBag

DAGS = Path(__file__).resolve().parents[1] / "dags"


@pytest.fixture(scope="module")
def dag():
    bag = DagBag(dag_folder=str(DAGS), include_examples=False)
    assert bag.import_errors == {}
    return bag.dags["paylake_daily"]  # parsed object; get_dag() would query the metadata DB


def test_task_order(dag):
    order = ["wait_for_landing", "bronze_ingest", "silver", "dq_silver", "raw_vault.hubs", "raw_vault.links",
             "raw_vault.sats", "dq_vault", "gold_marts", "dq_gold"]
    for upstream, downstream in zip(order, order[1:], strict=False):
        assert downstream in dag.get_task(upstream).downstream_task_ids, (upstream, downstream)


def test_history_loads_in_date_order(dag):
    assert dag.max_active_runs == 1 and dag.catchup
    for t in ["silver", "raw_vault.hubs", "raw_vault.links", "raw_vault.sats"]:
        assert dag.get_task(t).depends_on_past, t


def test_quality_gates_never_retry(dag):
    for t in ["dq_silver", "dq_vault", "dq_gold"]:
        assert dag.get_task(t).retries == 0


def test_tasks_pass_the_batch_date(dag):
    for t in ["silver", "raw_vault.sats", "dq_silver"]:
        assert "--date {{ ds }}" in dag.get_task(t).bash_command


def test_sensor_does_not_hold_a_worker(dag):
    assert dag.get_task("wait_for_landing").mode == "reschedule"

"""paylake_daily — one run per delivery batch (the logical date `ds` *is* the batch date).

    wait_for_landing ─► bronze_ingest ─► silver ─► dq_silver ─► raw_vault[hubs ─► links ─► sats] ─► dq_vault
                                                                                      ─► gold_marts ─► dq_gold

Design choices (the interview talking points):
  * Idempotent tasks: every task can be re-run for its date with the same result (replaceWhere, anti-join inserts,
    order-independent MERGE). So `retries` and `airflow tasks clear` are always safe.
  * Order matters for history (SCD2, satellites): `max_active_runs=1` + `depends_on_past=True` on the loading
    tasks guarantee batches load in date order, also during backfills.
  * Quality gates are tasks with `retries=0`: a gate failure is a data problem, retrying won't fix it.
  * The sensor uses `mode="reschedule"`, so waiting for a late upstream delivery doesn't occupy a worker slot.
  * Locally every Spark task runs in the 1-slot `spark_local` pool (embedded Derby metastore = one JVM at a time).
    On Databricks the same graph runs as a Databricks job (see databricks.yml) and this pool is not needed.
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.sensors.python import PythonSensor
from airflow.sdk import DAG, TaskGroup, chain

LANDING = Path(os.environ.get("PAYLAKE_LANDING", f"{os.environ.get('PAYLAKE_DATA', '/data')}/landing"))
SPARK_POOL = os.environ.get("PAYLAKE_SPARK_POOL", "spark_local")


def batch_landed(ds: str) -> bool:
    """Upstream writes a `_ready/<date>` marker after the whole batch is delivered."""
    return (LANDING / "_ready" / ds).exists()


def paylake(task_id: str, args: str, **kw) -> BashOperator:
    return BashOperator(task_id=task_id, bash_command=f"paylake {args}", pool=SPARK_POOL, **kw)


with DAG(
    dag_id="paylake_daily",
    description="Payments lakehouse: bronze -> silver -> Data Vault -> Kimball marts, with quality gates",
    schedule="@daily",
    start_date=datetime(2026, 10, 1),
    end_date=datetime(2026, 10, 14),  # the demo dataset; remove for a real, open-ended schedule
    catchup=True,
    max_active_runs=1,
    default_args={
        "owner": "data-platform",
        "retries": 2,
        "retry_delay": timedelta(minutes=1),
        "execution_timeout": timedelta(minutes=30),
    },
    tags=["paylake", "lakehouse", "data-vault"],
    doc_md=__doc__,
) as dag:
    wait = PythonSensor(
        task_id="wait_for_landing",
        python_callable=batch_landed,
        op_kwargs={"ds": "{{ ds }}"},
        mode="reschedule",
        poke_interval=60,
        timeout=int(timedelta(hours=6).total_seconds()),
    )
    bronze = paylake("bronze_ingest", "bronze")
    silver = paylake("silver", "silver --date {{ ds }}", depends_on_past=True)
    dq_silver = paylake("dq_silver", "check --layer silver --date {{ ds }}", retries=0)

    with TaskGroup("raw_vault", tooltip="Data Vault 2.0 load order: hubs, then links, then satellites") as raw_vault:
        hubs = paylake("hubs", "vault --part hubs --date {{ ds }}", depends_on_past=True)
        links = paylake("links", "vault --part links --date {{ ds }}", depends_on_past=True)
        sats = paylake("sats", "vault --part sats --date {{ ds }}", depends_on_past=True)
        chain(hubs, links, sats)

    dq_vault = paylake("dq_vault", "check --layer vault --date {{ ds }}", retries=0)
    gold = paylake("gold_marts", "gold")
    dq_gold = paylake("dq_gold", "check --layer gold --date {{ ds }}", retries=0)

    chain(wait, bronze, silver, dq_silver, raw_vault, dq_vault, gold, dq_gold)

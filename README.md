# paylake

A payments lakehouse for a (synthetic) Dutch retail bank, built the way Dutch data teams build them: **PySpark + Delta Lake** in a medallion architecture, a **Data Vault 2.0** integration layer, a **Kimball** star schema with SCD2, **Airflow** orchestration, a **Databricks Asset Bundle** for Unity Catalog and serverless jobs, and **Azure DevOps** CI/CD.

```
 core banking (CSV, CDC)   ┐                 ┌ silver.customers / accounts / …  (typed change logs)
 card switch (JSON events) ┴─► landing ─► bronze ─┤ silver.payment_events  ─► MERGE ─► silver.payments
     with injected defects        (Auto Loader /  └ silver.quarantine (reason + original payload)
                                   availableNow)          │
                                                          ▼
                       vault: hubs ─► links ─► satellites (insert-only, hashdiff)
                                                          │
                                                          ▼
           gold: dim_customer (SCD2) · dim_account · dim_merchant · dim_date · fct_payments (as-of join)
                                                          │
                                                          ▼
                                   sql/analytics: 8 advanced SQL questions (window functions, CTEs)
          quality gates between every layer → ops.dq_results; a failing gate stops the run
```

## Run it

Everything runs in Docker. No local Java or Spark is needed.

```bash
docker compose build spark
docker compose run --rm spark paylake generate             # 14 daily batches → /data/landing
docker compose run --rm spark paylake run-all              # bronze → silver → vault → gold, with gates
docker compose run --rm spark paylake sql sql/analytics/02_velocity_alerts.sql
docker compose run --rm spark pytest                       # 36 tests: generator, silver, vault, marts, SQL (~6 min)

docker compose up airflow                                  # same pipeline as a DAG: http://localhost:8080
docker compose run --rm airflow-test                       # DAG integrity tests
```

On Databricks (Free Edition works): `databricks bundle deploy -t dev`, then `databricks bundle run paylake_demo_data` and `databricks bundle run paylake_daily --params batch_date=2026-10-01`. See [databricks.yml](databricks.yml).

## What it demonstrates

| Skill | Where |
|---|---|
| **PySpark + Delta Lake** | Incremental, exactly-once ingestion with `trigger(availableNow)` (Auto Loader on Databricks): [bronze.py](src/paylake/bronze.py). Idempotent `replaceWhere` partition overwrites and an order-independent **Delta MERGE**: [silver.py](src/paylake/silver.py) |
| **Data Vault 2.0** | Hubs, links (including many-to-many joint accounts), satellites with hashdiff, insert-only and idempotent, late-arriving changes, PII satellite: [vault.py](src/paylake/vault.py), [docs/data-vault.md](docs/data-vault.md) |
| **Kimball modelling** | SCD2 customer dimension, point-in-time fact join, unknown members, conformed date dimension: [marts.py](src/paylake/marts.py) |
| **Advanced SQL** | Running totals, RANGE windows for fraud velocity, top-N with ties, gaps and islands, SCD2 attribution, percentiles with FILTER, ROW_NUMBER dedup, LAG trends: [sql/analytics/](sql/analytics/). Each one is tested against hand-computed answers. |
| **Data quality** | Quarantine with reasons instead of silent drops, SQL quality gates between layers, `ops.dq_results` audit trail: [quality.py](src/paylake/quality.py) |
| **Airflow** | Airflow 3 DAG with a sensor in reschedule mode, `depends_on_past` for history loads, gates with `retries=0`, TaskGroup for vault load order, pools: [paylake_daily.py](airflow/dags/paylake_daily.py) |
| **Databricks / Unity Catalog** | Asset Bundle with a serverless wheel job, UC schemas and a Volume, dev/prod targets: [databricks.yml](databricks.yml), [resources/](resources/) |
| **CI/CD for data** | Azure DevOps: lint → Spark tests → DAG tests → bundle validate → deploy dev → **approval** → prod: [azure-pipelines.yml](azure-pipelines.yml). GitHub Actions mirror: [ci.yml](.github/workflows/ci.yml) |

## Testing against ground truth

The generator injects realistic defects with a fixed seed and **counts each one** in a per-batch manifest. The tests then check the pipeline against those counts, not against its own output:

| Defect in the deliveries | What the pipeline does | Test |
|---|---|---|
| Exact re-deliveries within a batch, and re-sent events from yesterday | Dedup on `event_id`; anti-join against earlier batches | silver rows = manifest `valid_new`, every event_id once |
| Truncated JSON, missing account, `abc` / negative amounts, year-2099 timestamps, unknown event types | Quarantined with the reason and the raw line | quarantine counts by reason = manifest, per batch |
| `"12,50"` (Dutch decimal comma), string amounts, `+01:00` offsets, zone-less timestamps, `eur` | Parsed and normalised to UTC (valid, not quarantined) | hand-written parsing unit test |
| Settlements and reversals arriving 1–2 batches after authorisation | Order-independent MERGE converges | replaying all batches newest-first leaves `silver.payments` identical |
| Customers moving city or changing segment (CDC) | New satellite row, then a new SCD2 version | facts attach to the version valid at payment time; ≥1 fact on a historical version |
| Payments at merchants unknown to core banking | Hub row without a satellite, then an *Unknown merchant* member | no revenue lost: fact amount = silver amount |
| Re-running any batch | — | silver and vault table counts unchanged |

The quality gates have already caught one real bug. An SCD2 `otherwise("valid_from")` was read as a string literal, which nulled every later version. The gold gate ("customer resolved as-of") failed the run before anything was published.

## Layout

```
src/paylake/        generate · bronze · silver · vault · marts · quality · analytics · cli
sql/analytics/      advanced SQL, one business question per file
tests/              pipeline tests (one shared Spark session + one end-to-end run)
airflow/            Dockerfile, DAG, DAG tests
databricks.yml      Asset Bundle (+ resources/)
azure-pipelines.yml Azure DevOps CI/CD
```

## Roadmap

- [x] **M1** Medallion pipeline, Data Vault 2.0, Kimball marts, quality gates, advanced SQL, Airflow, Databricks bundle, Azure DevOps + GitHub CI
- [ ] **M2** Query tuning write-up with measured numbers: partition pruning, Z-ORDER / liquid clustering, broadcast vs sort-merge joins, AQE, small-file compaction
- [ ] **M3** Deploy to Databricks Free Edition and record a run
- [ ] **M4** Kafka: card-switch events as a stream (Structured Streaming from Kafka into bronze)
- [ ] **M5** GDPR: right-to-be-forgotten on `sat_customer_pii` + Delta `VACUUM`, PII column masking, retention policy
- [ ] **M6** Great Expectations or DQX checks, Polars comparison, an A/B-test analysis on payment conversion

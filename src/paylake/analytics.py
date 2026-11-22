"""Run the advanced-SQL files in sql/analytics against whichever catalog/schema is configured.

Queries refer to tables as `{gold.fct_payments}`; the placeholder becomes `gold.fct_payments` locally,
`paylake_dev.gold.fct_payments` in Unity Catalog, or a fixture schema in tests.
"""

from __future__ import annotations

import re
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from paylake.config import Settings


def render(sql: str, resolve) -> str:
    return re.sub(r"\{(\w+)\.(\w+)\}", lambda m: resolve(m.group(1), m.group(2)), sql)


def run_sql(spark: SparkSession, sql: str, resolve) -> DataFrame:
    body = "\n".join(line for line in sql.splitlines() if not line.strip().startswith("--")).strip().rstrip(";")
    return spark.sql(render(body, resolve))


def run_sql_file(spark: SparkSession, s: Settings, path: str | Path) -> DataFrame:
    return run_sql(spark, Path(path).read_text(encoding="utf-8"), s.t)

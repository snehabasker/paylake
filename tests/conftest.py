"""One Spark session and one small end-to-end pipeline run per test session (Spark startup is the slow part)."""

from __future__ import annotations

import os
import tempfile
from dataclasses import dataclass
from datetime import date
from pathlib import Path

import pytest

_TMP = Path(tempfile.mkdtemp(prefix="paylake-test-"))
os.environ["PAYLAKE_DATA"] = str(_TMP)  # must be set before the Spark session/metastore is created
os.environ.setdefault("PAYLAKE_SHUFFLE_PARTITIONS", "4")

DAYS = 4


@dataclass
class Run:
    settings: object
    manifests: list[dict]
    batches: list[str]


@pytest.fixture(scope="session")
def spark():
    from paylake.spark import get_spark

    s = get_spark("paylake-tests")
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


@pytest.fixture(scope="session")
def pipeline(spark) -> Run:
    from paylake import bronze, marts, quality, silver, vault
    from paylake.config import load_settings
    from paylake.generate import GenConfig, generate
    from paylake.spark import ensure_schemas

    s = load_settings()
    ensure_schemas(spark, s)
    manifests = generate(GenConfig(start=date(2026, 10, 1), days=DAYS, customers=250, merchants=60,
                                   payments_per_day=400, seed=7), s.landing)
    batches = [m["batch_date"] for m in manifests]
    bronze.ingest_all(spark, s)
    for bd in batches:
        silver.build_all(spark, s, bd)
        quality.run_checks(spark, s, "silver", bd)
        vault.build_all(spark, s, bd)
        quality.run_checks(spark, s, "vault", bd)
    marts.build_all(spark, s)
    return Run(s, manifests, batches)


def count(spark, table: str, where: str = "true") -> int:
    return spark.table(table).where(where).count()

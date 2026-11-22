"""Where things live. The same code runs locally (Hive metastore + local paths) and on Databricks (Unity Catalog
three-level names + Volumes) — only these settings change."""

from __future__ import annotations

import os
from dataclasses import dataclass

LAYERS = ("bronze", "silver", "vault", "gold", "ops")


@dataclass(frozen=True)
class Settings:
    catalog: str | None  # None locally (spark_catalog); e.g. "paylake_dev" in Unity Catalog
    landing: str  # where upstream systems drop files
    checkpoints: str  # streaming checkpoints for incremental ingestion
    use_autoloader: bool  # Databricks Auto Loader (cloudFiles) vs open-source file streaming

    def t(self, layer: str, name: str) -> str:
        """Fully qualified table name: `silver.payments` locally, `paylake_dev.silver.payments` in UC."""
        return f"{self.catalog}.{layer}.{name}" if self.catalog else f"{layer}.{name}"

    def schema(self, layer: str) -> str:
        return f"{self.catalog}.{layer}" if self.catalog else layer


def is_databricks() -> bool:
    return "DATABRICKS_RUNTIME_VERSION" in os.environ


def data_root() -> str:
    return os.environ.get("PAYLAKE_DATA", os.path.abspath("data"))


def load_settings() -> Settings:
    if is_databricks():
        catalog = os.environ.get("PAYLAKE_CATALOG", "paylake_dev")
        volume = f"/Volumes/{catalog}/landing/files"
        return Settings(
            catalog=catalog,
            landing=os.environ.get("PAYLAKE_LANDING", f"{volume}/raw"),
            checkpoints=os.environ.get("PAYLAKE_CHECKPOINTS", f"{volume}/_checkpoints"),
            use_autoloader=True,
        )
    root = data_root()
    return Settings(
        catalog=os.environ.get("PAYLAKE_CATALOG") or None,
        landing=os.environ.get("PAYLAKE_LANDING", f"{root}/landing"),
        checkpoints=os.environ.get("PAYLAKE_CHECKPOINTS", f"{root}/checkpoints"),
        use_autoloader=False,
    )

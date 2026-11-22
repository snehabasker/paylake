"""paylake CLI — one entry point for local runs, Airflow tasks and Databricks job tasks.

  paylake generate [--days 14]                 synthetic upstream deliveries into the landing zone
  paylake bronze                               ingest all new landing files (incremental)
  paylake silver   --date 2026-10-01           clean + quarantine + MERGE one batch
  paylake vault    --date 2026-10-01 [--part hubs|links|sats]   load the raw vault for one batch
  paylake gold                                 rebuild the star schema from the vault
  paylake check    --layer silver|vault|gold   data-quality gate (non-zero exit on failure)
  paylake run-all                              every landed batch in order, end to end (no Airflow needed)
  paylake sql sql/analytics/01_running_balance.sql
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from datetime import date
from pathlib import Path


def _log(step: str, result, t0: float) -> None:
    print(json.dumps({"step": step, "seconds": round(time.time() - t0, 1), "result": result}, default=str))


def landed_batches(landing: str) -> list[str]:
    ready = Path(landing) / "_ready"
    return sorted(p.name for p in ready.iterdir()) if ready.exists() else []


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="paylake")
    ap.add_argument("--catalog", help="Unity Catalog name (Databricks); overrides PAYLAKE_CATALOG")
    sub = ap.add_subparsers(dest="cmd", required=True)
    g = sub.add_parser("generate")
    g.add_argument("--days", type=int, default=14)
    g.add_argument("--customers", type=int, default=2000)
    g.add_argument("--payments-per-day", type=int, default=3000)
    g.add_argument("--start", default="2026-10-01")
    g.add_argument("--seed", type=int, default=42)
    sub.add_parser("bronze")
    sub.add_parser("silver").add_argument("--date", required=True)
    v = sub.add_parser("vault")
    v.add_argument("--date", required=True)
    v.add_argument("--part", choices=["hubs", "links", "sats", "all"], default="all")
    sub.add_parser("gold")
    c = sub.add_parser("check")
    c.add_argument("--layer", required=True, choices=["silver", "vault", "gold"])
    c.add_argument("--date")
    sub.add_parser("run-all")
    q = sub.add_parser("sql")
    q.add_argument("file")
    q.add_argument("--limit", type=int, default=20)
    args = ap.parse_args(argv)
    if args.catalog:
        import os

        os.environ["PAYLAKE_CATALOG"] = args.catalog

    from paylake.config import load_settings

    s = load_settings()
    t0 = time.time()
    if args.cmd == "generate":
        from paylake.generate import GenConfig, generate

        cfg = GenConfig(start=date.fromisoformat(args.start), days=args.days, customers=args.customers,
                        payments_per_day=args.payments_per_day, seed=args.seed)
        manifests = generate(cfg, s.landing)
        _log("generate", {"batches": len(manifests), "landing": s.landing}, t0)
        return 0

    from paylake import bronze, marts, quality, silver, vault
    from paylake.spark import ensure_schemas, get_spark

    spark = get_spark()
    ensure_schemas(spark, s)
    if args.cmd == "bronze":
        _log("bronze", bronze.ingest_all(spark, s), t0)
    elif args.cmd == "silver":
        _log("silver", silver.build_all(spark, s, args.date), t0)
    elif args.cmd == "vault":
        loader = {"hubs": vault.load_hubs, "links": vault.load_links, "sats": vault.load_sats,
                  "all": vault.build_all}[args.part]
        _log(f"vault:{args.part}", loader(spark, s, args.date), t0)
    elif args.cmd == "gold":
        _log("gold", marts.build_all(spark, s), t0)
    elif args.cmd == "check":
        try:
            res = quality.run_checks(spark, s, args.layer, args.date)
        except quality.QualityGateFailed as e:
            print(f"QUALITY GATE FAILED [{args.layer}]: {e}", file=sys.stderr)
            return 2
        _log(f"check:{args.layer}", {"checks": len(res), "warnings": [r["check"] for r in res if not r["passed"]]},
             t0)
    elif args.cmd == "run-all":
        _log("bronze", bronze.ingest_all(spark, s), t0)
        for bd in landed_batches(s.landing):
            t1 = time.time()
            silver.build_all(spark, s, bd)
            quality.run_checks(spark, s, "silver", bd)
            vault.build_all(spark, s, bd)
            quality.run_checks(spark, s, "vault", bd)
            _log(f"batch {bd}", "ok", t1)
        t1 = time.time()
        _log("gold", marts.build_all(spark, s), t1)
        quality.run_checks(spark, s, "gold")
        _log("run-all", "ok", t0)
    elif args.cmd == "sql":
        from paylake.analytics import run_sql_file

        run_sql_file(spark, s, args.file).show(args.limit, truncate=False)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

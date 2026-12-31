"""Create the Genie Agents and score them on genie/questions.json.

  uv run --with databricks-sdk python genie/run.py create --profile paylake
  uv run --with databricks-sdk python genie/run.py eval   --profile paylake --variant bare|curated
  uv run --with databricks-sdk python genie/run.py ask    --profile paylake "What was spend yesterday?"

Genie's API allows only a few questions a minute, so eval paces itself. API failures are reported as errors,
separately from wrong answers.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

HERE = Path(__file__).parent
sys.path.insert(0, str(HERE))

from score import matches  # noqa: E402
from space import build  # noqa: E402

TITLES = {"bare": "Paylake payments (bare baseline)", "curated": "Paylake payments"}
STATE = HERE / ".spaces.json"  # workspace-specific ids, gitignored
API = "/api/2.0/genie/spaces"


def run_query(w, warehouse: str, sql: str) -> tuple[list[str], list[list]]:
    """Column names and rows."""
    r = w.api_client.do("POST", "/api/2.0/sql/statements",
                        body={"warehouse_id": warehouse, "statement": sql, "wait_timeout": "50s"})
    while r["status"]["state"] in ("PENDING", "RUNNING"):
        time.sleep(2)
        r = w.api_client.do("GET", f"/api/2.0/sql/statements/{r['statement_id']}")
    if r["status"]["state"] != "SUCCEEDED":
        raise RuntimeError(r["status"].get("error", {}).get("message", r["status"]["state"]))
    columns = [c["name"] for c in r["manifest"]["schema"].get("columns", [])]
    return columns, r.get("result", {}).get("data_array", [])


def run_sql(w, warehouse: str, sql: str) -> list[list]:
    return run_query(w, warehouse, sql)[1]


def ask(w, space_id: str, question: str, timeout: int = 180) -> dict:
    r = w.api_client.do("POST", f"{API}/{space_id}/start-conversation", body={"content": question})
    conv, msg = r["message"]["conversation_id"], r["message_id"]
    deadline = time.time() + timeout
    while time.time() < deadline:
        m = w.api_client.do("GET", f"{API}/{space_id}/conversations/{conv}/messages/{msg}")
        if m["status"] in ("COMPLETED", "FAILED", "CANCELLED"):
            break
        time.sleep(2)
    else:
        return {"status": "TIMEOUT", "sql": None, "text": None}
    att = m.get("attachments") or []
    return {"status": m["status"], "error": m.get("error"),
            "sql": next((a["query"].get("query") for a in att if a.get("query")), None),
            "text": next((a["text"].get("content") for a in att if a.get("text")), None)}


def create(w, warehouse: str, gold: str) -> None:
    ids = json.loads(STATE.read_text()) if STATE.exists() else {}
    for variant, title in TITLES.items():
        body = {"warehouse_id": warehouse, "title": title,
                "description": "Questions about card payments, customers and merchants (synthetic data).",
                "serialized_space": json.dumps(build(gold, variant == "curated"))}
        if variant in ids:
            w.api_client.do("PATCH", f"{API}/{ids[variant]}", body=body)
        else:
            ids[variant] = w.api_client.do("POST", API, body=body)["space_id"]
        print(variant, ids[variant])
        STATE.write_text(json.dumps(ids, indent=1))


def evaluate(w, warehouse: str, gold: str, variant: str, interval: float) -> None:
    space_id = json.loads(STATE.read_text())[variant]
    rows = []
    for q in json.loads((HERE / "questions.json").read_text(encoding="utf-8")):
        t0 = time.time()
        out = {"id": q["id"], "convention": q.get("convention", False), "outcome": "wrong"}
        expected = run_sql(w, warehouse, q["sql"].format(g=gold))
        try:
            a = ask(w, space_id, q["question"])
            out.update(sql=a["sql"], text=a["text"])
            if a["status"] != "COMPLETED":
                out.update(outcome="error", detail=str(a.get("error") or a["status"]))
            elif a["sql"] and matches(expected, run_sql(w, warehouse, a["sql"]), q.get("measure_only", False)):
                out["outcome"] = "correct"
        except Exception as e:  # noqa: BLE001 - recorded as an error, never as a wrong or right answer
            out.update(outcome="error", detail=f"{type(e).__name__}: {e}"[:300])
        out["seconds"] = round(time.time() - t0, 1)
        rows.append(out)
        print(out["id"], out["outcome"], out["seconds"], out.get("detail", ""), flush=True)
        time.sleep(max(0, interval - (time.time() - t0)))
    n = {k: sum(r["outcome"] == k for r in rows) for k in ("correct", "wrong", "error")}
    report = {"variant": variant, "run_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
              "questions": len(rows), **n, "results": rows}
    (HERE / "results").mkdir(exist_ok=True)
    (HERE / "results" / f"{variant}.json").write_text(json.dumps(report, indent=1), encoding="utf-8")
    print(json.dumps({"variant": variant, **n}))


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["create", "eval", "ask"])
    ap.add_argument("question", nargs="?")
    ap.add_argument("--profile")
    ap.add_argument("--gold", default="workspace.gold")
    ap.add_argument("--variant", choices=list(TITLES), default="curated")
    ap.add_argument("--interval", type=float, default=13, help="minimum seconds between questions")
    a = ap.parse_args()

    from databricks.sdk import WorkspaceClient

    w = WorkspaceClient(profile=a.profile)
    warehouse = next(iter(w.warehouses.list())).id
    if a.cmd == "create":
        create(w, warehouse, a.gold)
    elif a.cmd == "eval":
        evaluate(w, warehouse, a.gold, a.variant, a.interval)
    else:
        print(json.dumps(ask(w, json.loads(STATE.read_text())[a.variant], a.question), indent=1))


if __name__ == "__main__":
    main()

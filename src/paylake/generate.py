"""Synthetic upstream deliveries for a Dutch retail bank.

Two source systems drop one batch per day into the landing zone:
  * core banking  -> customers.csv, accounts.csv, account_holders.csv, merchants.csv (snapshot on day 0, then CDC)
  * card switch   -> payment_events.jsonl (authorized / settled / reversed events)

Real-world defects are injected with a fixed seed, and every one is *counted* in a per-batch manifest, so tests can
check the pipeline against ground truth instead of against itself.
"""

from __future__ import annotations

import csv
import json
import math
import random
from dataclasses import asdict, dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

UTC = timezone.utc

CITIES = ["Amsterdam", "Rotterdam", "Den Haag", "Utrecht", "Eindhoven", "Groningen", "Tilburg", "Almere",
          "Breda", "Nijmegen", "Leiden", "Haarlem", "Delft", "Zwolle", "Maastricht"]
SEGMENTS = ["retail", "premium", "business"]
FIRST = ["Daan", "Sem", "Lucas", "Milan", "Levi", "Noah", "Emma", "Julia", "Mila", "Sophie", "Tess", "Zoë",
         "Anouk", "Sanne", "Priya", "Mohamed", "Fatima", "Wei", "Ahmed", "Lars"]
LAST = ["de Jong", "Jansen", "de Vries", "van den Berg", "van Dijk", "Bakker", "Janssen", "Visser", "Smit",
        "Meijer", "de Boer", "Mulder", "de Groot", "Bos", "Vos", "Peters", "Hendriks", "van Leeuwen", "Dekker",
        "Brouwer", "Yilmaz", "El Amrani", "Kumar", "Chen"]
# merchant category code -> (label, typical amount in EUR)
MCC = {"5411": ("Grocery", 35), "5812": ("Restaurants", 45), "5814": ("Fast food", 12),
       "4111": ("Public transport", 8), "5541": ("Fuel", 60), "5732": ("Electronics", 180),
       "5651": ("Clothing", 70), "4900": ("Utilities", 95), "5912": ("Pharmacy", 18), "7832": ("Cinema", 22),
       "4511": ("Airlines", 240), "5999": ("Retail misc", 30)}
BRANDS = ["Noord", "Polder", "Gracht", "Tulp", "Molen", "Duin", "Haven", "Kade", "Dijk", "Oranje", "Delta", "Brug"]
CURRENCIES = [("EUR", 0.93), ("USD", 0.03), ("GBP", 0.03), ("CHF", 0.01)]
CHANNELS = ["pos", "contactless", "ecom", "ideal"]

CUSTOMER_COLS = ["customer_id", "full_name", "email", "date_of_birth", "city", "segment", "updated_at"]
ACCOUNT_COLS = ["account_id", "iban", "product", "currency", "status", "opened_date", "updated_at"]
HOLDER_COLS = ["account_id", "customer_id", "role", "updated_at"]
MERCHANT_COLS = ["merchant_id", "name", "mcc", "city", "country", "updated_at"]


@dataclass(frozen=True)
class GenConfig:
    start: date = date(2026, 10, 1)
    days: int = 14
    customers: int = 2000
    merchants: int = 300
    payments_per_day: int = 3000
    seed: int = 42


def _iso(ts: datetime) -> str:
    return ts.strftime("%Y-%m-%dT%H:%M:%SZ")


def _iban(rng: random.Random, n: int) -> str:
    return f"NL{rng.randint(10, 99)}PAYL{n:010d}"


class _World:
    """Mutable state of the bank, evolved day by day."""

    def __init__(self, cfg: GenConfig):
        self.cfg = cfg
        self.rng = random.Random(cfg.seed)
        self.customers: dict[str, dict] = {}
        self.accounts: dict[str, dict] = {}
        self.holders: list[dict] = []
        self.merchants: dict[str, dict] = {}
        self.pending_events: list[dict] = []  # events whose delivery batch is in the future
        self.next_customer = 1
        self.next_account = 1
        self.next_payment = 1
        self.next_event = 1

    # --- master data ---------------------------------------------------------------------------------------
    def new_customer(self, updated_at: datetime) -> list[dict]:
        r = self.rng
        cid = f"C{self.next_customer:06d}"
        self.next_customer += 1
        first, last = r.choice(FIRST), r.choice(LAST)
        cust = {"customer_id": cid, "full_name": f"{first} {last}",
                "email": f"{first.lower()}.{last.lower().replace(' ', '')}{r.randint(1, 999)}@example.nl",
                "date_of_birth": (date(1950, 1, 1) + timedelta(days=r.randint(0, 365 * 55))).isoformat(),
                "city": r.choice(CITIES), "segment": r.choices(SEGMENTS, [0.8, 0.15, 0.05])[0],
                "updated_at": _iso(updated_at)}
        self.customers[cid] = cust
        rows = [cust]
        self.open_account(cid, "current", updated_at)
        if r.random() < 0.2:
            self.open_account(cid, "savings", updated_at)
        return rows

    def open_account(self, cid: str, product: str, ts: datetime) -> None:
        r = self.rng
        aid = f"A{self.next_account:07d}"
        acc = {"account_id": aid, "iban": _iban(r, self.next_account), "product": product, "currency": "EUR",
               "status": "active", "opened_date": ts.date().isoformat(), "updated_at": _iso(ts)}
        self.next_account += 1
        self.accounts[aid] = acc
        self.holders.append({"account_id": aid, "customer_id": cid, "role": "primary", "updated_at": _iso(ts)})
        if product == "current" and len(self.customers) > 10 and r.random() < 0.1:  # joint account
            other = r.choice(list(self.customers))
            if other != cid:
                self.holders.append({"account_id": aid, "customer_id": other, "role": "joint",
                                     "updated_at": _iso(ts)})

    def new_merchant(self, n: int, ts: datetime) -> dict:
        r = self.rng
        mcc = r.choice(list(MCC))
        m = {"merchant_id": f"M{n:05d}", "name": f"{r.choice(BRANDS)} {MCC[mcc][0]} {n}", "mcc": mcc,
             "city": r.choice(CITIES), "country": "NL" if r.random() < 0.9 else r.choice(["BE", "DE", "FR"]),
             "updated_at": _iso(ts)}
        self.merchants[m["merchant_id"]] = m
        return m

    # --- payments -------------------------------------------------------------------------------------------
    def payments_for(self, day: date) -> list[dict]:
        """All events caused by payments authorised on `day`, each tagged with its delivery batch."""
        r = self.rng
        active = [a for a in self.accounts.values() if a["status"] == "active"]
        merchant_ids = list(self.merchants)
        events = []
        day0 = datetime.combine(day, datetime.min.time(), UTC)
        for _ in range(self.cfg.payments_per_day):
            pid = f"P{self.next_payment:08d}"
            self.next_payment += 1
            acc = r.choice(active)
            # 2% of payments reference a merchant the core system has never delivered (orphan business key)
            mid = f"M9{r.randint(0, 9999):04d}" if r.random() < 0.02 else r.choice(merchant_ids)
            mcc = self.merchants[mid]["mcc"] if mid in self.merchants else "5999"
            amount = round(max(0.5, r.lognormvariate(math.log(MCC[mcc][1]), 0.6)), 2)
            cur = r.choices([c for c, _ in CURRENCIES], [w for _, w in CURRENCIES])[0]
            base = {"payment_id": pid, "account_id": acc["account_id"], "merchant_id": mid, "amount": amount,
                    "currency": cur, "channel": r.choice(CHANNELS)}
            auth_ts = day0 + timedelta(seconds=r.randint(0, 86399))
            seq = [("authorized", auth_ts)]
            if r.random() < 0.015:
                seq.append(("reversed", auth_ts + timedelta(hours=r.randint(1, 40))))
            else:
                seq.append(("settled", auth_ts + timedelta(hours=r.randint(20, 50))))
            for etype, ts in seq:
                deliver = ts.date()
                if r.random() < 0.03:  # late arrival: delivered one batch after it happened
                    deliver += timedelta(days=1)
                events.append({**base, "event_id": f"E{self.next_event:09d}", "event_type": etype,
                               "event_ts": ts, "_deliver": deliver})
                self.next_event += 1
        return events


def _write_csv(path: Path, cols: list[str], rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=cols, extrasaction="ignore")
        w.writeheader()
        w.writerows(rows)


def _render_event(e: dict, r: random.Random, counts: dict) -> dict:
    """Serialise a clean event with *valid* format variation (string amounts, Dutch decimal comma, offsets)."""
    out = {k: v for k, v in e.items() if not k.startswith("_")}
    ts: datetime = e["event_ts"]
    roll = r.random()
    if roll < 0.10:
        out["event_ts"] = ts.astimezone(timezone(timedelta(hours=1))).isoformat()  # +01:00 offset (CET)
    elif roll < 0.15:
        out["event_ts"] = ts.strftime("%Y-%m-%d %H:%M:%S")  # no zone -> UTC by contract
    else:
        out["event_ts"] = _iso(ts)
    roll = r.random()
    if roll < 0.05:
        out["amount"] = f"{e['amount']:.2f}".replace(".", ",")  # "12,50"
        counts["comma_amount"] += 1
    elif roll < 0.15:
        out["amount"] = f"{e['amount']:.2f}"
    if r.random() < 0.03:
        out["currency"] = e["currency"].lower()
    return out


def generate(cfg: GenConfig, landing: str | Path) -> list[dict]:
    """Write `cfg.days` daily batches under `landing`; return the per-batch manifests."""
    landing = Path(landing)
    w = _World(cfg)
    r = w.rng
    manifests = []
    prev_clean_lines: list[str] = []
    start_ts = datetime.combine(cfg.start, datetime.min.time(), UTC)

    for d in range(cfg.days):
        day = cfg.start + timedelta(days=d)
        bd = day.isoformat()
        day_ts = datetime.combine(day, datetime.min.time(), UTC)
        cust_rows, acc_rows, merch_rows = [], [], []
        holders_before = len(w.holders)

        if d == 0:  # initial snapshot, all valid before the first payment
            for _ in range(cfg.customers):
                cust_rows += w.new_customer(start_ts - timedelta(days=r.randint(30, 700), hours=r.randint(0, 23)))
            for n in range(1, cfg.merchants + 1):
                merch_rows.append(w.new_merchant(n, start_ts - timedelta(days=r.randint(30, 900))))
            acc_rows = list(w.accounts.values())
        else:  # change data capture
            for cid in r.sample(list(w.customers), k=max(1, len(w.customers) * 15 // 1000)):
                c = dict(w.customers[cid])
                if r.random() < 0.6:
                    c["city"] = r.choice([x for x in CITIES if x != c["city"]])
                else:
                    c["segment"] = r.choice([x for x in SEGMENTS if x != c["segment"]])
                c["updated_at"] = _iso(day_ts + timedelta(seconds=r.randint(0, 86399)))
                w.customers[cid] = c
                cust_rows.append(c)
            n_acc_before = len(w.accounts)
            for _ in range(r.randint(5, 15)):
                cust_rows += w.new_customer(day_ts + timedelta(seconds=r.randint(0, 86399)))
            acc_rows = list(w.accounts.values())[n_acc_before:]
            existing = list(w.accounts)[:n_acc_before]  # status changes only on accounts opened before today
            for aid in r.sample(existing, k=max(1, len(existing) // 300)):
                a = dict(w.accounts[aid])
                a["status"] = {"active": "blocked", "blocked": "active"}.get(a["status"], a["status"])
                if r.random() < 0.1:
                    a["status"] = "closed"
                a["updated_at"] = _iso(day_ts + timedelta(seconds=r.randint(0, 86399)))
                w.accounts[aid] = a
                acc_rows.append(a)
            if r.random() < 0.3:
                merch_rows.append(w.new_merchant(len(w.merchants) + 1, day_ts + timedelta(hours=r.randint(0, 23))))
        holder_rows = w.holders[holders_before:]

        # --- customer defects: exact re-deliveries, dirty city spelling (valid), missing ids (quarantine) -----
        cust_out = []
        for c in cust_rows:
            c = dict(c)
            if r.random() < 0.05:
                c["city"] = r.choice([c["city"].upper(), f"  {c['city'].lower()} "])
            cust_out.append(c)
        cust_dups = r.sample(cust_out, k=max(1, len(cust_out) // 100))
        cust_missing = [{**dict(r.choice(cust_out)), "customer_id": ""} for _ in range(2)]
        cust_out = cust_out + cust_dups + cust_missing
        r.shuffle(cust_out)

        # --- payment events for this delivery batch -----------------------------------------------------------
        w.pending_events += w.payments_for(day)
        batch = sorted((e for e in w.pending_events if e["_deliver"] == day), key=lambda e: e["event_id"])
        w.pending_events = [e for e in w.pending_events if e["_deliver"] > day]

        counts = {"comma_amount": 0}
        n = len(batch)
        idx = list(range(n))
        r.shuffle(idx)
        k = {"missing_account_id": max(1, n // 500), "bad_amount": max(1, n // 1000),
             "future_timestamp": max(1, n // 2000), "invalid_event_type": 2}
        defect_of: dict[int, str] = {}
        pos = 0
        for reason, cnt in k.items():
            for i in idx[pos:pos + cnt]:
                defect_of[i] = reason
            pos += cnt
        dup_idx = idx[pos:pos + max(1, n // 100)]

        lines, clean_lines = [], []
        for i, e in enumerate(batch):
            out = _render_event(e, r, counts)
            reason = defect_of.get(i)
            if reason == "missing_account_id":
                out["account_id"] = None
            elif reason == "bad_amount":
                out["amount"] = r.choice(["abc", "-12.00", "0"])
            elif reason == "future_timestamp":
                out["event_ts"] = "2099-01-01T00:00:00Z"
            elif reason == "invalid_event_type":
                out["event_type"] = "auth?"
            line = json.dumps(out, ensure_ascii=False)
            lines.append(line)
            if reason is None:
                clean_lines.append(line)
        lines += [lines[i] for i in dup_idx]  # exact re-deliveries within the batch
        cross = r.sample(prev_clean_lines, k=min(len(prev_clean_lines), n // 200))  # re-sent from yesterday
        lines += cross
        malformed = [ln[: len(ln) // 2] for ln in r.sample(clean_lines, k=3)]  # truncated writes
        lines += malformed
        r.shuffle(lines)
        prev_clean_lines = clean_lines

        # --- write batch ------------------------------------------------------------------------------------
        _write_csv(landing / "customers" / f"batch_date={bd}" / "customers.csv", CUSTOMER_COLS, cust_out)
        _write_csv(landing / "accounts" / f"batch_date={bd}" / "accounts.csv", ACCOUNT_COLS, acc_rows)
        _write_csv(landing / "account_holders" / f"batch_date={bd}" / "account_holders.csv", HOLDER_COLS,
                   holder_rows)
        _write_csv(landing / "merchants" / f"batch_date={bd}" / "merchants.csv", MERCHANT_COLS, merch_rows)
        p = landing / "payment_events" / f"batch_date={bd}" / "payment_events.jsonl"
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text("\n".join(lines) + "\n", encoding="utf-8")

        quarantine = {reason: sum(1 for v in defect_of.values() if v == reason) for reason in k}
        quarantine["malformed_json"] = len(malformed)
        manifest = {
            "batch_date": bd,
            "customers": {"rows": len(cust_out), "duplicates": len(cust_dups),
                          "quarantine": {"missing_customer_id": len(cust_missing)},
                          "valid_distinct": len(cust_rows)},
            "accounts": {"rows": len(acc_rows)},
            "account_holders": {"rows": len(holder_rows)},
            "merchants": {"rows": len(merch_rows)},
            "payment_events": {"lines": len(lines), "duplicates_in_batch": len(dup_idx),
                               "duplicates_from_previous_batch": len(cross), "quarantine": quarantine,
                               "valid_new": len(clean_lines), **counts},
        }
        mpath = landing / "_manifest" / f"{bd}.json"
        mpath.parent.mkdir(parents=True, exist_ok=True)
        mpath.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
        (landing / "_ready").mkdir(parents=True, exist_ok=True)
        (landing / "_ready" / bd).write_text("ok", encoding="utf-8")  # the sensor waits for this marker
        manifests.append(manifest)

    (landing / "_manifest" / "config.json").write_text(json.dumps(asdict(cfg), default=str, indent=2))
    return manifests

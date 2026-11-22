# Data Vault 2.0 in paylake

## Why a vault between silver and the marts

Dutch banks and insurers build on Data Vault because they need:

- **Auditability.** Every row records where it came from (`record_source`) and when it was loaded (`load_ts`). Nothing is updated or deleted.
- **Many sources, one key.** `hub_account` is fed by core banking (`accounts`, `account_holders`) *and* by the card switch (`payment_events`). A source that knows an account the others don't is still captured.
- **Change without reloads.** New attributes go in a new satellite. A new relationship becomes a new link. Existing tables never change shape, and marts can be redesigned from the vault without touching sources.

The Kimball star in `gold` is still what analysts query. The vault is the integration and history layer behind it.

## Model

```
                 lnk_account_holder ── sat_account_holder (role: primary | joint)
                  │              │
 sat_customer ── hub_customer   hub_account ── sat_account (iban, product, status, …)
 sat_customer_pii ┘                 │
 (name, email, dob)            lnk_payment ── sat_payment (event_type, amount, currency, channel)
                                    │   (dependent child key: payment_id)
                               hub_merchant ── sat_merchant (name, mcc, city, country)
```

| Table | Grain | Notes |
|---|---|---|
| `hub_customer`, `hub_account`, `hub_merchant` | one row per business key, ever | `hk_* = MD5(UPPER(TRIM(bk)))` |
| `lnk_account_holder` | one row per (account, customer) pair | many-to-many: joint accounts are why this is a link, not an FK |
| `lnk_payment` | one row per payment | transactional link with `payment_id` as dependent child |
| `sat_*` | one row per *change* of the attributes, per parent key | `hashdiff` = MD5 of the attributes; `effective_ts` = source change time |

## Loading rules (`src/paylake/vault.py`)

1. **Load order: hubs → links → satellites.** Links reference hub keys, and satellites reference hubs or links. The Airflow DAG and the Databricks job both encode this order.
2. **Insert-only, idempotent.** Hubs and links anti-join on their hash key. Satellites anti-join on `(hk, effective_ts, hashdiff)`. Re-running a batch inserts zero rows, which `test_reloading_a_batch_inserts_nothing` checks.
3. **Satellites store changes, not snapshots.** A row is inserted only when its hashdiff differs from the previous row *by effective time*. This also handles:
   - several changes for the same key in one batch;
   - a re-delivered unchanged record (no new row);
   - a **late-arriving** change that belongs in the middle of history (inserted in place).

   `test_satellite_handles_out_of_order_and_repeated_changes` covers all three cases.
4. **"All the data, all the time."** About 2% of payments reference merchants that core banking never delivered. They still get a `hub_merchant` row from the card-switch record source, with no satellite. Gold turns them into an *Unknown merchant* member instead of dropping revenue.
5. **PII isolation.** Name, email and date of birth sit only in `sat_customer_pii`. Gold derives `age_band` and never exposes the raw values, which tests assert. Under GDPR, that satellite is the only place an erasure request has to touch (planned milestone).

## From vault to star (`src/paylake/marts.py`)

- `dim_customer` is SCD2 built directly from `sat_customer`: `valid_from = effective_ts` and `valid_to = LEAD(effective_ts)`. The first version is open back to 1900 so older facts still resolve.
- `fct_payments` joins each payment's account → primary holder → **the customer version valid at authorisation time** (an as-of join). When a customer moves city, past spend stays with the old city. Query `05_scd2_city_attribution.sql` shows how much a type-1 dimension would restate.

## Simplifications (deliberate, worth naming in an interview)

- Silver applies light *soft* rules (city casing, decimal comma) before the vault. A purist raw vault loads hard-typed staging only and moves soft rules into a business vault.
- There are no PIT or bridge tables. At this volume, gold rebuilds from the vault in seconds. PIT tables matter once satellites hold years of history.
- `load_ts` uses processing time. Re-runs stay idempotent because loaders compare business content, not load times.

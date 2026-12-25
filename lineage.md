# Data Lineage — databricks-portfolio

End-to-end lineage of the AML/medallion portfolio: raw file generation (01) → bronze ingestion (02) → silver cleansing + DQ (03) → gold analytics (04).

## Lineage diagram

```text
01_generate_raw_data
  (writes raw files to UC Volume /Volumes/workspace/bronze/raw_landing)
  ├── customers/customers_batch_01.csv        (210 rows, incl. 10 dupes)
  ├── transactions/transactions_batch_01.json (5,150 rows, incl. 150 dupes)
  └── watchlist/ofac_sdn.csv                   (19,635 raw lines, live OFAC SDN)
        |
        |  02_bronze_ingestion  (Auto Loader cloudFiles, trigger availableNow,
        |                        checkpoints in volume, _rescued_data, _ingest_ts)
        v
  bronze.customers_raw        (210 rows)
  bronze.transactions_raw    (5,150 rows)
  bronze.watchlist_raw        (19,635 rows)
        |
        |  03_silver_ingestion  (dedupe, cleansing, DQ split)
        v
  silver.customers_clean  (200 rows)      <- bronze.customers_raw: dedupe by customer_id
                                               (latest updated_at/_ingest_ts), name/email cleanup
  silver.transactions_clean  (4,834 rows)  <- bronze.transactions_raw: dedupe by txn_id,
  silver.transactions_quarantine (166 rows)    DQ checks (NULL_CUSTOMER_ID, INVALID_AMOUNT,
                                               INVALID_CURRENCY, INVALID_TXN_TS) -> clean vs quarantine
  silver.watchlist_clean  (19,635 rows)    <- bronze.watchlist_raw: _c0.._c3 renamed to
                                               watchlist_id, entity_name, entity_type, program;
                                               normalized_name added
        |
        |  04_gold
        v
  gold.dim_customers  (200 rows)    <- silver.customers_clean: surrogate key customer_sk = xxhash64(customer_id),
                                        is_current, effective_from = updated_at, effective_to
  gold.fact_transactions (4,834 rows) <- silver.transactions_clean LEFT JOIN gold.dim_customers
                                        ON customer_id (unmatched -> customer_sk = -1);
                                        amount_inr = amount * {USD:85, EUR:90, GBP:100}; txn_date
  gold.screening_hits  (0 rows)     <- gold.dim_customers INNER JOIN silver.watchlist_clean
                                        ON normalized_name (token-sorted exact match,
                                        match_type = TOKEN_SORTED_EXACT)
  gold.recon_log                   <- row-count reconciliation of bronze/silver/gold,
                                        appended each run with is_balanced flag
```

## Table-level lineage

| Target table | Source(s) | Notebook | Transformation
| --- | --- | --- | --- |
| `bronze.customers_raw` | raw_landing/customers (CSV) | 02 | Auto Loader, +`_ingest_ts`, `_source_file`, `_rescued_data` |
| `bronze.transactions_raw` | raw_landing/transactions (JSON) | 02 | Auto Loader, same audit columns |
| `bronze.watchlist_raw` | raw_landing/watchlist (OFAC SDN CSV) | 02 | Auto Loader, same audit columns |
| `silver.customers_clean` | `bronze.customers_raw` | 03 | Dedupe by `customer_id` (row_number, latest `updated_at`), initcap/trim names, lowercase emails |
| `silver.transactions_clean` | `bronze.transactions_raw` | 03 | Dedupe by `txn_id`, try_to_timestamp parse, DQ pass (no errors) |
| `silver.transactions_quarantine` | `bronze.transactions_raw` | 03 | Same stream, DQ failures kept with `dq_failure_reason` |
| `silver.watchlist_clean` | `bronze.watchlist_raw` | 03 | Column mapping `_c0`–`_c3`, drop empty names, `normalized_name` |
| `gold.dim_customers` | `silver.customers_clean` | 04 | `customer_sk` = xxhash64, SCD-style `is_current` / `effective_from` / `effective_to` |
| `gold.fact_transactions` | `silver.transactions_clean` + `gold.dim_customers` | 04 | Left join on `customer_id`, INR conversion, `txn_date`, unmatched → `customer_sk = -1` |
| `gold.screening_hits` | `gold.dim_customers` + `silver.watchlist_clean` | 04 | Inner join on `normalized_name`, `match_type = TOKEN_SORTED_EXACT` |
| `gold.recon_log` | counts of bronze/silver/gold tables | 04 | Row-count reconciliation, append-only, `is_balanced` flag |

## Reconciliation invariants

* Bronze distinct `txn_id` = silver clean + silver quarantine (5,000 = 4,834 + 166)
* Gold fact rows = silver clean rows (4,834 = 4,834)
* Enforced in 04_gold by `is_balanced` and `assert is_balanced, "Recon failed"` — a broken run stops the job instead of passing silently.

## Known notes

* `gold.screening_hits` currently has 0 rows: the normalized-name join between `dim_customers.full_name` and OFAC `entity_name` finds no exact token-sorted matches (OFAC names are formatted "LAST, First" and the seeded matches did not survive normalization).
* Duplicates in raw files (10 customer, 150 transaction) are removed at silver; row-count deltas land in the dedupe recon.

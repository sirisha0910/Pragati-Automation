# Pragati Silver layer

Silver reads the 22 committed Oracle Bronze tables documented in `config/table_mappings.json`. `config/dq_rules.json` records plant, UOM, currency, date, tax and majority validation rules. Normalization preserves optional nulls and valid business statuses. Unsupported master relationships and ambiguous reconciliation policies remain observational where the available data cannot establish a violation.

## Project structure

| Path | Responsibility |
| --- | --- |
| `../orchestration/silver_pipeline.py` | Profile, dependency ordering, table transactions, recovery and CLI |
| `extraction.py` | Read-only Bronze manifest and consistent source extraction |
| `validation.py`, `transforms/` | Typed field normalization, record checks, derived fields and reconciliation observations |
| `deduplication.py`, `loader.py` | Source SHA-256, CDC selection, FK validation and Oracle MERGE |
| `schema.py`, `audit/`, `error_tracking/` | Control DDL, outcomes, counts, failure audit and watermark |
| `sql/`, `../tests/` | Oracle validation and regression tests |

## Status and recovery

Run from the directory containing `main.py`. The configured `SILVER_ALLOW_WRITES=true` enables Silver DDL and DML.

~~~powershell
python -m orchestration.silver_pipeline --dry-run
python -m orchestration.silver_pipeline --apply-schema
python .\orchestration\silver_pipeline.py --run
python -m orchestration.silver_pipeline --diagnose-errors
python -m orchestration.silver_pipeline --run --table SILVER_RAW_MATERIAL_PRICES --replay
python -m unittest discover -s tests
~~~

A successful table commits business MERGEs, centralized errors, reconciliation audit and its watermark together. Oracle DDL runs before table DML. An unresolved technical exception rolls back the current table and writes a failure audit on a separate connection. Previously committed parent tables remain available on the next run. A fully processed batch with record-level errors returns `SUCCESS`. A run with zero new rows returns `NO_NEW_DATA`.

The watermark is created after a nonempty input is detected. Each source has a high timestamp, and committed manifest identities in its success audits disambiguate rows at the same timestamp and manifest arrivals behind the high timestamp. A rerun skips committed source batches. Only pending or explicitly replayed manifests are extracted. Silver stages the input in a temporary local SQLite file, groups all versions of a business key, and looks up matching Silver rows by indexed business-key hash in batches. Current row hashes identify unchanged values. Additional identical rows in each delivery are recorded as `DUPLICATE_RECORD` using their stable source occurrence IDs. A replay requires one table and accepts an optional `--source-batch-id`; it keeps unrelated watermarks and does not lower the selected high timestamp. Older control schemas receive additive columns. An older watermark without a qualifying success audit causes the source manifest to be reconciled again.

## Retired table removal plan

Initial inspection found none of the six retired tables in the connected Oracle schema. For an environment with older deployments, inventory the following names in `USER_TABLES`: `SILVER_DQ_REVIEW`, `SILVER_ROW_LINEAGE`, `SILVER_PROCESSED_LOAD`, `SILVER_EXECUTION_ERROR`, `SILVER_REFERENCE_MAP`, and `SILVER_PLANT_REFERENCE`.

1. Inventory inbound foreign keys through `ALL_CONSTRAINTS` and dependent views, code and jobs through `ALL_DEPENDENCIES` and scheduler metadata.
2. Export retired tables, their DDL and any affected target constraints using the approved Oracle backup process. Verify row counts and a restore in a separate schema.
3. Deploy the corrected loader and reconcile a run against the four supported control tables. Review prior consumers and the old plant surrogate foreign keys with their owners.
4. Obtain explicit approval for named constraints and tables. Remove approved dependencies first, then drop only individually verified retired tables. Validate target counts, grants and constraints after removal.

The pipeline preserves existing objects and row history during deployment. It issues no DROP or TRUNCATE.

## Oracle validation results

The 10 December 2026 initial load, `BATCH_20261210_120518_7f6c080b`, returned `SUCCESS`. Its 10,437 source records reconciled to 10,324 inserts, 27 superseded CDC versions, 71 exact duplicate extras and 15 business rejections.

| Business table | Bronze | Silver |
| --- | ---: | ---: |
| EXPENSES | 264 | 260 |
| EXPORT_TRANSACTIONS | 293 | 289 |
| GENERAL_LEDGER | 2,122 | 2,112 |
| PAYMENTS | 853 | 843 |
| PLANT_FINANCIAL_SUMMARY | 61 | 60 |
| PLANT_FINANCIAL_SUMMARY_FX_RATES_MONTHLY | 144 | 144 |
| PURCHASE_INVOICES | 375 | 367 |
| SALES_INVOICES | 565 | 557 |
| FINISHED_GOODS_INVENTORY | 154 | 150 |
| INTER_PLANT_TRANSFERS | 244 | 240 |
| INVENTORY_ADJUSTMENTS | 164 | 160 |
| INVENTORY_SNAPSHOTS | 411 | 408 |
| INVENTORY_SNAPSHOTS_ABC_XYZ_CLASSIFICATION | 45 | 45 |
| MATERIAL_ISSUES | 1,188 | 1,180 |
| RAW_MATERIAL_INVENTORY | 185 | 180 |
| STOCK_MOVEMENTS | 1,405 | 1,399 |
| MATERIAL_RECEIPTS | 406 | 400 |
| PURCHASE_ORDER_DETAILS | 493 | 487 |
| PURCHASE_ORDERS | 457 | 450 |
| RAW_MATERIAL_PRICES | 111 | 106 |
| SUPPLIER_INVOICES | 373 | 369 |
| SUPPLIER_PERFORMANCE | 124 | 118 |
| **Total** | **10,437** | **10,324** |

| Business table | Exact duplicate extras | Business rejections by rule |
| --- | ---: | --- |
| EXPENSES | 4 | |
| EXPORT_TRANSACTIONS | 4 | |
| GENERAL_LEDGER | 10 | |
| INTER_PLANT_TRANSFERS | 4 | |
| INVENTORY_ADJUSTMENTS | 4 | |
| INVENTORY_SNAPSHOTS | 3 | |
| MATERIAL_ISSUES | 8 | |
| MATERIAL_RECEIPTS | 5 | 1 negative IQC rejected quantity |
| PAYMENTS | 6 | 4 unresolved parent references |
| PLANT_FINANCIAL_SUMMARY | 1 | |
| PURCHASE_INVOICES | 0 | 2 posting dates before invoice dates, 2 unresolved parent references |
| PURCHASE_ORDER_DETAILS | 6 | |
| RAW_MATERIAL_PRICES | 3 | 2 effective end dates before start dates |
| SALES_INVOICES | 0 | 2 due dates before invoice dates |
| STOCK_MOVEMENTS | 6 | |
| SUPPLIER_INVOICES | 3 | 1 unresolved parent reference |
| SUPPLIER_PERFORMANCE | 4 | 2 overall ratings outside 0 to 100 |
| **Total** | **71** | **15** |

Raw Material Prices reproduced the empty-target behavior in the old validation code. All 111 rows had their `IS_ACTIVE` values converted to numeric flags and then compared to an observed domain containing raw labels. Every row received `UNSEEN_CONTROLLED_VALUE` and was held before the target MERGE. Three rows also had an unsupported review gate for PCS. The live Oracle schema contained no prior Silver objects, so an earlier load history could not be reconstructed. The corrected loader found 108 distinct hashes and loaded 106 prices, representing 35 active and 71 expired records. The two business rejections were reversed effective intervals. Oracle had no authoritative material or supplier master tables, so price validation checks identifier presence and does not infer a master domain from price or transaction history.

The live rollback test raised ORA-00904 after the price watermark MERGE and before the table audit. The failed attempt, `BATCH_20261210_120857_67f1e161`, preserved the price, error and watermark snapshot and recorded the Oracle exception in both logs. The recovery replay reconciled 106 unchanged prices, three duplicate extras and two business rejections with no new target or error identities. All 22 watermark rows linked to a successful table audit. The reconciliation query found zero mismatches, and the error uniqueness query returned zero rows. The following full-scope rerun, `BATCH_20261210_121016_b65fcf29`, returned `NO_NEW_DATA`.
A separate Oracle transaction exercised an incremental CDC update to a price and verified the MERGE and watermark. Rolling back restored the price and watermark and removed the uncommitted test audit. This check used a synthetic input in memory and did not modify Bronze. All 10 validation SQL statements and 43 unit tests passed. The validation queries returned zero duplicate business keys, orphan foreign keys, repeat error identities or retired tables.

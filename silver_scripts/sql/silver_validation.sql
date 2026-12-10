-- Oracle read-only validation. Bind :silver_batch_id to the Silver batch ID.
SELECT batch_id, load_type, load_status, start_time, end_time, execution_duration,
       tables_found, tables_processed, tables_failed, records_read, records_inserted,
       records_updated, records_unchanged, records_superseded, records_duplicate,
       records_rejected, error_message,
       records_read - (records_inserted + records_updated + records_unchanged +
                       records_superseded + records_duplicate + records_rejected) AS unreconciled
FROM silver_batch_log WHERE silver_batch_id = :silver_batch_id;

SELECT source_table, target_table, load_type, load_status, start_time, end_time,
       execution_duration, read_count, insert_count, update_count, unchanged_count,
       records_superseded, duplicate_count, reject_count, warn_count, error_message,
       read_count - (insert_count + update_count + unchanged_count + records_superseded +
                     duplicate_count + reject_count) AS unreconciled
FROM silver_audit_log WHERE batch_id = :silver_batch_id ORDER BY source_table;

SELECT e.source_table, e.target_table, e.error_type, rules.rule_code, COUNT(*) AS error_count
FROM silver_error_records e,
     JSON_TABLE(e.error_codes_json, '$[*]' COLUMNS (rule_code VARCHAR2(200) PATH '$.code')) rules
WHERE e.batch_id = :silver_batch_id
GROUP BY e.source_table, e.target_table, e.error_type, rules.rule_code
ORDER BY e.source_table, rules.rule_code;

SELECT source_table, source_occurrence_id, COUNT(*) AS error_count
FROM silver_error_records
GROUP BY source_table, source_occurrence_id HAVING COUNT(*) > 1;

SELECT w.source_table, w.last_load_timestamp, w.last_source_batch_id, w.last_processed_at,
       w.read_count, w.accepted_count, b.silver_batch_id,
       a.load_status, a.before_watermark, a.after_watermark
FROM silver_watermark w
LEFT JOIN silver_batch_log b ON b.silver_id = w.last_success_batch_log_id
LEFT JOIN silver_audit_log a ON a.batch_log_id = b.silver_id AND a.source_table = w.source_table
ORDER BY w.source_table;

SELECT COUNT(*) AS invalid_prices
FROM silver_raw_material_prices
WHERE effective_to < effective_from OR unit_price <= 0 OR fx_rate_to_inr <= 0
   OR min_order_qty < 0 OR is_active NOT IN (0,1);

-- Bronze and Silver counts for all mapped tables.
SELECT 'EXPENSES' AS business_table, (SELECT COUNT(*) FROM BRONZE_EXPENSES) AS bronze_rows,
       (SELECT COUNT(*) FROM SILVER_EXPENSES) AS silver_rows FROM dual
UNION ALL
SELECT 'EXPORT_TRANSACTIONS' AS business_table, (SELECT COUNT(*) FROM BRONZE_EXPORT_TRANSACTIONS) AS bronze_rows,
       (SELECT COUNT(*) FROM SILVER_EXPORT_TRANSACTIONS) AS silver_rows FROM dual
UNION ALL
SELECT 'GENERAL_LEDGER' AS business_table, (SELECT COUNT(*) FROM BRONZE_GENERAL_LEDGER) AS bronze_rows,
       (SELECT COUNT(*) FROM SILVER_GENERAL_LEDGER) AS silver_rows FROM dual
UNION ALL
SELECT 'PAYMENTS' AS business_table, (SELECT COUNT(*) FROM BRONZE_PAYMENTS) AS bronze_rows,
       (SELECT COUNT(*) FROM SILVER_PAYMENTS) AS silver_rows FROM dual
UNION ALL
SELECT 'PLANT_FINANCIAL_SUMMARY' AS business_table, (SELECT COUNT(*) FROM BRONZE_PLANT_FINANCIAL_SUMMARY) AS bronze_rows,
       (SELECT COUNT(*) FROM SILVER_PLANT_FINANCIAL_SUMMARY) AS silver_rows FROM dual
UNION ALL
SELECT 'PLANT_FINANCIAL_SUMMARY_FX_RATES_MONTHLY' AS business_table, (SELECT COUNT(*) FROM BRONZE_PLANT_FINANCIAL_SUMMARY_FX_RATES_MONTHLY) AS bronze_rows,
       (SELECT COUNT(*) FROM SILVER_PLANT_FINANCIAL_SUMMARY_FX_RATES_MONTHLY) AS silver_rows FROM dual
UNION ALL
SELECT 'PURCHASE_INVOICES' AS business_table, (SELECT COUNT(*) FROM BRONZE_PURCHASE_INVOICES) AS bronze_rows,
       (SELECT COUNT(*) FROM SILVER_PURCHASE_INVOICES) AS silver_rows FROM dual
UNION ALL
SELECT 'SALES_INVOICES' AS business_table, (SELECT COUNT(*) FROM BRONZE_SALES_INVOICES) AS bronze_rows,
       (SELECT COUNT(*) FROM SILVER_SALES_INVOICES) AS silver_rows FROM dual
UNION ALL
SELECT 'FINISHED_GOODS_INVENTORY' AS business_table, (SELECT COUNT(*) FROM BRONZE_FINISHED_GOODS_INVENTORY) AS bronze_rows,
       (SELECT COUNT(*) FROM SILVER_FINISHED_GOODS_INVENTORY) AS silver_rows FROM dual
UNION ALL
SELECT 'INTER_PLANT_TRANSFERS' AS business_table, (SELECT COUNT(*) FROM BRONZE_INTER_PLANT_TRANSFERS) AS bronze_rows,
       (SELECT COUNT(*) FROM SILVER_INTER_PLANT_TRANSFERS) AS silver_rows FROM dual
UNION ALL
SELECT 'INVENTORY_ADJUSTMENTS' AS business_table, (SELECT COUNT(*) FROM BRONZE_INVENTORY_ADJUSTMENTS) AS bronze_rows,
       (SELECT COUNT(*) FROM SILVER_INVENTORY_ADJUSTMENTS) AS silver_rows FROM dual
UNION ALL
SELECT 'INVENTORY_SNAPSHOTS' AS business_table, (SELECT COUNT(*) FROM BRONZE_INVENTORY_SNAPSHOTS) AS bronze_rows,
       (SELECT COUNT(*) FROM SILVER_INVENTORY_SNAPSHOTS) AS silver_rows FROM dual
UNION ALL
SELECT 'INVENTORY_SNAPSHOTS_ABC_XYZ_CLASSIFICATION' AS business_table, (SELECT COUNT(*) FROM BRONZE_INVENTORY_SNAPSHOTS_ABC_XYZ_CLASSIFICATION) AS bronze_rows,
       (SELECT COUNT(*) FROM SILVER_INVENTORY_SNAPSHOTS_ABC_XYZ_CLASSIFICATION) AS silver_rows FROM dual
UNION ALL
SELECT 'MATERIAL_ISSUES' AS business_table, (SELECT COUNT(*) FROM BRONZE_MATERIAL_ISSUES) AS bronze_rows,
       (SELECT COUNT(*) FROM SILVER_MATERIAL_ISSUES) AS silver_rows FROM dual
UNION ALL
SELECT 'RAW_MATERIAL_INVENTORY' AS business_table, (SELECT COUNT(*) FROM BRONZE_RAW_MATERIAL_INVENTORY) AS bronze_rows,
       (SELECT COUNT(*) FROM SILVER_RAW_MATERIAL_INVENTORY) AS silver_rows FROM dual
UNION ALL
SELECT 'STOCK_MOVEMENTS' AS business_table, (SELECT COUNT(*) FROM BRONZE_STOCK_MOVEMENTS) AS bronze_rows,
       (SELECT COUNT(*) FROM SILVER_STOCK_MOVEMENTS) AS silver_rows FROM dual
UNION ALL
SELECT 'MATERIAL_RECEIPTS' AS business_table, (SELECT COUNT(*) FROM BRONZE_MATERIAL_RECEIPTS) AS bronze_rows,
       (SELECT COUNT(*) FROM SILVER_MATERIAL_RECEIPTS) AS silver_rows FROM dual
UNION ALL
SELECT 'PURCHASE_ORDER_DETAILS' AS business_table, (SELECT COUNT(*) FROM BRONZE_PURCHASE_ORDER_DETAILS) AS bronze_rows,
       (SELECT COUNT(*) FROM SILVER_PURCHASE_ORDER_DETAILS) AS silver_rows FROM dual
UNION ALL
SELECT 'PURCHASE_ORDERS' AS business_table, (SELECT COUNT(*) FROM BRONZE_PURCHASE_ORDERS) AS bronze_rows,
       (SELECT COUNT(*) FROM SILVER_PURCHASE_ORDERS) AS silver_rows FROM dual
UNION ALL
SELECT 'RAW_MATERIAL_PRICES' AS business_table, (SELECT COUNT(*) FROM BRONZE_RAW_MATERIAL_PRICES) AS bronze_rows,
       (SELECT COUNT(*) FROM SILVER_RAW_MATERIAL_PRICES) AS silver_rows FROM dual
UNION ALL
SELECT 'SUPPLIER_INVOICES' AS business_table, (SELECT COUNT(*) FROM BRONZE_SUPPLIER_INVOICES) AS bronze_rows,
       (SELECT COUNT(*) FROM SILVER_SUPPLIER_INVOICES) AS silver_rows FROM dual
UNION ALL
SELECT 'SUPPLIER_PERFORMANCE' AS business_table, (SELECT COUNT(*) FROM BRONZE_SUPPLIER_PERFORMANCE) AS bronze_rows,
       (SELECT COUNT(*) FROM SILVER_SUPPLIER_PERFORMANCE) AS silver_rows FROM dual
ORDER BY business_table;

-- 5. Business-key uniqueness for all 22 mapped targets.
SELECT 'SILVER_EXPENSES' table_name, expense_id business_key, COUNT(*) duplicate_count FROM silver_expenses GROUP BY expense_id HAVING COUNT(*) > 1 UNION ALL
SELECT 'SILVER_EXPORT_TRANSACTIONS', export_txn_id, COUNT(*) FROM silver_export_transactions GROUP BY export_txn_id HAVING COUNT(*) > 1 UNION ALL
SELECT 'SILVER_GENERAL_LEDGER', gl_entry_id, COUNT(*) FROM silver_general_ledger GROUP BY gl_entry_id HAVING COUNT(*) > 1 UNION ALL
SELECT 'SILVER_PAYMENTS', payment_id, COUNT(*) FROM silver_payments GROUP BY payment_id HAVING COUNT(*) > 1 UNION ALL
SELECT 'SILVER_PLANT_FINANCIAL_SUMMARY', summary_id, COUNT(*) FROM silver_plant_financial_summary GROUP BY summary_id HAVING COUNT(*) > 1 UNION ALL
SELECT 'SILVER_PLANT_FINANCIAL_SUMMARY_FX_RATES_MONTHLY', month || ':' || currency, COUNT(*) FROM silver_plant_financial_summary_fx_rates_monthly GROUP BY month, currency HAVING COUNT(*) > 1 UNION ALL
SELECT 'SILVER_PURCHASE_INVOICES', purchase_invoice_id, COUNT(*) FROM silver_purchase_invoices GROUP BY purchase_invoice_id HAVING COUNT(*) > 1 UNION ALL
SELECT 'SILVER_SALES_INVOICES', sales_invoice_id, COUNT(*) FROM silver_sales_invoices GROUP BY sales_invoice_id HAVING COUNT(*) > 1 UNION ALL
SELECT 'SILVER_FINISHED_GOODS_INVENTORY', fg_inv_id, COUNT(*) FROM silver_finished_goods_inventory GROUP BY fg_inv_id HAVING COUNT(*) > 1 UNION ALL
SELECT 'SILVER_INTER_PLANT_TRANSFERS', transfer_id, COUNT(*) FROM silver_inter_plant_transfers GROUP BY transfer_id HAVING COUNT(*) > 1 UNION ALL
SELECT 'SILVER_INVENTORY_ADJUSTMENTS', adjustment_id, COUNT(*) FROM silver_inventory_adjustments GROUP BY adjustment_id HAVING COUNT(*) > 1 UNION ALL
SELECT 'SILVER_INVENTORY_SNAPSHOTS', snapshot_id, COUNT(*) FROM silver_inventory_snapshots GROUP BY snapshot_id HAVING COUNT(*) > 1 UNION ALL
SELECT 'SILVER_INVENTORY_SNAPSHOTS_ABC_XYZ_CLASSIFICATION', item_type || ':' || item_code, COUNT(*) FROM silver_inventory_snapshots_abc_xyz_classification GROUP BY item_type, item_code HAVING COUNT(*) > 1 UNION ALL
SELECT 'SILVER_MATERIAL_ISSUES', issue_id, COUNT(*) FROM silver_material_issues GROUP BY issue_id HAVING COUNT(*) > 1 UNION ALL
SELECT 'SILVER_RAW_MATERIAL_INVENTORY', rm_inv_id, COUNT(*) FROM silver_raw_material_inventory GROUP BY rm_inv_id HAVING COUNT(*) > 1 UNION ALL
SELECT 'SILVER_STOCK_MOVEMENTS', movement_id, COUNT(*) FROM silver_stock_movements GROUP BY movement_id HAVING COUNT(*) > 1 UNION ALL
SELECT 'SILVER_MATERIAL_RECEIPTS', grn_id, COUNT(*) FROM silver_material_receipts GROUP BY grn_id HAVING COUNT(*) > 1 UNION ALL
SELECT 'SILVER_PURCHASE_ORDER_DETAILS', po_detail_id, COUNT(*) FROM silver_purchase_order_details GROUP BY po_detail_id HAVING COUNT(*) > 1 UNION ALL
SELECT 'SILVER_PURCHASE_ORDERS', po_id, COUNT(*) FROM silver_purchase_orders GROUP BY po_id HAVING COUNT(*) > 1 UNION ALL
SELECT 'SILVER_RAW_MATERIAL_PRICES', price_id, COUNT(*) FROM silver_raw_material_prices GROUP BY price_id HAVING COUNT(*) > 1 UNION ALL
SELECT 'SILVER_SUPPLIER_INVOICES', invoice_id, COUNT(*) FROM silver_supplier_invoices GROUP BY invoice_id HAVING COUNT(*) > 1 UNION ALL
SELECT 'SILVER_SUPPLIER_PERFORMANCE', eval_id, COUNT(*) FROM silver_supplier_performance GROUP BY eval_id HAVING COUNT(*) > 1;

-- 6. Verified numeric surrogate FK integrity. Zero rows are expected.
SELECT 'PURCHASE_ORDER_DETAILS.PO_SK' relationship, COUNT(*) orphan_count FROM silver_purchase_order_details c LEFT JOIN silver_purchase_orders p ON p.silver_id=c.po_sk WHERE c.po_sk IS NOT NULL AND p.silver_id IS NULL HAVING COUNT(*) > 0 UNION ALL
SELECT 'MATERIAL_RECEIPTS.PO_SK', COUNT(*) FROM silver_material_receipts c LEFT JOIN silver_purchase_orders p ON p.silver_id=c.po_sk WHERE c.po_sk IS NOT NULL AND p.silver_id IS NULL HAVING COUNT(*) > 0 UNION ALL
SELECT 'MATERIAL_RECEIPTS.PO_DETAIL_SK', COUNT(*) FROM silver_material_receipts c LEFT JOIN silver_purchase_order_details p ON p.silver_id=c.po_detail_sk WHERE c.po_detail_sk IS NOT NULL AND p.silver_id IS NULL HAVING COUNT(*) > 0 UNION ALL
SELECT 'SUPPLIER_INVOICES.PO_SK', COUNT(*) FROM silver_supplier_invoices c LEFT JOIN silver_purchase_orders p ON p.silver_id=c.po_sk WHERE c.po_sk IS NOT NULL AND p.silver_id IS NULL HAVING COUNT(*) > 0 UNION ALL
SELECT 'SUPPLIER_INVOICES.GRN_SK', COUNT(*) FROM silver_supplier_invoices c LEFT JOIN silver_material_receipts p ON p.silver_id=c.grn_sk WHERE c.grn_sk IS NOT NULL AND p.silver_id IS NULL HAVING COUNT(*) > 0 UNION ALL
SELECT 'PURCHASE_INVOICES.PO_SK', COUNT(*) FROM silver_purchase_invoices c LEFT JOIN silver_purchase_orders p ON p.silver_id=c.po_sk WHERE c.po_sk IS NOT NULL AND p.silver_id IS NULL HAVING COUNT(*) > 0 UNION ALL
SELECT 'PURCHASE_INVOICES.GRN_SK', COUNT(*) FROM silver_purchase_invoices c LEFT JOIN silver_material_receipts p ON p.silver_id=c.grn_sk WHERE c.grn_sk IS NOT NULL AND p.silver_id IS NULL HAVING COUNT(*) > 0 UNION ALL
SELECT 'PURCHASE_INVOICES.SUPPLIER_INVOICE_SK', COUNT(*) FROM silver_purchase_invoices c LEFT JOIN silver_supplier_invoices p ON p.silver_id=c.supplier_invoice_sk WHERE c.supplier_invoice_sk IS NOT NULL AND p.silver_id IS NULL HAVING COUNT(*) > 0 UNION ALL
SELECT 'EXPORT_TRANSACTIONS.SALES_INVOICE_SK', COUNT(*) FROM silver_export_transactions c LEFT JOIN silver_sales_invoices p ON p.silver_id=c.sales_invoice_sk WHERE c.sales_invoice_sk IS NOT NULL AND p.silver_id IS NULL HAVING COUNT(*) > 0 UNION ALL
SELECT 'RAW_MATERIAL_INVENTORY.GRN_SK', COUNT(*) FROM silver_raw_material_inventory c LEFT JOIN silver_material_receipts p ON p.silver_id=c.grn_sk WHERE c.grn_sk IS NOT NULL AND p.silver_id IS NULL HAVING COUNT(*) > 0;


-- Retired-table inventory. Review the removal plan before changing Oracle.
SELECT table_name
FROM user_tables
WHERE table_name IN ('SILVER_DQ_REVIEW', 'SILVER_ROW_LINEAGE', 'SILVER_PROCESSED_LOAD',
                     'SILVER_EXECUTION_ERROR', 'SILVER_REFERENCE_MAP', 'SILVER_PLANT_REFERENCE')
ORDER BY table_name;

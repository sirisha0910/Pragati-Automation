-- Oracle validation queries for tables loaded by the Pragati ETL.
-- Compare ACTUAL_ROWS with EXPECTED_ROWS from the latest successful ETL batch.
WITH latest_batch AS (
    SELECT batch_id
    FROM bronze_batch_log
    WHERE batch_status = 'SUCCESS'
    ORDER BY end_time DESC
    FETCH FIRST 1 ROW ONLY
), expected AS (
    SELECT table_name, SUM(records_loaded) AS expected_rows
    FROM bronze_audit_log
    WHERE batch_id = (SELECT batch_id FROM latest_batch)
      AND load_status IN ('SUCCESS', 'PARTIAL')
    GROUP BY table_name
), actual AS (
    SELECT 'BRONZE_EXPENSES' AS table_name, COUNT(*) AS actual_rows FROM bronze_expenses UNION ALL
    SELECT 'BRONZE_EXPORT_TRANSACTIONS', COUNT(*) FROM bronze_export_transactions UNION ALL
    SELECT 'BRONZE_GENERAL_LEDGER', COUNT(*) FROM bronze_general_ledger UNION ALL
    SELECT 'BRONZE_PAYMENTS', COUNT(*) FROM bronze_payments UNION ALL
    SELECT 'BRONZE_PLANT_FINANCIAL_SUMMARY', COUNT(*) FROM bronze_plant_financial_summary UNION ALL
    SELECT 'BRONZE_PLANT_FINANCIAL_SUMMARY_FX_RATES_MONTHLY', COUNT(*) FROM bronze_plant_financial_summary_fx_rates_monthly UNION ALL
    SELECT 'BRONZE_PURCHASE_INVOICES', COUNT(*) FROM bronze_purchase_invoices UNION ALL
    SELECT 'BRONZE_SALES_INVOICES', COUNT(*) FROM bronze_sales_invoices UNION ALL
    SELECT 'BRONZE_FINISHED_GOODS_INVENTORY', COUNT(*) FROM bronze_finished_goods_inventory UNION ALL
    SELECT 'BRONZE_INTER_PLANT_TRANSFERS', COUNT(*) FROM bronze_inter_plant_transfers UNION ALL
    SELECT 'BRONZE_INVENTORY_ADJUSTMENTS', COUNT(*) FROM bronze_inventory_adjustments UNION ALL
    SELECT 'BRONZE_INVENTORY_SNAPSHOTS', COUNT(*) FROM bronze_inventory_snapshots UNION ALL
    SELECT 'BRONZE_INVENTORY_SNAPSHOTS_ABC_XYZ_CLASSIFICATION', COUNT(*) FROM bronze_inventory_snapshots_abc_xyz_classification UNION ALL
    SELECT 'BRONZE_MATERIAL_ISSUES', COUNT(*) FROM bronze_material_issues UNION ALL
    SELECT 'BRONZE_RAW_MATERIAL_INVENTORY', COUNT(*) FROM bronze_raw_material_inventory UNION ALL
    SELECT 'BRONZE_STOCK_MOVEMENTS', COUNT(*) FROM bronze_stock_movements UNION ALL
    SELECT 'BRONZE_MATERIAL_RECEIPTS', COUNT(*) FROM bronze_material_receipts UNION ALL
    SELECT 'BRONZE_PURCHASE_ORDER_DETAILS', COUNT(*) FROM bronze_purchase_order_details UNION ALL
    SELECT 'BRONZE_PURCHASE_ORDERS', COUNT(*) FROM bronze_purchase_orders UNION ALL
    SELECT 'BRONZE_RAW_MATERIAL_PRICES', COUNT(*) FROM bronze_raw_material_prices UNION ALL
    SELECT 'BRONZE_SUPPLIER_INVOICES', COUNT(*) FROM bronze_supplier_invoices UNION ALL
    SELECT 'BRONZE_SUPPLIER_PERFORMANCE', COUNT(*) FROM bronze_supplier_performance
)
SELECT a.table_name,
       NVL(e.expected_rows, 0) AS expected_rows,
       a.actual_rows,
       CASE WHEN a.actual_rows = NVL(e.expected_rows, 0) THEN 'MATCH' ELSE 'CHECK' END AS validation_status
FROM actual a
LEFT JOIN expected e ON e.table_name = a.table_name
ORDER BY a.table_name;

-- Overall result for the latest successful batch (from ETL audit records).
SELECT batch_id, batch_status, files_found, files_loaded, files_skipped, files_failed,
       records_read, records_loaded, records_rejected, end_time
FROM bronze_batch_log
WHERE batch_status = 'SUCCESS'
ORDER BY end_time DESC
FETCH FIRST 1 ROW ONLY;


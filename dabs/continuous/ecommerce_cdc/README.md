# E-Commerce Orders Continuous CDC (`ecommerce_cdc`)

A continuous Databricks Asset Bundle showcasing **Change Data Capture (CDC)** with **Lakeflow Spark Declarative Pipelines (`pyspark.pipelines` / `AUTO CDC`)** on Databricks Serverless compute.

---

## Architecture

```text
00_generate_cdc_events.py (Serverless Job)
   │  Writes deterministic JSON CDC batches (INSERT / UPDATE / DELETE + out-of-order events)
   ▼
/Volumes/workspace/default/common/landing/ecommerce_cdc/
   │  Auto Loader (cloudFiles, JSON + explicit schema + _rescued_data)
   ▼
01_bronze_cdc_events.py  ──► bronze_ecommerce_cdc_events (Streaming Table + @dp.expect_or_drop)
   │  dp.create_auto_cdc_flow(keys=["order_id"], sequence_by=sequence_num, stored_as_scd_type=2)
   ▼
02_silver_orders_scd2.py ──► silver_ecommerce_orders_scd2 (SCD Type 2 with __START_AT / __END_AT + Delta CDF)
   │
   ├──► 03_gold_order_kpis.py ──► gold_orders_current_state    (Active records: __END_AT IS NULL)
   ├──► 03_gold_order_kpis.py ──► gold_order_kpis_by_region    (Current-state revenue & order KPIs)
   └──► 03_gold_order_kpis.py ──► gold_order_cdc_audit_summary (SCD2 version counts & active vs. closed audit)
```

### Free Edition Quota Safety (`dev` vs `prod`)
- **`dev` target**: `pipeline_continuous: false` and `continuous_job_pause_status: "PAUSED"` by default so Databricks Free Edition serverless compute quotas are not exhausted by an idle 24/7 stream.
- **`prod` target**: `pipeline_continuous: true` and `continuous_job_pause_status: "UNPAUSED"` for true continuous streaming execution.

---

## Step-by-Step Demo Usage

### 1. Validate & Deploy to `dev`
```bash
cd dabs/continuous/ecommerce_cdc
databricks bundle validate --target dev --profile sandbox
databricks bundle deploy --target dev --profile sandbox
```

### 2. Land Initial Load (`INSERT`s) & Run Pipeline
```bash
databricks bundle run ecommerce_cdc_generator_job --target dev --profile sandbox --params batch_scenario=initial_load
databricks bundle run ecommerce_cdc_pipeline --target dev --profile sandbox
```

### 3. Land Updates, Deletes, and Out-of-Order Late Events
```bash
databricks bundle run ecommerce_cdc_generator_job --target dev --profile sandbox --params batch_scenario=updates_and_deletes
databricks bundle run ecommerce_cdc_generator_job --target dev --profile sandbox --params batch_scenario=out_of_order_late_events
databricks bundle run ecommerce_cdc_pipeline --target dev --profile sandbox
```

---

## Verification SQL Queries

```sql
-- Inspect full SCD Type 2 version history (__START_AT / __END_AT)
SELECT order_id, order_status, quantity, __START_AT, __END_AT
FROM workspace.ecommerce_cdc_dev.silver_ecommerce_orders_scd2
ORDER BY order_id, __START_AT;

-- Inspect per-order CDC audit summary (verifies ORD-1001 ignored stale seq=5, ORD-1004 deleted, ORD-1006 inserted)
SELECT *
FROM workspace.ecommerce_cdc_dev.gold_order_cdc_audit_summary
ORDER BY order_id;

-- Inspect current-state regional KPIs
SELECT *
FROM workspace.ecommerce_cdc_dev.gold_order_kpis_by_region
ORDER BY shipping_region, order_status;
```

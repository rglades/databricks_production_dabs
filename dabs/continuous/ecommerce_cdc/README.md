# E-Commerce Orders Continuous CDC (`ecommerce_cdc`)

A continuous Databricks Asset Bundle showcasing **Change Data Capture (CDC)** using **Structured Streaming + Auto Loader (`cloudFiles`) + `foreachBatch` + atomic SCD Type 2 Delta `MERGE INTO`** in plain PySpark notebooks on Databricks Serverless compute.

---

## Architecture

```text
00_generate_cdc_events.py (Serverless Helper Job)
   │  Writes deterministic JSON CDC batches (INSERT / UPDATE / DELETE + out-of-order events)
   ▼
/Volumes/workspace/default/common/landing/ecommerce_cdc/
   │  Auto Loader (cloudFiles, JSON + explicit schema + _rescued_data, trigger availableNow=True)
   ▼
01_bronze_cdc_events.py  ──► workspace.bronze(_dev).ecommerce_cdc_events
   │  Structured Streaming -> foreachBatch(merge_scd2_microbatch)
   ▼
02_silver_orders_scd2.py ──► workspace.silver(_dev).ecommerce_orders_scd2 (SCD2 + Delta CDF enabled)
   │  Window deduplication + staged Delta MERGE INTO (is_current, effective_from, effective_to)
   │
   ├──► 03_gold_order_kpis.py ──► workspace.gold(_dev).ecommerce_orders_current_state
   ├──► 03_gold_order_kpis.py ──► workspace.gold(_dev).ecommerce_order_kpis_by_region
   └──► 03_gold_order_kpis.py ──► workspace.gold(_dev).ecommerce_order_cdc_audit_summary
```

---

## How It Works (Plain-English Guide)

### 1. Two Jobs, Not Three
This bundle defines **two** jobs in `resources/ecommerce_cdc_jobs.yml`:
1. **`ecommerce_cdc_generator_job`** (1 task): A manual helper job you run to drop simulated CDC JSON files (`INSERT`, `UPDATE`, `DELETE`, and out-of-order events) into the Unity Catalog landing Volume.
2. **`ecommerce_cdc_continuous_job`** (1 job with **3 chained tasks**): Runs `01_ingest_bronze_stream` → `02_merge_silver_scd2` → `03_aggregate_gold_kpis` sequentially via `depends_on`.

### 2. How `continuous:` + `trigger(availableNow=True)` Works
- **Task handoff**: Databricks' job orchestrator tracks `depends_on`. When Task `01` succeeds, Databricks immediately starts Task `02`; when Task `02` succeeds, it starts Task `03`.
- **Why `availableNow=True`?** If Task `01` ran an infinite `processingTime` loop, it would never exit and Tasks `02`/`03` would never run. Instead, `availableNow=True` processes all newly arrived files/rows since the last **checkpoint**, saves the new checkpoint, and exits cleanly.
- **Continuous loop (`prod`)**: With `continuous: { pause_status: UNPAUSED }`, as soon as Task `03` finishes, Databricks immediately starts the next run of the job—creating a continuous cycle. If no new data arrived, Tasks `01` and `02` see nothing new in their checkpoints and finish quickly.

### 3. What Happens When New Files Arrive Mid-Run?
Because `ecommerce_cdc_continuous_job` sets `max_concurrent_runs: 1`, **Run #2 waits until Run #1's Task `03` finishes**:
- Any files dropped into the Volume while Task `02` or `03` is running simply wait safely in the Volume.
- As soon as Task `03` finishes, Run #2 starts immediately and Auto Loader picks up **all** waiting files in one batch.
- **Alternative for lower latency**: If you need Bronze to ingest Batch #2 while Silver/Gold are still processing Batch #1, split the 3 tasks into 3 separate jobs using `trigger: file_arrival` (Bronze) and `trigger: table_update` (Silver & Gold) instead of 1 chained job.

### 4. How `foreachBatch` SCD Type 2 `MERGE INTO` Works (vs. Delta CDF)
- **Within each micro-batch**: `02_silver_orders_scd2.py` deduplicates incoming Bronze events by `order_id` (keeping the highest `sequence_num` via `Window`), then builds a **2-branch staged union**:
  1. `rows_to_close` (`merge_key = order_id`): Matches the active Silver row (`is_current = true`) when `src.sequence_num > tgt.sequence_num` and closes it (`is_current = false`, `effective_to = src.event_timestamp`).
  2. `rows_to_insert` (`merge_key = NULL`): Forces `WHEN NOT MATCHED` to insert the new active row (`is_current = true`, `effective_to = NULL`) for non-`DELETE` events.
- **Out-of-order protection**: If a stale late event arrives with a lower `sequence_num` than the active Silver row, `src.sequence_num > tgt.sequence_num` filters it out so newer state is never overwritten.
- **Delta Change Data Feed (`delta.enableChangeDataFeed = 'true'`)**: Enabled on Silver so downstream consumers can *read* row-level changes out of Silver via `table_changes(...)` or `readChangeFeed`—complementing the *incoming* CDC `MERGE INTO`.

### Free Edition Quota Safety (`dev` vs `prod`)
- **`dev` target**: `continuous_job_pause_status: "PAUSED"` by default so Databricks Free Edition serverless compute quotas are not exhausted by an idle 24/7 loop. Trigger `ecommerce_cdc_continuous_job` on demand after landing CDC batches.
- **`prod` target**: `continuous_job_pause_status: "UNPAUSED"` for continuous job orchestration.

---

## Step-by-Step Demo Usage

### 1. Validate & Deploy to `dev`
```bash
cd dabs/continuous/ecommerce_cdc
databricks bundle validate --target dev --profile sandbox
databricks bundle deploy --target dev --profile sandbox
```

### 2. Land Initial Load (`INSERT`s) & Run Continuous Job Once
```bash
databricks bundle run ecommerce_cdc_generator_job --target dev --profile sandbox --params batch_scenario=initial_load
databricks bundle run ecommerce_cdc_continuous_job --target dev --profile sandbox
```

### 3. Land Updates, Deletes, and Out-of-Order Late Events
```bash
databricks bundle run ecommerce_cdc_generator_job --target dev --profile sandbox --params batch_scenario=updates_and_deletes
databricks bundle run ecommerce_cdc_generator_job --target dev --profile sandbox --params batch_scenario=out_of_order_late_events
databricks bundle run ecommerce_cdc_continuous_job --target dev --profile sandbox
```

---

## Verification SQL Queries

```sql
-- Inspect full SCD Type 2 version history (is_current, effective_from, effective_to)
SELECT order_id, order_status, quantity, sequence_num, is_current, effective_from, effective_to
FROM workspace.silver_dev.ecommerce_orders_scd2
ORDER BY order_id, sequence_num;

-- Inspect per-order CDC audit summary (verifies ORD-1001 ignored stale seq=5, ORD-1004 deleted, ORD-1006 inserted)
SELECT *
FROM workspace.gold_dev.ecommerce_order_cdc_audit_summary
ORDER BY order_id;

-- Inspect current-state regional KPIs
SELECT *
FROM workspace.gold_dev.ecommerce_order_kpis_by_region
ORDER BY shipping_region, order_status;

-- Inspect Silver's Delta Change Data Feed (CDF) produced by foreachBatch MERGE INTO
SELECT order_id, order_status, is_current, _change_type, _commit_version
FROM table_changes('workspace.silver_dev.ecommerce_orders_scd2', 0)
ORDER BY _commit_version, order_id;
```

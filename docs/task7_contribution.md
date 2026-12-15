# Task 7 — Design Document Contribution Notes

**Scope:** This section documents the contribution for Task 4 (Airflow orchestration), Task 5 (data quality and reconciliation), and the Task 6 serving-layer refresh integration. It is not the complete group design document. The Task 6 serving-layer design and dashboard content, live ER diagram, and remaining team contributions should be completed by their respective owners.

## 1. Architecture contribution

The implemented workflow connects file-based retail source data to a PostgreSQL warehouse through Airflow. Source files are checked and ingested into raw/staging structures; dimension and fact SQL populate the warehouse; quality checks gate the final serving refresh. Metabase reads the serving schema through the read-only `bi_reader` role.

The operational sequence is:

`Source validation → Reference ingestion → Daily ingestion → Dimension loading → Fact loading → Blocking quality checks → Serving refresh`

The serving objects are initialized separately after warehouse tables exist. The scheduled workflow refreshes the already-created materialized views; it does not recreate the serving schema on every run.

## 2. Task 4 — DAG orchestration

The master DAG is named `kalakal_retail_pipeline`. It uses the Asia/Manila timezone, a daily `0 2 * * *` schedule, `catchup=False`, `max_active_runs=1`, and `max_active_tasks=2`. Default task behavior includes two retries with a five-minute delay. A failure callback writes DAG, task, run, and exception details to the task logs.

The task dependency chain is explicit: source-file check precedes reference and daily ingestion; ingestion precedes dimension and fact loading; quality checks precede the serving refresh. A missing source file raises a retryable `AirflowException`; a missing/invalid required business date or a blocking data-quality failure raises `AirflowFailException`.

The alternate DAG, `kalakal_task4_daily_pipeline`, is manually triggered and requires `business_date` in `dag_run.conf`. It validates source paths against `RELEASE_MANIFEST.csv`, including file size and SHA-256 checksum, then runs ingestion, dimensional processing, fact loading, quality checks, and serving refresh. The team should designate one DAG as the official submission workflow to avoid duplicate processing.

**Backfill and idempotency approach:** The master DAG disables automatic catchup. The alternate DAG deletes the selected business date's existing fact rows before reloading the date through the full-history fact SQL. The ingestion code uses file checksums and the manifest to skip identical files and replace previously loaded rows when a re-delivered file has changed. Historical backfills should therefore be triggered deliberately for an explicit business date and monitored; do not run overlapping DAGs for the same date.

## 3. Task 5 — Data quality and reconciliation

The POS validation compares staging and fact row counts and net sales for the selected business date. It also checks the POS fact grain `(receipt_no, line_no, txn_type)` for duplicates. Additional diagnostics count unknown store keys, unknown product keys, unmatched nonblank loyalty-card values, and transactions without a loyalty card.

The audit record is written to `audit.task_execution_log` with the business date, input/output row counts, rejected-row count, duration, status, and timestamp. Status is `FAILURE` when a blocking reconciliation or duplicate-grain check fails, `SUCCESS_WITH_EXCEPTIONS` when the blocking checks pass but exception rows remain, and `SUCCESS` when no exceptions are reported.

Previously recorded execution evidence for business date 2026-10-03 showed 17,889 staging POS rows and 17,889 fact POS rows, with staging and fact net sales both equal to ₱2,070,206.50 and zero duplicate grain groups. The audit status was `SUCCESS_WITH_EXCEPTIONS`, with 4,326 exception rows. Diagnostics recorded 746 unknown stores, 4 unknown products, 3,725 unmatched loyalty-card customer rows, and 10,379 transactions without loyalty cards. These categories can overlap; the 4,326 exception-row count is a distinct-row count and must not be calculated by adding the diagnostic category totals.

The exceptions are retained for transparency rather than silently assigned to incorrect dimension members. In particular, placeholder/unknown product and store references remain mapped to the unknown member until source/master data can resolve them. Transactions without a loyalty card are distinguished from nonblank loyalty-card values that fail to match a customer.

## 4. Task 6 — Serving refresh integration contribution

The Task 6 contributor's `sql/04_serving_layer.sql` defines five materialized aggregates and a channel-comparison view, plus the `serving.refresh_all()` procedure. This contribution integrates the procedure into the Task 4 workflow: the serving refresh task runs `CALL serving.refresh_all()` only after the blocking quality checks succeed.

The serving SQL must be executed once after warehouse objects and the `bi_reader` role are initialized. The materialized views are created `WITH NO DATA`; the procedure performs their initial and subsequent refreshes. The refresh task does not run the old `04_refresh_serving.sql` view-creation script.

## 5. Evidence and limitations to complete

Before final submission, attach current Airflow screenshots or logs showing the official DAG graph and a successful end-to-end run, plus a fresh audit row for the selected business date. Re-run the reconciliation after the final integration because the evidence above predates this packaged update. The current project ZIP did not include `init-db/`, source data, or a database dump, so a clean-room deployment and live database validation could not be performed from this archive alone.

The full group design document still needs the live-database ER diagram, Task 6 dashboard questions and answers, and the remaining members' contribution statements. Those are outside this contribution section.

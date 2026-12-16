# Kalakal Retail Data Platform

Containerized retail analytics using Apache Airflow 3.4.0 (LocalExecutor), PostgreSQL 16.4 and Metabase v0.50.25.

## Quick start (six command lines)

Prerequisites: Docker Desktop with Compose v2, Git, official source deliveries, sufficient disk space and preferably at least 8 GB allocated RAM. Run from the repository root in PowerShell.

```powershell
if (!(Test-Path .env)) { Copy-Item .env.example .env }
if (!(Select-String -Path .env -Pattern '^AIRFLOW_JWT_SECRET=.+docker compose ps -a
docker compose exec -T airflow-scheduler airflow dags list-import-errors
```

Place Release 1 files under `data/landing/` before starting ingestion, preserving their relative paths. Preserve its MANIFEST.csv as MANIFEST_RELEASE1.csv. Open Airflow at http://localhost:8080 and Metabase at http://localhost:3000. Use the local Metabase credentials configured in .env. Airflow uses SimpleAuthManager; inspect its generated local login credentials privately (do not publish them). The JWT secret is generated once and retained across restarts.

First boot initializes raw/staging schemas and the read-only BI role. airflow-init applies SQL scripts 00_ingestion_migration, 01_warehouse_ddl, 04_serving_layer, 07_pipeline_audit and 09_warehouse_state. metabase-bootstrap configures the serving connection and restores the dashboard automatically.

## Official pipeline

Use **kalakal_delivery_pipeline** only; keep legacy backfill, daily, master and parser-test DAGs paused. The official DAG is scheduled at 02:00 Asia/Manila with catchup disabled and one active run. It is initially paused. Unpausing may start a scheduled run; inspect active runs before triggering another.

The four tasks run in order: resolve_delivery → validate_delivery → process_delivery → verify_delivery. Numbered MANIFEST_RELEASE*.csv files are discovered automatically in numeric order. The optional Airflow variable kalakal_manifest_names can explicitly list manifests, for example:

```json
["MANIFEST_RELEASE1.csv"]
```

Unpause the official DAG and trigger with configuration `{}` for full delivery processing. Wait for success. A fresh warehouse requires a full initial load. Do not use initialize_baseline on an empty warehouse.

## Release 2 delivery (no implementation changes)

Extract Release 2 separately. Read its release notes and verify all declared file sizes and SHA-256 hashes. Back up overlapping Release 1 files outside the landing directory. Copy the declared Release 2 files into the same relative landing paths, replacing corrected files. Preserve its manifest as MANIFEST_RELEASE2.csv without overwriting the Release 1 manifest.

Automatic discovery includes the new manifest. If maintaining the optional Airflow variable, use:

```json
["MANIFEST_RELEASE1.csv", "MANIFEST_RELEASE2.csv"]
```

Later numbered manifests take precedence for overlapping paths. Scheduled runs prioritize changed files; when none are changed, the resolver targets the previous Manila calendar date. Keep the DAG paused outside the supplied historical coverage unless new daily deliveries are available. Trigger the same DAG with `{}`. No source-code changes are required.

For the required historical rerun, trigger with:

```json
{"business_date":"2026-10-03"}
```

The date selects matching manifest entries; a changed delivery triggers a full transactional warehouse rebuild from accumulated staging. Unchanged files are skipped by checksum and parser version. The warehouse fingerprint and dirty flag track whether rebuilding is needed.

## Failure and recovery

Manifest validation checks file sizes and SHA-256 before ingestion, plus expected daily, weekly and monthly source cadence. The documented October 17 Release 1 late order delivery is explicitly exempted until Release 2. Tasks have two retries with a two-minute delay. Terminal failures are logged; an optional KALAKAL_FAILURE_WEBHOOK_URL enables a Slack-compatible notification (external delivery not tested). Preflight outcomes are persisted per attempt. To demonstrate failure safely, use a separate test manifest with an intentionally incorrect checksum for a selected date, passing its filename in the run configuration's manifest_names array. Never corrupt the official source files. Inspect the failed task and audit records, then trigger the same date using the valid configured manifests.

Raw/staging ingestion commits in batches; warehouse reset, dimensions, facts, blocking quality checks, serving refresh and warehouse state update commit together. A warehouse failure rolls back that transaction; previously committed staging remains available for recovery. Persistent audit tables record runs, steps, files and quality checks.

## Warehouse and BI

Four fact tables cover POS sales, online sales, fulfillment and inventory snapshots. Conformed dimensions and SCD Type 2 history support as-of joins. Five materialized aggregates and a channel-comparison view serve Metabase through bi_reader, with no direct warehouse access. The dashboard includes four KPIs, six analytical questions, and global date, region and store-format filters. Cross-channel merchandise sales use a common date/region/format grain; historical versus current store format uses the store business key.

## Validated results

| Metric | Release 1 | Combined Release 2 |
|---|---:|---:|
| Manifest files | 2,894 | 3,026 |
| Input rows | 17,114,695 | 18,072,724 |
| Loaded rows | 17,043,428 | 17,997,788 |
| Quarantined rows | 71,267 | 74,936 |
| Reconciliation difference | 0 | 0 |

Release 2 processed 132 new and five corrected files, skipped 2,889 unchanged files, and passed 40/40 warehouse checks. October 3 POS lines increased from 17,403 to 17,945 and net sales from PHP 2,012,587.25 to PHP 2,076,971.50. October 17 distinct online orders increased from 197 to 951. The subsequent October 3 rerun skipped all four files and preserved these totals without rebuilding.

Release 2 dashboard KPIs: net POS sales PHP 1,159,471,797.28; completed online sales PHP 176,364,420.48; on-time delivery 97.23%; stockout 0.15%.

All 16 Release 2 SQL benchmarks passed the three-second target; maximum measured PostgreSQL client time was 141.742 ms. Compact aggregates and indexes avoid scanning the full fact tables for dashboard queries. These are individual query measurements, not simultaneous browser rendering times. Evidence is in tests/. Fresh deployment and dashboard restoration were tested separately on an empty warehouse; a second full historical load on that isolated deployment was not performed.

The pre-release2-validated tag (9fcf2697b587959ff0e862c2cc250f918bf744fb) identifies the unchanged implementation used for the December 15 Release 1/Release 2 demonstration. December 16 hardening subsequently changed orchestration, dependencies and credential configuration. The final implementation was validated separately: six healthy services and both initialization jobs exited successfully on isolated fresh volumes; BI permissions passed; 10 questions, 13 cards, 3 filters and 30 connections restored; checksum and missing-delivery failures each exhausted three attempts; recovery skipped four files and passed 40/40 checks. All 3,026 per-file reconciliation records have zero difference (tests/file_reconciliation_results.csv). Five controlled resolver tests passed, including automatic manifest discovery and scheduled-date selection. The revised scheduled-date branch was not replayed in a live scheduled run. The original warehouse retained 16,748,530 fact records and its Release 2 fingerprint after restoration. See tests/task1_*, tests/task4_* and tests/task5_* for evidence.

Limitations: the fresh deployment reused the pinned image and did not replay the historical load. Changed files trigger a full warehouse rebuild, which can lock tables and regenerate surrogate keys. Cadence checks are not an independent freshness SLA; external webhook delivery is untested.

## Repository layout and operations

- dags/: orchestration and ETL
- sql/: canonical warehouse, quality, serving and audit SQL
- init-db/: first-boot database setup
- dashboard/: export, restore and bootstrap
- tests/: validation scripts and evidence
- docs/: design and contributions
- data/landing/: local data, excluded from Git

Stop and resume using Docker Desktop or Compose without deleting volumes. Do not remove volumes unless permanent data loss is intended. Inspect Airflow task logs and Docker service logs when troubleshooting. Warehouse host port is 5433; internal address is postgres-dw:5432.

## Security and submission

This is a local academic demonstration, not a production-hardened deployment. Demonstration passwords must be replaced and access restricted before any production or public deployment. Keep actual .env files, source datasets, database backups and private credentials out of Git and the submission archive. Preserve dashboard export and restoration scripts.
 -Quiet)) { $bytes = New-Object byte[] 64; $rng = [System.Security.Cryptography.RandomNumberGenerator]::Create(); $rng.GetBytes($bytes); $rng.Dispose(); (Get-Content .env | Where-Object { $_ -notmatch '^AIRFLOW_JWT_SECRET=' }) | Set-Content .env -Encoding ASCII; Add-Content .env ('AIRFLOW_JWT_SECRET=' + [Convert]::ToBase64String($bytes)) }
docker compose config --quiet
docker compose up -d --build
docker compose ps -a
docker compose exec -T airflow-scheduler airflow dags list-import-errors
```

Place Release 1 files under `data/landing/` before starting ingestion, preserving their relative paths. Preserve its MANIFEST.csv as MANIFEST_RELEASE1.csv. Open Airflow at http://localhost:8080 and Metabase at http://localhost:3000. Use the local credentials configured in .env.

First boot initializes raw/staging schemas and the read-only BI role. airflow-init applies SQL scripts 00_ingestion_migration, 01_warehouse_ddl, 04_serving_layer, 07_pipeline_audit and 09_warehouse_state. metabase-bootstrap configures the serving connection and restores the dashboard automatically.

## Official pipeline

Use **kalakal_delivery_pipeline** only; keep legacy backfill, daily, master and parser-test DAGs paused. The official DAG is scheduled at 02:00 Asia/Manila with catchup disabled and one active run. It is initially paused. Unpausing may start a scheduled run; inspect active runs before triggering another.

In Airflow Admin > Variables, set kalakal_manifest_names to the JSON array:

```json
["MANIFEST_RELEASE1.csv"]
```

Unpause the official DAG and trigger with configuration `{}` for full delivery processing. Wait for success. A fresh warehouse requires a full initial load. Do not use initialize_baseline on an empty warehouse.

## Release 2 delivery (no implementation changes)

Extract Release 2 separately. Read its release notes and verify all declared file sizes and SHA-256 hashes. Back up overlapping Release 1 files outside the landing directory. Copy the declared Release 2 files into the same relative landing paths, replacing corrected files. Preserve its manifest as MANIFEST_RELEASE2.csv without overwriting the Release 1 manifest.

Change the Airflow variable to:

```json
["MANIFEST_RELEASE1.csv", "MANIFEST_RELEASE2.csv"]
```

Later manifests take precedence for overlapping paths. Trigger the same DAG with `{}`. No source-code changes are required.

For the required historical rerun, trigger with:

```json
{"business_date":"2026-10-03"}
```

The date selects matching manifest entries; a changed delivery triggers a full transactional warehouse rebuild from accumulated staging. Unchanged files are skipped by checksum and parser version. The warehouse fingerprint and dirty flag track whether rebuilding is needed.

## Failure and recovery

Manifest validation checks file sizes and SHA-256 before ingestion. To demonstrate failure safely, use a separate test manifest with an intentionally incorrect checksum for a selected date, passing its filename in the run configuration's manifest_names array. Never corrupt the official source files. Inspect the failed task and audit records, then trigger the same date using the valid configured manifests.

Raw/staging ingestion commits in batches; warehouse reset, dimensions, facts, blocking quality checks, serving refresh and warehouse state update commit together. A warehouse failure rolls back that transaction; previously committed staging remains available for recovery. Persistent audit tables record runs, steps, files and quality checks.

## Warehouse and BI

Four fact tables cover POS sales, online sales, fulfillment and inventory snapshots. Conformed dimensions and SCD Type 2 history support as-of joins. Five materialized aggregates and a channel-comparison view serve Metabase through bi_reader, with no direct warehouse access. The dashboard includes four KPIs, six analytical questions, and global date, region and store-format filters. Cross-channel merchandise sales use a common date/region/format grain; historical versus current store format uses the store business key.

## Validated results

| Metric | Release 1 | Combined Release 2 |
|---|---:|---:|
| Manifest files | 2,894 | 3,026 |
| Input rows | 17,114,695 | 18,072,724 |
| Loaded rows | 17,043,428 | 17,997,788 |
| Quarantined rows | 71,267 | 74,936 |
| Reconciliation difference | 0 | 0 |

Release 2 processed 132 new and five corrected files, skipped 2,889 unchanged files, and passed 40/40 warehouse checks. October 3 POS lines increased from 17,403 to 17,945 and net sales from PHP 2,012,587.25 to PHP 2,076,971.50. October 17 distinct online orders increased from 197 to 951. The subsequent October 3 rerun skipped all four files and preserved these totals without rebuilding.

Release 2 dashboard KPIs: net POS sales PHP 1,159,471,797.28; completed online sales PHP 176,364,420.48; on-time delivery 97.23%; stockout 0.15%.

All 16 Release 2 SQL benchmarks passed the three-second target; maximum measured PostgreSQL client time was 141.742 ms. Compact aggregates and indexes avoid scanning the full fact tables for dashboard queries. These are individual query measurements, not simultaneous browser rendering times. Evidence is in tests/. Fresh deployment and dashboard restoration were tested separately on an empty warehouse; a second full historical load on that isolated deployment was not performed.

The pre-release2-validated tag identifies the implementation used for both releases. Subsequent documentation/evidence commits do not change the executable pipeline.

## Repository layout and operations

- dags/: orchestration and ETL
- sql/: canonical warehouse, quality, serving and audit SQL
- init-db/: first-boot database setup
- dashboard/: export, restore and bootstrap
- tests/: validation scripts and evidence
- docs/: design and contributions
- data/landing/: local data, excluded from Git

Stop and resume using Docker Desktop or Compose without deleting volumes. Do not remove volumes unless permanent data loss is intended. Inspect Airflow task logs and Docker service logs when troubleshooting. Warehouse host port is 5433; internal address is postgres-dw:5432.

## Security and submission

This is a local academic demonstration, not a production-hardened deployment. Fixed demonstration credentials and JWT secret must be replaced and access restricted before any production or public deployment. Keep actual .env files, source datasets, database backups and private credentials out of Git and the submission archive. Preserve dashboard export and restoration scripts.

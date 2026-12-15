
# Kalakal Retail Data Platform

A containerized retail data warehouse and business intelligence platform
using Apache Airflow 3.4.0 (LocalExecutor), PostgreSQL 16.4, and
Metabase v0.50.25.

## Prerequisites

- Docker Desktop with Docker Compose v2+
- Git
- At least 8 GB RAM recommended for Docker
- Sufficient disk space for landing data and warehouse storage
- Official Kalakal source data and delivery manifests

## Quick Start

Run the following commands from the repository root using PowerShell.

1. Create the local environment configuration if it does not exist:

   ```powershell
   if (!(Test-Path .env)) { Copy-Item .env.example .env }
   ```

2. Place the official source files and manifest in `data/landing/`,
   preserving the supplied directory structure.

3. Start the platform:

   ```powershell
   docker compose up -d --build
   ```

4. Verify service status:

   ```powershell
   docker compose ps -a
   ```

5. Check Airflow DAG imports:

   ```powershell
   docker compose exec -T airflow-scheduler airflow dags list-import-errors
   ```

6. Open Airflow at http://localhost:8080 and Metabase at
   http://localhost:3000.

Local demonstration credentials are defined in `.env.example`.
Actual environment configuration must remain in the untracked `.env` file.

## Automated Initialization

The platform initializes its components in dependency order.

### PostgreSQL

The first-boot scripts in `init-db/` create the database schemas,
read-only BI role, raw tables, and staging tables.

### Airflow Initialization

The `airflow-init` service initializes the Airflow metadata database
and executes the following canonical warehouse SQL scripts:

- `sql/00_ingestion_migration.sql`
- `sql/01_warehouse_ddl.sql`
- `sql/04_serving_layer.sql`
- `sql/07_pipeline_audit.sql`

Warehouse and serving definitions are maintained in `sql/` to avoid
duplicate initialization scripts.

### Metabase Initialization

The `metabase-bootstrap` service automatically:

- Initializes the Metabase administrator account when required.
- Configures the PostgreSQL serving-layer connection.
- Uses the read-only `bi_reader` database role.
- Restores the exported dashboard and saved analytical questions.
- Validates existing dashboard objects to avoid duplicate restoration.

## Data Pipeline

The platform separates source ingestion, staging, dimensional modeling,
fact loading, data quality, and business intelligence serving.

Source files are tracked using SHA-256 checksums and parser versions.
Previously processed unchanged files can be skipped, while changed
files can be reprocessed.

The existing historical backfill DAG is
`kalakal_release1_backfill`.

The existing manual daily DAG is
`kalakal_task4_daily_pipeline`.

The master orchestration DAG is
`kalakal_retail_pipeline`.

During integration, these DAGs must remain paused unless explicitly
required for a controlled execution.

The final manifest-driven orchestration, historical correction recovery,
and Release 2 execution instructions will be documented after
integration and runtime validation.

## Warehouse and Data Quality

The warehouse implements conformed dimensions, slowly changing
dimensions, and four fact tables:

- POS sales
- Online sales
- Order fulfillment
- Inventory snapshots

Data quality validation covers ingestion reconciliation, duplicate
fact grains, monetary reconciliation, inventory quantities,
foreign keys, and slowly changing dimension consistency.

Persistent pipeline audit tables support run-level, task-level,
file-level, and quality-check logging.

The final integration of these audit and recovery modules into
the official orchestration workflow is in progress.

## Business Intelligence

The Kalakal Retail Intelligence Dashboard includes:

- Net POS Sales
- Completed Online Sales
- On-Time Delivery Rate
- Stockout Rate
- Six analytical business questions
- Global date, region, and store-format filters
- Cross-channel sales comparison
- Historical versus current store-format analysis

Metabase accesses the serving schema using a read-only database role.

The dashboard export and restoration scripts are located in
`dashboard/`.

## Validation Evidence

Previously completed local validation includes:

- Release 1 historical ingestion and warehouse loading.
- Source row reconciliation.
- Forty warehouse quality checks.
- Dashboard export and restoration.
- Global dashboard filter validation.
- Serving-layer query performance benchmarks.
- Fresh deployment and automatic dashboard restoration tests.

Performance and deployment evidence is available in `tests/`.

These results describe previously tested components. Final integrated
pipeline execution and Release 2 recovery still require validation.

## Data Persistence

PostgreSQL, Airflow metadata, and Metabase use persistent Docker volumes.

To stop the platform without deleting stored data:

```powershell
docker compose stop
```

To resume:

```powershell
docker compose up -d
```

Do not execute `docker compose down -v` unless permanent deletion
of the local database volumes is intended.

## Troubleshooting

- Airflow: http://localhost:8080
- Metabase: http://localhost:3000
- Warehouse host port: 5433 by default
- Internal warehouse address: postgres-dw:5432
- Airflow warehouse connection ID: kalakal_dw

Inspect service logs using:

```powershell
docker compose logs --tail=100 airflow-scheduler postgres-dw
```

Inspect failed task logs through the Airflow interface.

## Repository Layout

- `dags/`: Airflow orchestration and reusable ETL modules
- `sql/`: Canonical warehouse, quality, audit, and serving SQL
- `init-db/`: First-boot PostgreSQL initialization
- `dashboard/`: Dashboard export, restoration, and bootstrap
- `tests/`: Validation scripts and execution evidence
- `docs/`: Design and contribution documentation
- `docker/`: Container build configuration
- `data/landing/`: Local source data excluded from version control

## Submission and Security

Do not commit source datasets, actual environment files, database
backups, active authentication tokens, or personal credentials.

Final execution evidence and contribution statements must accurately
reflect the completed and verified implementation.

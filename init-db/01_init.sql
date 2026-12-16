-- Create pipeline layer schemas
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS warehouse;
CREATE SCHEMA IF NOT EXISTS serving;
CREATE SCHEMA IF NOT EXISTS audit;

-- Create read-only BI role for Metabase / Dashboard
\getenv bi_password BI_READER_PASSWORD
SELECT format('CREATE ROLE bi_reader LOGIN PASSWORD %L', :'bi_password')
WHERE NOT EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = 'bi_reader')
\gexec

-- Restrict BI role to only the serving schema (read-only)
REVOKE ALL ON SCHEMA public FROM bi_reader;
GRANT USAGE ON SCHEMA serving TO bi_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA serving TO bi_reader;
ALTER DEFAULT PRIVILEGES IN SCHEMA serving GRANT SELECT ON TABLES TO bi_reader;

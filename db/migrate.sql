\set ON_ERROR_STOP on

BEGIN;

-- Serialize migration and seed runs for this database.
SELECT pg_advisory_xact_lock(74102965);

CREATE TABLE IF NOT EXISTS schema_migrations (
    version text PRIMARY KEY,
    applied_at timestamptz NOT NULL DEFAULT now()
);

SELECT NOT EXISTS (
    SELECT 1 FROM schema_migrations WHERE version = '001_initial_schema'
) AS apply_initial_schema
\gset

\if :apply_initial_schema
    \ir migrations/001_initial_schema.sql
    INSERT INTO schema_migrations (version) VALUES ('001_initial_schema');
\endif

SELECT NOT EXISTS (
    SELECT 1 FROM schema_migrations WHERE version = '002_seat_fencing'
) AS apply_seat_fencing
\gset

\if :apply_seat_fencing
    \ir migrations/002_seat_fencing.sql
    INSERT INTO schema_migrations (version) VALUES ('002_seat_fencing');
\endif

\ir seed.sql

COMMIT;

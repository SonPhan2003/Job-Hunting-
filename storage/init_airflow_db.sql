-- Creates the Airflow metadata database if it doesn't already exist.
-- Runs via docker-entrypoint-initdb.d (psql \gexec trick — no IF NOT EXISTS in PG).
SELECT 'CREATE DATABASE airflow_meta'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'airflow_meta')\gexec

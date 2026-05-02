# BeejanRide Data Platform

## Overview

BeejanRide is a modern ELT analytics platform built to automate the complete data pipeline — from raw source data to analytics-ready models — without any manual intervention.

The platform is built using the modern data stack:

Airbyte — Data ingestion from source systems into BigQuery
Dbt— Data - transformation across staging, intermediate, and marts layers
Apache Airflow — Orchestration of the complete ELT workflow
BigQuery — Cloud data warehouse
Docker — Containerised deployment

# Architecture 

From the source system which is the Airbyte (Ingestion Layer) to the BigQuery Raw Layer to the dbt Transformation (Staging → Intermediate → Marts) to the  BigQuery Analytics Layer to the Email Notification (Alerting Layer). All layers orchestrated by Apache Airflow running in Docker

# Orchestration Design

The Airflow DAG  orchestrates the complete ELT pipeline automatically on a daily.

# Pipeline Flow

start → trigger_airbyte_sync → dbt_debug → run_staging → run_intermediate → run_marts → run_tests → send_success_email → end


## Scheduling

The DAG runs automatically every day at 6am UTC using a cron expression:

schedule="0 6 * * *"

Note....No manual triggering is required in production.

# Failure Handling & Retries

Every task in the pipeline is configured to:

Retry 3 times before marking as failed
Wait 5 minutes between each retry
This handles  network issues with Airbyte or BigQuery


# Idempotency

Idempotency is maintained in three ways:

1. max_active_runs=1
Only one DAG run can execute at a time. If a run is triggered while another is still running, it is queued and not duplicated.

2. Airbyte Incremental Sync
Airbyte tracks the last synced record using a cursor field. On each run, only new or updated records are ingested — preventing duplicate data in BigQuery.

3. dbt Incremental Models
dbt models process only new or updated records on each run. Running the pipeline twice produces the same result in BigQuery with no duplicate rows.

# Backfills

To run a backfill for a specific date range, we can backfill from date 20th May to 24th May.


The DAG is designed to be idempotent so backfills are safe to run without producing duplicate data.


# Monitoring

Airflow UI — Monitor all DAG runs, task statuses and logs at `http://localhost:8080`
Email Alerts — A success email is sent to the team after every successful pipeline run
dbt Tests — 42 data quality tests run after every transformation to validate data integrity

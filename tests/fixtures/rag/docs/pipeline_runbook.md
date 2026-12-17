# Stock pipeline runbook

Internal operations manual for the daily ELT pipeline (synthetic test document).

## Restarting a failed DAG run

Open the Airflow UI, select the failed task and clear it with downstream tasks. If the failure was in a Spark job, rerun the job for the same date first; every Spark job is idempotent per date partition, so reruns replace the partition instead of duplicating it.

## Data quality failures

When dq-silver fails, query the dq_results table for checks with status fail. A schema_type_changes failure usually means the provider changed a field type; update the contract in dq/suites.py only after confirming the change is intended.

## Rotating API keys

Polygon and Alpha Vantage keys live in the .env file. After rotating a key, recreate the Airflow container so it picks up the new value.

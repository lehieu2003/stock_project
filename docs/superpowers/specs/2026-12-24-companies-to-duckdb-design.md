# Company data: PostgreSQL to DuckDB

**Why:** `dim_companies` only had tickers, so `mart_sector_performance` grouped
everything under a blank sector.

**Flow:** PostgreSQL `source.*` -> `silver/postgres/companies/snapshot_date=D/companies.parquet`
-> DuckDB `dim_companies` -> dbt.

- `export-source-companies` writes one full snapshot; it fails when the source is
  empty. Last task of `stock_source_monthly`.
- `load-warehouse-companies` loads the newest snapshot. It rejects missing or
  duplicate tickers, then upserts by `ticker`, keeping `company_id`. Runs in
  `stock_elt_daily` after the fact loads and before `dbt_build`; does nothing
  when no snapshot exists.

**Approaches**

- Chosen: Parquet snapshot in the lake, loaded by the daily DAG. DuckDB has one
  writer, so the monthly DAG must not write to it.
- Spark for the transform: not needed for about 15,500 normalized rows.
- DuckDB reading PostgreSQL directly: less code, but it skips the lake and makes
  the daily DAG depend on PostgreSQL.

**Non-goals:** history of company changes; sectors for tickers absent from the
source (for example crypto tickers from news).

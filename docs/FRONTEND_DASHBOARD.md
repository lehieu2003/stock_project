# Frontend Dashboard Plan

Version 1 will use a custom frontend dashboard built with plain HTML, CSS, and
JavaScript instead of Power BI.

## Scope

The dashboard should be a local, lightweight UI for inspecting the DuckDB marts
created by the pipeline:

- `mart_price_trends`
- `mart_ticker_sentiment`
- `mart_topic_sentiment`
- `mart_abnormal_volume`
- `mart_sector_performance`

## Recommended Shape

Use a small static frontend under `dashboard_report/`:

```text
dashboard_report/
  index.html
  styles.css
  app.js
```

The data remains generated under `dashboard/data/`:

```text
dashboard/
  data/
    price_trends.json
    ticker_sentiment.json
    topic_sentiment.json
    abnormal_volume.json
    sector_performance.json
```

DuckDB remains the warehouse. The `export-marts` command writes mart views to
JSON files under `dashboard/data/`, then the frontend reads those JSON files
directly. This keeps v1 simple and avoids adding a backend server before it is
needed.

```powershell
python -m stock_project.cli export-marts --refresh
```

## Dashboard Views

- Price trend table and simple chart by ticker/date.
- Ticker sentiment table filtered by ticker and sentiment label.
- Topic sentiment summary by topic.
- Abnormal volume list for quick anomaly inspection.
- Sector/industry performance summary.

## Constraints

- No Power BI in v1.
- No frontend framework unless plain HTML/CSS/JS becomes painful.
- Keep generated dashboard data out of git if it is large or derived from raw
  API responses.
- The dashboard should read only curated mart exports, not raw API JSON.

## Next Implementation Slice

1. Add a richer dashboard smoke test that verifies the UI can load exported JSON in a browser.
2. Document how to open the dashboard locally.

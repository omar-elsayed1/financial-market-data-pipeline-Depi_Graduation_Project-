# Architecture

![Architecture](images/architecture.png)

The same diagram in text form (GitHub renders it automatically):

```mermaid
flowchart LR
    API["Twelve Data REST API<br/>daily prices, JSON"] --> CLIENT
    subgraph ING["Ingestion (Python)"]
        CLIENT["api_client.py<br/>retries, backoff, hides API key"] --> PROVIDER["provider.py<br/>build request, validate payload"]
        EXTRACT["extract.py<br/>start date = latest stored date - 5 days"] -.-> PROVIDER
    end
    PROVIDER -->|save_raw| RAW[("raw.api_responses<br/>untouched JSON")]
    PROVIDER --> CLEAN
    subgraph TR["Transformation (Pandas)"]
        CLEAN["clean.py<br/>types, UTC, duplicates, missing values"] --> METRICS["metrics.py<br/>returns, averages, volatility, volume"]
    end
    CLEAN -.->|rejected rows, quality checks| OPS[("ops.*<br/>run log, rejected rows, quality results")]
    METRICS -->|"upsert (ON CONFLICT)"| FACT[("analytics.fact_daily_price<br/>analytics.dim_symbol")]
    FACT -.->|latest date| EXTRACT
    FACT -.->|history for rolling windows| METRICS
    FACT --> SQL["analytics_queries.sql<br/>window functions + CTEs"]
    FACT --> CHARTS["plot_timeseries.py<br/>time-series charts"]
    FACT --> REPORT["data_quality_report.md"]
    OPS --> REPORT
    AIRFLOW["Apache Airflow DAG<br/>weekdays 23:30 UTC, one task per ticker, 3 retries"] -.->|schedules and retries| CLIENT
    AIRFLOW -.->|logs every run| OPS
```

## Components

| Component | Responsibility |
|---|---|
| `ingestion/api_client.py` | Sends HTTP requests. Retries connection errors, timeouts, HTTP 429 (honoring `Retry-After`) and 5xx with exponential backoff. Fails immediately on other 4xx errors. Removes the API key from every log line and error. |
| `ingestion/provider.py` | The only file that knows the Twelve Data endpoint, parameters and response shape. Checks that the JSON has data rows with the required fields. |
| `ingestion/extract.py` | Incremental logic: the start date is the latest stored date minus a 5-day overlap. |
| `db/loaders.py` | All database access: `save_raw`, `get_last_loaded_date`, `get_recent_prices`, `upsert_prices`, `log_run`, `save_rejected`, `save_quality`. |
| `transform/clean.py` | Converts text to numbers, standardizes timestamps to UTC, applies the cleaning rules, returns rejected rows with reasons. |
| `transform/metrics.py` | Daily return, 7/30-day moving averages, 30-day volatility, volume statistics, 30-day min/max. |
| `scripts/run_one_ticker.py` | Runs the whole path for one ticker: fetch, save raw, clean, add metrics, upsert. |
| `dags/market_data_dag.py` | Airflow DAG: reads the tickers, runs one task per ticker (one at a time to respect the rate limit), retries, logs, then checks data freshness. |
| `docker-compose.yml` | PostgreSQL for the pipeline data, a separate PostgreSQL for Airflow's own metadata, Airflow webserver and scheduler. |

## Data flow of one run (one ticker)

1. Ask the database for the newest stored date (`get_last_loaded_date`).
2. Request data from that date minus 5 days (or the full history on the first run).
3. Validate the HTTP response and the JSON, then store it untouched (`save_raw`).
4. Clean the rows. Rejected rows go to `ops.rejected_rows`, and the counts go to `ops.data_quality_results`.
5. Read the last 60 stored rows and calculate the metrics for the new rows, so rolling windows are correct.
6. Upsert the rows into `analytics.fact_daily_price` in one transaction.
7. Log the outcome in `ops.pipeline_run_log`.

## Failure handling

| Situation | What happens |
|---|---|
| Network error, timeout, HTTP 429 or 5xx | Retried inside the client with backoff, then again by Airflow (3 retries with growing waits) |
| Wrong API key or unknown symbol (HTTP 401/404) | Fails immediately with a clear message, no useless retries |
| API returns HTTP 200 with an error in the JSON | Detected and rejected |
| A row breaks a cleaning rule | Row rejected and stored with the reason, the rest of the batch continues |
| A row passes cleaning but breaks a database constraint | The whole batch is rolled back, nothing is half-written |
| The same run is repeated | The upsert updates existing rows, so no duplicates appear |

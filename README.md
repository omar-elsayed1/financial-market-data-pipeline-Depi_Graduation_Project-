# Automated Financial Market Data Pipeline

An automated ETL pipeline that collects daily stock market data from a REST API, validates and cleans it with Pandas, stores raw and transformed data separately in PostgreSQL, loads it incrementally, and runs on a schedule with Apache Airflow.

DEPI Data Engineer track, final project.

![Architecture](docs/images/architecture.png)

## 1. Problem and objective

A financial-data team needs historical and regularly updated market data from an external API. The raw API responses are inconsistent (every value is text, rows can be missing or duplicated) and must become reliable datasets for performance analysis.

**Objective:** a scheduled pipeline that retrieves data from the API, validates and transforms it, stores it in a database, and keeps the history up to date through incremental loading, without ever creating duplicates.

## 2. Features

| Requirement | Where it is implemented |
|---|---|
| Consume a financial REST API | `ingestion/provider.py` (Twelve Data `time_series` endpoint) |
| Validate HTTP responses and payloads | `ingestion/api_client.py` (status, JSON, error bodies), `ingestion/provider.py` (required fields) |
| Retry logic for failed calls | `ingestion/api_client.py` (exponential backoff, honors `Retry-After`) and Airflow task retries |
| Store raw data separately from transformed data | `raw.api_responses` vs `analytics.*` schemas |
| Clean and standardize timestamps, handle missing and duplicate records | `transform/clean.py` (UTC, rejection rules, `ops.rejected_rows`) |
| Incremental extraction | `ingestion/extract.py` and `scripts/run_one_ticker.py` (latest stored date minus a 5-day overlap) |
| PostgreSQL tables and indexes | `sql/schema.sql` |
| Pandas transformations, daily returns, moving averages, volume statistics, time-series metrics | `transform/metrics.py` |
| SQL window functions and CTEs | `sql/analytics_queries.sql` (14 queries) |
| Schedule with Airflow, log execution | `dags/market_data_dag.py`, `logs/pipeline.log`, `ops.pipeline_run_log` |
| Data-quality report | `docs/data_quality_report.md` (generated) |
| ERD, architecture diagram | `docs/erd.md`, `docs/architecture.md` |
| Time-series visualization | `scripts/plot_timeseries.py` |

## 3. How it works

```
Twelve Data API -> api_client (retry) -> provider (validate) -> save raw JSON      -> raw.api_responses
                                                             -> clean (Pandas)    -> ops.rejected_rows
                                                             -> metrics (Pandas)  -> analytics.fact_daily_price
Airflow runs this daily for every ticker and records each run in ops.pipeline_run_log.
```

1. **Extract.** For each ticker the pipeline asks the database for the newest stored date. The first run requests the full history (up to 5,000 daily rows). Later runs request only the days from that date minus 5 days (the overlap catches late corrections).
2. **Load raw.** The response is stored untouched in `raw.api_responses`, with the request parameters (never the API key) and a SHA-256 hash, so identical responses are stored once.
3. **Clean.** Text is converted to numbers, all timestamps become UTC, and rows that break a rule are rejected with a reason and stored in `ops.rejected_rows` instead of being lost.
4. **Metrics.** Daily return, 7- and 30-day moving averages, 30-day volatility, 30-day average volume and 30-day min/max close are calculated. Rolling metrics use stored history, so an incremental run gives exactly the same numbers as a full recalculation (this is tested).
5. **Load clean.** Rows are upserted (`INSERT ... ON CONFLICT DO UPDATE`) in one transaction. Running the pipeline twice changes nothing.
6. **Monitor.** Every run and every quality check is written to the `ops` tables and to `logs/pipeline.log`.

## 4. Tech stack

Python 3.11, Pandas, Requests, psycopg2, PostgreSQL 15, Apache Airflow 2.10 (LocalExecutor), Docker Compose, Matplotlib, pytest.

## 5. Project structure

```
config/             settings (environment variables), logging setup, ticker list (symbols.yaml)
dags/               market_data_dag.py: the Airflow DAG
db/                 connection.py and loaders.py: every database read/write the pipeline uses
docs/               erd.md, architecture.md, data_quality_report.md, images/
ingestion/          api_client.py (HTTP + retries), provider.py (Twelve Data specifics), extract.py (incremental logic)
scripts/            run_one_ticker.py (run the pipeline), plot_timeseries.py, generate_quality_report.py, api_probe.py, view_data.py
sql/                schema.sql and analytics_queries.sql
tests/              unit and integration tests, fixtures/ with sample API responses
transform/          clean.py (cleaning rules), metrics.py (metrics), quality.py (quality statistics)
docker-compose.yml  PostgreSQL (pipeline data), a second PostgreSQL for Airflow, Airflow webserver and scheduler
```

## 6. Getting started (Windows PowerShell)

### 6.1 Prerequisites and accounts

- **Git**, **Python 3.11**, **Docker Desktop** (with WSL 2 on Windows) and **VS Code**. **DBeaver** is optional, for browsing the database.
- A free **GitHub** account, and a free **Twelve Data** account for an API key (https://twelvedata.com/register).

### 6.2 Setup

```powershell
git clone https://github.com/omar-elsayed1/financial-market-data-pipeline-Depi_Graduation_Project-.git
cd financial-market-data-pipeline-Depi_Graduation_Project-
copy .env.example .env
```

Open `.env` and set `API_KEY=` to your Twelve Data key. Leave the `DB_*` values as they are. **Never commit `.env`**; it is git-ignored.

Start the pipeline database and create the tables:

```powershell
docker compose up -d postgres
docker cp sql\schema.sql market_data_postgres:/tmp/schema.sql
docker exec market_data_postgres psql -U market_user -d market_data -f /tmp/schema.sql
```

Create the Python environment:

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r requirements-dev.txt
```

(`requirements.txt` also lists Airflow, which runs inside Docker and does not need to be installed locally.)

### 6.3 Run the tests

```powershell
python -m pytest -q
```

Tests that need the database are skipped automatically when PostgreSQL is not running. None of the tests call the real API.

### 6.4 Run the pipeline for one ticker

```powershell
python scripts\run_one_ticker.py AAPL
python scripts\run_one_ticker.py AAPL
```

The first run loads the full history. The second run requests only the newest days and creates no duplicates. Use `--full` to reload the whole history (for example after changing a metric).

### 6.5 Run it on a schedule with Airflow

```powershell
docker compose up airflow-init
docker compose up -d
```

Open http://localhost:8080 (login `admin` / `admin`, for local use only), find `market_data_pipeline`, and click **Trigger DAG**.

The DAG runs on weekdays at 23:30 UTC. It has one task per ticker (read from `config/symbols.yaml`), runs them one at a time with a pause between calls to respect the API rate limit, retries every task 3 times with growing waits, and finishes with a data-freshness check. Stop everything with `docker compose down` (never add `-v` unless you want to delete the databases).

### 6.6 Produce the analysis outputs

```powershell
python scripts\plot_timeseries.py              # charts into docs\images\
python scripts\generate_quality_report.py      # writes docs\data_quality_report.md
```

Run the queries in `sql/analytics_queries.sql` in DBeaver, one at a time.

## 7. Data model

![ERD](docs/images/erd.png)

| Table | Purpose |
|---|---|
| `raw.api_responses` | Every API response exactly as received (JSONB), with request parameters, status and a payload hash |
| `analytics.dim_symbol` | One row per ticker |
| `analytics.fact_daily_price` | One row per ticker per trading day: prices, volume and metrics. Primary key `(symbol_id, trade_date)` |
| `ops.pipeline_run_log` | One row per task run: status, rows read and loaded, errors |
| `ops.rejected_rows` | Rows that broke a cleaning rule, with the reason and the original values |
| `ops.data_quality_results` | Recorded quality checks |

Indexes: the primary key on `(symbol_id, trade_date)` serves per-symbol and per-day lookups; `idx_fact_trade_date` serves date-range scans across symbols; `idx_raw_symbol_fetched` finds the latest raw response per symbol; a unique constraint on `(symbol, payload_hash)` prevents storing the same response twice. More detail is in [docs/erd.md](docs/erd.md).

## 8. Metrics

| Metric | Definition |
|---|---|
| `daily_return` | close today / close on the previous trading day - 1 |
| `ma_7`, `ma_30` | average of the last 7 / 30 closes |
| `volatility_30d` | standard deviation of the last 30 daily returns |
| `avg_volume_30d` | average volume over the last 30 trading days |
| `min_close_30d`, `max_close_30d` | lowest and highest close over the last 30 days |

A metric stays empty (NULL) until enough history exists. It is never filled with invented values.

## 9. Data quality

The cleaning rules, results on the stored data, and a demonstration on deliberately broken data are in [docs/data_quality_report.md](docs/data_quality_report.md). Rows rejected during real runs are kept in `ops.rejected_rows`.

## 10. Analytical SQL

`sql/analytics_queries.sql` contains 14 queries that use window functions (`LAG`, `FIRST_VALUE`, `ROW_NUMBER`, `RANK`, running `AVG`/`MAX` frames, named `WINDOW` clauses), CTEs, `DISTINCT ON` and `CORR`: latest price and daily change, SQL cross-checks of the stored metrics, total and 12-month performance ranking, monthly returns, best and worst days, volume spikes, maximum drawdown, return correlations, volatility ranking, moving-average crossovers, data completeness, and pipeline monitoring.

## 11. Design decisions

- **Raw layer is never edited.** Cleaning bugs can be fixed and the data rebuilt from the stored raw responses.
- **Idempotent by design.** The primary key plus upsert means reruns, retries and overlapping date ranges cannot create duplicates.
- **Retries only where they help.** Connection errors, timeouts, HTTP 429 and 5xx are retried. Other 4xx errors (wrong key, bad symbol) fail immediately because retrying cannot fix them.
- **Secrets stay out of code and logs.** The key is read from the environment, and the client removes it from every logged or raised error message.
- **Provider code is isolated** in `ingestion/provider.py`, so switching API provider means rewriting one file.
- **Rejected rows are stored, not dropped,** so the data-quality report can count them.
- **Plain psycopg2** in `db/` works the same locally and inside Airflow, whose containers use an older SQLAlchemy.

## 12. Limitations and future work

- The free API tier allows about 8 calls per minute and 800 per day, which limits the number of tickers per run.
- Prices returned by the API appear to be split-adjusted, so old prices are not the prices actually traded at the time.
- Date gaps are checked against a simple calendar threshold, not an exchange holiday calendar.
- The optional MongoDB extension (storing the original JSON documents next to the SQL tables) is not implemented. The raw JSON is already kept in PostgreSQL (`raw.api_responses`, JSONB).
- Ideas: more tickers and intraday data, a dashboard on top of the analytics tables, alerting on failed runs.

## 13. Team

| Role | Member | Main responsibilities |
|---|---|---|
| Ingestion | Omar Moahmed Elsayed Youssef | API client, validation, retries, incremental extraction |
| Transformation and data quality | Mohamed Hussain Fathallah El Abd | Cleaning rules, metrics, data-quality report |
| Database, SQL and analytics | Moaaz Medhat Abo Koora | Schema, loaders, ERD, analytical queries, charts |
| Orchestration and delivery (team leader) | Omar Elsayed Mokhtar Soliman | Docker, Airflow DAG, integration, README |

## 14. License

MIT, see [LICENSE](LICENSE).

## Power BI Dashboard

The project includes a Power BI dashboard for exploring financial market data in the PostgreSQL analytics schema. The report uses Power BI visuals and DAX measures. See the [dashboard documentation](reports/power_bi/README.md) or open the [Power BI dashboard file](Market%20Data%20Pipeline.pbix).

# Entity-Relationship Diagram

The database has three schemas, one per layer of the pipeline:

| Schema | Layer | Tables |
|---|---|---|
| `raw` | Data exactly as received from the API | `api_responses` |
| `analytics` | Cleaned data and metrics, used for analysis | `dim_symbol`, `fact_daily_price` |
| `ops` | Monitoring: runs, rejected rows, quality checks | `pipeline_run_log`, `rejected_rows`, `data_quality_results` |

![ERD](images/erd.png)

The same diagram in text form (GitHub renders it automatically):

```mermaid
erDiagram
    DIM_SYMBOL ||--o{ FACT_DAILY_PRICE : "symbol_id"
    API_RESPONSES ||--o{ FACT_DAILY_PRICE : "source_raw_id"
    PIPELINE_RUN_LOG ||--o{ DATA_QUALITY_RESULTS : "run_id"

    API_RESPONSES {
        bigserial id PK
        text provider
        text symbol
        text endpoint
        jsonb request_params
        int http_status
        jsonb payload
        text payload_hash
        timestamptz fetched_at
    }
    DIM_SYMBOL {
        serial symbol_id PK
        text symbol UK
        text name
        text exchange
        text currency
        timestamptz created_at
    }
    FACT_DAILY_PRICE {
        int symbol_id PK, FK
        date trade_date PK
        timestamptz ts_utc
        numeric open
        numeric high
        numeric low
        numeric close
        bigint volume
        numeric daily_return
        numeric ma_7
        numeric ma_30
        numeric volatility_30d
        numeric avg_volume_30d
        numeric min_close_30d
        numeric max_close_30d
        bigint source_raw_id FK
        timestamptz loaded_at
    }
    PIPELINE_RUN_LOG {
        bigserial run_id PK
        text dag_id
        text task_id
        text symbol
        text status
        int rows_read
        int rows_loaded
        timestamptz started_at
        timestamptz finished_at
        text error_message
    }
    DATA_QUALITY_RESULTS {
        bigserial id PK
        bigint run_id FK
        text check_name
        text symbol
        numeric metric_value
        text status
        timestamptz checked_at
    }
    REJECTED_ROWS {
        bigserial id PK
        text symbol
        date trade_date
        text reason
        jsonb row_data
        timestamptz detected_at
    }
```

(`ops.rejected_rows` has no foreign key: it keeps the original values of a row that never reached the analytics layer.)

## Keys and relationships

- `analytics.fact_daily_price` has one row per symbol per trading day. Its composite primary key `(symbol_id, trade_date)` is what makes loading idempotent: loading the same day again updates the row instead of adding a second one.
- `fact_daily_price.symbol_id` references `dim_symbol` (many days to one symbol).
- `fact_daily_price.source_raw_id` references the raw response the row came from, so every analytics row can be traced back to the original JSON.
- `data_quality_results.run_id` references `pipeline_run_log` when a check belongs to a specific run.

## Constraints (last line of defence)

The cleaning step already removes bad rows. The database also refuses them:

- `close > 0`
- `high >= low` (when both are present)
- `volume >= 0`
- `pipeline_run_log.status` must be `running`, `success` or `failed`
- `UNIQUE (symbol, payload_hash)` on `raw.api_responses`: the same response for the same symbol is stored once

## Indexes

| Index | Why |
|---|---|
| Primary key `(symbol_id, trade_date)` on `fact_daily_price` | Per-symbol and per-day lookups, window functions partitioned by symbol and ordered by date |
| `idx_fact_trade_date` on `fact_daily_price (trade_date)` | Date-range scans across all symbols |
| `idx_raw_symbol_fetched` on `api_responses (symbol, fetched_at DESC)` | Finding the latest raw response of a symbol |
| `uq_raw_symbol_payload` on `api_responses (symbol, payload_hash)` | Preventing duplicate raw responses |
| `idx_run_log_started` on `pipeline_run_log (started_at DESC)` | Showing the most recent runs |

## Design notes

- **Raw is separate from analytics.** If a cleaning rule changes, the analytics layer can be rebuilt from `raw.api_responses`.
- **Prices use `NUMERIC`**, not floating point, so stored values are exact.
- **Metric columns allow NULL.** A 30-day average does not exist for a symbol's first 29 days, and the pipeline leaves it empty instead of inventing a value.
- The schema is in [`sql/schema.sql`](../sql/schema.sql) and can be run repeatedly (`IF NOT EXISTS`).

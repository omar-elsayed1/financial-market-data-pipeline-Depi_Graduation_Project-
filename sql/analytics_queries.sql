-- sql/analytics_queries.sql
-- Analytical queries on the pipeline data (PostgreSQL).
-- Each query starts with "-- Q<number>:" and states the business question it answers.
-- Techniques used: window functions (LAG, FIRST_VALUE, ROW_NUMBER, RANK, AVG/MAX OVER
-- with frames, named WINDOW clauses), CTEs, DISTINCT ON, CORR, and aggregation.
-- Run them in DBeaver one at a time (select a query, press Ctrl+Enter).

-- Q1: What is the latest close of each stock and how did it change versus the previous day?
-- LAG gives the previous close; ROW_NUMBER picks the newest row per symbol.
WITH ranked AS (
    SELECT d.symbol, f.trade_date, f.close,
           LAG(f.close) OVER (PARTITION BY f.symbol_id ORDER BY f.trade_date) AS prev_close,
           ROW_NUMBER() OVER (PARTITION BY f.symbol_id ORDER BY f.trade_date DESC) AS rn
    FROM analytics.fact_daily_price f
    JOIN analytics.dim_symbol d USING (symbol_id)
)
SELECT symbol, trade_date, close, prev_close,
       round((close / prev_close - 1) * 100, 2) AS change_pct
FROM ranked
WHERE rn = 1
ORDER BY symbol;

-- Q2: Does the 7-day moving average stored by the pipeline match a pure-SQL calculation?
-- A window frame (6 rows before + current row) recomputes it; the gap should be ~0.
WITH w AS (
    SELECT d.symbol, f.trade_date,
           f.ma_7 AS stored_ma_7,
           AVG(f.close) OVER w7  AS sql_ma_7,
           COUNT(*)     OVER w7  AS days_in_window
    FROM analytics.fact_daily_price f
    JOIN analytics.dim_symbol d USING (symbol_id)
    WINDOW w7 AS (PARTITION BY f.symbol_id ORDER BY f.trade_date
                  ROWS BETWEEN 6 PRECEDING AND CURRENT ROW)
)
SELECT symbol,
       count(*) AS days_compared,
       round(max(abs(stored_ma_7 - sql_ma_7))::numeric, 6) AS max_difference
FROM w
WHERE days_in_window = 7 AND stored_ma_7 IS NOT NULL
GROUP BY symbol
ORDER BY symbol;

-- Q3: Does the stored daily return match a SQL calculation with LAG?
WITH r AS (
    SELECT d.symbol, f.trade_date, f.daily_return AS stored_return,
           f.close / LAG(f.close) OVER (PARTITION BY f.symbol_id ORDER BY f.trade_date) - 1 AS sql_return
    FROM analytics.fact_daily_price f
    JOIN analytics.dim_symbol d USING (symbol_id)
)
SELECT symbol,
       count(*) AS days_compared,
       round(max(abs(stored_return - sql_return))::numeric, 8) AS max_difference
FROM r
WHERE stored_return IS NOT NULL AND sql_return IS NOT NULL
GROUP BY symbol
ORDER BY symbol;

-- Q4: Which stock performed best since its first stored day? (ranking)
-- FIRST_VALUE gets the starting close; RANK orders the stocks by total return.
WITH base AS (
    SELECT d.symbol, f.trade_date, f.close,
           FIRST_VALUE(f.close) OVER (PARTITION BY f.symbol_id ORDER BY f.trade_date) AS first_close,
           ROW_NUMBER() OVER (PARTITION BY f.symbol_id ORDER BY f.trade_date DESC) AS rn
    FROM analytics.fact_daily_price f
    JOIN analytics.dim_symbol d USING (symbol_id)
)
SELECT RANK() OVER (ORDER BY close / first_close DESC) AS rank,
       symbol, trade_date AS as_of, round(first_close, 2) AS first_close,
       round(close, 2) AS latest_close,
       round((close / first_close - 1) * 100, 1) AS total_return_pct
FROM base
WHERE rn = 1
ORDER BY rank;

-- Q5: Which stock had the best last-12-months return? (252 trading days back)
WITH base AS (
    SELECT d.symbol, f.trade_date, f.close,
           LAG(f.close, 252) OVER (PARTITION BY f.symbol_id ORDER BY f.trade_date) AS close_1y_ago,
           ROW_NUMBER() OVER (PARTITION BY f.symbol_id ORDER BY f.trade_date DESC) AS rn
    FROM analytics.fact_daily_price f
    JOIN analytics.dim_symbol d USING (symbol_id)
)
SELECT RANK() OVER (ORDER BY close / close_1y_ago DESC) AS rank,
       symbol, trade_date AS as_of, round(close_1y_ago, 2) AS close_1y_ago, round(close, 2) AS latest_close,
       round((close / close_1y_ago - 1) * 100, 1) AS return_12m_pct
FROM base
WHERE rn = 1 AND close_1y_ago IS NOT NULL
ORDER BY rank;

-- Q6: What were the monthly returns of each stock (last 36 months)?
-- CTE 1 takes each month's last close (DISTINCT ON), CTE 2 compares it with the previous month (LAG).
-- Note: the current, unfinished month uses the latest available close.
WITH month_end AS (
    SELECT DISTINCT ON (f.symbol_id, date_trunc('month', f.trade_date))
           d.symbol, date_trunc('month', f.trade_date)::date AS month, f.close AS month_end_close
    FROM analytics.fact_daily_price f
    JOIN analytics.dim_symbol d USING (symbol_id)
    ORDER BY f.symbol_id, date_trunc('month', f.trade_date), f.trade_date DESC
),
monthly AS (
    SELECT symbol, month, month_end_close,
           LAG(month_end_close) OVER (PARTITION BY symbol ORDER BY month) AS prev_month_close
    FROM month_end
),
ranked AS (
    SELECT symbol, month, month_end_close, prev_month_close,
           ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY month DESC) AS month_rank
    FROM monthly
    WHERE prev_month_close IS NOT NULL
)
SELECT symbol, month, round(month_end_close, 2) AS month_end_close,
       round((month_end_close / prev_month_close - 1) * 100, 2) AS monthly_return_pct
FROM ranked
WHERE month_rank <= 36
ORDER BY month DESC, symbol;

-- Q7: What were the 5 best and 5 worst days of each stock?
-- Two ROW_NUMBER rankings over the same partition, one ascending and one descending.
WITH ranked AS (
    SELECT d.symbol, f.trade_date, f.daily_return,
           ROW_NUMBER() OVER (PARTITION BY f.symbol_id ORDER BY f.daily_return DESC) AS best_rank,
           ROW_NUMBER() OVER (PARTITION BY f.symbol_id ORDER BY f.daily_return ASC)  AS worst_rank
    FROM analytics.fact_daily_price f
    JOIN analytics.dim_symbol d USING (symbol_id)
    WHERE f.daily_return IS NOT NULL
)
SELECT symbol, trade_date, round(daily_return * 100, 2) AS return_pct,
       CASE WHEN best_rank <= 5 THEN 'best' ELSE 'worst' END AS kind
FROM ranked
WHERE best_rank <= 5 OR worst_rank <= 5
ORDER BY symbol, kind, return_pct DESC;

-- Q8: On which days did trading volume spike to more than twice its previous 30-day average?
-- The frame ends at 1 PRECEDING so a day is not compared with itself.
WITH v AS (
    SELECT d.symbol, f.trade_date, f.volume,
           AVG(f.volume) OVER w30 AS prev_30d_avg_volume,
           COUNT(f.volume) OVER w30 AS days_in_window
    FROM analytics.fact_daily_price f
    JOIN analytics.dim_symbol d USING (symbol_id)
    WINDOW w30 AS (PARTITION BY f.symbol_id ORDER BY f.trade_date
                   ROWS BETWEEN 30 PRECEDING AND 1 PRECEDING)
)
SELECT symbol, trade_date, volume, round(prev_30d_avg_volume) AS prev_30d_avg_volume,
       round(volume / prev_30d_avg_volume, 2) AS times_average
FROM v
WHERE days_in_window = 30 AND volume > 2 * prev_30d_avg_volume
ORDER BY trade_date DESC, symbol
LIMIT 25;

-- Q9: What was the maximum drawdown (worst fall from a previous peak) of each stock?
-- MAX() OVER with a running frame tracks the peak so far; drawdown = close / peak - 1.
WITH peak AS (
    SELECT d.symbol, f.trade_date, f.close,
           MAX(f.close) OVER (PARTITION BY f.symbol_id ORDER BY f.trade_date) AS running_peak
    FROM analytics.fact_daily_price f
    JOIN analytics.dim_symbol d USING (symbol_id)
),
dd AS (
    SELECT symbol, trade_date, close, running_peak,
           close / running_peak - 1 AS drawdown,
           ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY close / running_peak ASC) AS rn
    FROM peak
)
SELECT symbol, trade_date AS trough_date, round(running_peak, 2) AS peak_before,
       round(close, 2) AS trough_close, round(drawdown * 100, 2) AS max_drawdown_pct
FROM dd
WHERE rn = 1
ORDER BY max_drawdown_pct;

-- Q10: How correlated are the daily returns of each pair of stocks?
-- A self-join on the date pairs every two symbols; CORR computes the correlation.
WITH r AS (
    SELECT d.symbol, f.trade_date, f.daily_return
    FROM analytics.fact_daily_price f
    JOIN analytics.dim_symbol d USING (symbol_id)
    WHERE f.daily_return IS NOT NULL
)
SELECT a.symbol AS symbol_a, b.symbol AS symbol_b, count(*) AS common_days,
       round(corr(a.daily_return, b.daily_return)::numeric, 3) AS correlation
FROM r a
JOIN r b ON a.trade_date = b.trade_date AND a.symbol < b.symbol
GROUP BY a.symbol, b.symbol
ORDER BY correlation DESC;

-- Q11: Which stock is the most volatile right now? (30-day volatility, annualised)
-- Annualised = daily standard deviation x square root of 252 trading days.
WITH latest AS (
    SELECT d.symbol, f.trade_date, f.volatility_30d,
           ROW_NUMBER() OVER (PARTITION BY f.symbol_id ORDER BY f.trade_date DESC) AS rn
    FROM analytics.fact_daily_price f
    JOIN analytics.dim_symbol d USING (symbol_id)
    WHERE f.volatility_30d IS NOT NULL
)
SELECT RANK() OVER (ORDER BY volatility_30d DESC) AS rank, symbol, trade_date AS as_of,
       round(volatility_30d * 100, 2) AS daily_volatility_pct,
       round((volatility_30d * sqrt(252) * 100)::numeric, 1) AS annualised_volatility_pct
FROM latest
WHERE rn = 1
ORDER BY rank;

-- Q12: When did the 7-day average cross the 30-day average? (trend-change signals)
-- LAG on a named window compares today's relationship with yesterday's.
WITH x AS (
    SELECT d.symbol, f.trade_date, f.close, f.ma_7, f.ma_30,
           LAG(f.ma_7)  OVER w AS prev_ma_7,
           LAG(f.ma_30) OVER w AS prev_ma_30
    FROM analytics.fact_daily_price f
    JOIN analytics.dim_symbol d USING (symbol_id)
    WHERE f.ma_30 IS NOT NULL
    WINDOW w AS (PARTITION BY f.symbol_id ORDER BY f.trade_date)
)
SELECT symbol, trade_date, round(close, 2) AS close,
       CASE WHEN ma_7 > ma_30 THEN 'bullish crossover (7d above 30d)'
            ELSE 'bearish crossover (7d below 30d)' END AS signal
FROM x
WHERE prev_ma_7 IS NOT NULL
  AND ((ma_7 > ma_30 AND prev_ma_7 <= prev_ma_30) OR (ma_7 < ma_30 AND prev_ma_7 >= prev_ma_30))
ORDER BY trade_date DESC, symbol
LIMIT 20;

-- Q13: How complete is the history of each stock? (rows per year)
-- A full trading year has about 252 rows.
SELECT d.symbol, extract(year FROM f.trade_date)::int AS year, count(*) AS trading_days,
       min(f.trade_date) AS first_day, max(f.trade_date) AS last_day
FROM analytics.fact_daily_price f
JOIN analytics.dim_symbol d USING (symbol_id)
GROUP BY d.symbol, extract(year FROM f.trade_date)
ORDER BY d.symbol, year DESC;

-- Q14: How did the pipeline runs go? (monitoring, uses the ops tables)
SELECT started_at::date AS run_date, status, count(*) AS task_runs,
       sum(rows_loaded) AS rows_loaded
FROM ops.pipeline_run_log
GROUP BY started_at::date, status
ORDER BY run_date DESC, status;

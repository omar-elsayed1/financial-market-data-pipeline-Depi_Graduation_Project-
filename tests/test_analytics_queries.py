"""Runs every query in sql/analytics_queries.sql against sample data.

The sample data (three fake symbols) is loaded through the real pipeline code and
removed afterwards. Skipped automatically when Postgres is not running.
"""

from __future__ import annotations

import re
import sys
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd
import psycopg2
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))

import run_one_ticker as runner  # noqa: E402
from db.connection import get_connection, transaction  # noqa: E402

SYMBOLS = ["ZZQ1", "ZZQ2", "ZZQ3"]
QUERY_FILE = ROOT / "sql" / "analytics_queries.sql"
SCHEMA_FILE = ROOT / "sql" / "schema.sql"


def _database_available() -> bool:
    try:
        get_connection().close()
        return True
    except (psycopg2.OperationalError, KeyError):
        return False


pytestmark = pytest.mark.skipif(not _database_available(), reason="Postgres is not running")


def load_queries() -> dict[str, str]:
    """Split the SQL file into {"Q1": sql, ...}."""
    text = QUERY_FILE.read_text(encoding="utf-8")
    chunks = [c.strip() for c in re.split(r";\s*\n", text) if re.search(r"\b(SELECT|WITH)\b", c)]
    return {re.search(r"-- (Q\d+):", c).group(1): c for c in chunks}


def random_walk_fetch(seed: int, days: int = 1100):
    rng = np.random.default_rng(seed)
    dates = pd.bdate_range("2025-01-02", periods=days)
    close = 100 * np.exp(np.cumsum(rng.normal(0.0004, 0.015, days)))
    volume = rng.lognormal(15, 0.3, days).astype(int)
    volume[[100, 200, 300]] *= 6  # a few spikes for the volume query

    def fetch(symbol, start_date=None):
        values = [{"datetime": d.strftime("%Y-%m-%d"), "open": f"{c * 0.99:.4f}", "high": f"{c * 1.02:.4f}",
                   "low": f"{c * 0.98:.4f}", "close": f"{c:.4f}", "volume": str(v)}
                  for d, c, v in zip(dates, close, volume)][::-1]
        return {"symbol": symbol, "request_params": {"symbol": symbol}, "http_status": 200,
                "fetched_at": datetime.now(timezone.utc).isoformat(),
                "payload": {"meta": {"symbol": symbol}, "values": values, "status": "ok"}}

    return fetch


@pytest.fixture(scope="module")
def sample_data():
    with transaction() as conn, conn.cursor() as cur:
        cur.execute(SCHEMA_FILE.read_text(encoding="utf-8"))
    for i, symbol in enumerate(SYMBOLS):
        runner.run_ticker(symbol, fetch=random_walk_fetch(i + 1))
    yield
    with transaction() as conn, conn.cursor() as cur:
        for table, column in [("analytics.fact_daily_price", None), ("analytics.dim_symbol", "symbol"),
                              ("raw.api_responses", "symbol"), ("ops.rejected_rows", "symbol"),
                              ("ops.data_quality_results", "symbol")]:
            if column is None:
                cur.execute("DELETE FROM analytics.fact_daily_price WHERE symbol_id IN "
                            "(SELECT symbol_id FROM analytics.dim_symbol WHERE symbol = ANY(%s))", (SYMBOLS,))
            else:
                cur.execute(f"DELETE FROM {table} WHERE {column} = ANY(%s)", (SYMBOLS,))


def run(query_id: str) -> list[tuple]:
    with transaction() as conn, conn.cursor() as cur:
        cur.execute(load_queries()[query_id])
        return cur.fetchall()


def test_file_contains_all_14_queries():
    assert list(load_queries()) == [f"Q{i}" for i in range(1, 15)]


@pytest.mark.parametrize("query_id", [f"Q{i}" for i in range(1, 15)])
def test_query_runs_without_error(sample_data, query_id):
    rows = run(query_id)
    if query_id != "Q14":  # Q14 reads the DAG run log, which is empty in this test
        assert len(rows) > 0


def test_sql_moving_average_and_return_match_the_pipeline(sample_data):
    for query_id in ("Q2", "Q3"):
        for symbol, days, max_difference in run(query_id):
            if symbol in SYMBOLS:
                assert days > 300 and float(max_difference) < 1e-5


def test_latest_row_per_symbol_and_ranking_cover_every_symbol(sample_data):
    assert {r[0] for r in run("Q1")} >= set(SYMBOLS)
    ranks = [r[0] for r in run("Q4")]
    assert ranks == sorted(ranks) and ranks[0] == 1


def test_q6_returns_up_to_36_monthly_returns_per_symbol(sample_data):
    rows = [row for row in run("Q6") if row[0] in SYMBOLS]
    counts = {symbol: sum(row[0] == symbol for row in rows) for symbol in SYMBOLS}
    assert counts == {symbol: 36 for symbol in SYMBOLS}


def test_best_and_worst_days_are_five_each_per_symbol(sample_data):
    rows = [r for r in run("Q7") if r[0] in SYMBOLS]
    for symbol in SYMBOLS:
        kinds = [r[3] for r in rows if r[0] == symbol]
        assert kinds.count("best") == 5 and kinds.count("worst") == 5


def test_drawdown_is_negative_and_correlations_are_valid(sample_data):
    assert all(float(r[4]) <= 0 for r in run("Q9"))
    assert all(-1 <= float(r[3]) <= 1 for r in run("Q10"))

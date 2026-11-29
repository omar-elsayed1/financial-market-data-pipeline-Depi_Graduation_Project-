"""Smoke tests for scripts/plot_timeseries.py (needs Postgres; skipped otherwise)."""

from __future__ import annotations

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

import plot_timeseries as plotter  # noqa: E402
import run_one_ticker as runner  # noqa: E402
from db.connection import get_connection, transaction  # noqa: E402

SYMBOLS = ["ZZP1", "ZZP2"]
SCHEMA_FILE = ROOT / "sql" / "schema.sql"


def _database_available() -> bool:
    try:
        get_connection().close()
        return True
    except (psycopg2.OperationalError, KeyError):
        return False


pytestmark = pytest.mark.skipif(not _database_available(), reason="Postgres is not running")


def walk(seed):
    rng = np.random.default_rng(seed)
    dates = pd.bdate_range("2025-06-02", periods=150)
    close = 50 * np.exp(np.cumsum(rng.normal(0, 0.01, 150)))

    def fetch(symbol, start_date=None):
        values = [{"datetime": d.strftime("%Y-%m-%d"), "open": f"{c:.3f}", "high": f"{c * 1.01:.3f}",
                   "low": f"{c * 0.99:.3f}", "close": f"{c:.3f}", "volume": "1000"} for d, c in zip(dates, close)][::-1]
        return {"symbol": symbol, "request_params": {}, "http_status": 200,
                "fetched_at": datetime.now(timezone.utc).isoformat(),
                "payload": {"meta": {}, "values": values, "status": "ok"}}
    return fetch


@pytest.fixture(scope="module")
def loaded():
    with transaction() as conn, conn.cursor() as cur:
        cur.execute(SCHEMA_FILE.read_text(encoding="utf-8"))
    for i, symbol in enumerate(SYMBOLS):
        runner.run_ticker(symbol, fetch=walk(i + 10))
    yield
    with transaction() as conn, conn.cursor() as cur:
        cur.execute("DELETE FROM analytics.fact_daily_price WHERE symbol_id IN "
                    "(SELECT symbol_id FROM analytics.dim_symbol WHERE symbol = ANY(%s))", (SYMBOLS,))
        for table in ("analytics.dim_symbol", "raw.api_responses", "ops.rejected_rows", "ops.data_quality_results"):
            cur.execute(f"DELETE FROM {table} WHERE symbol = ANY(%s)", (SYMBOLS,))


def test_load_prices_returns_only_the_requested_symbols_and_days(loaded):
    df = plotter.load_prices(SYMBOLS, days=100)
    assert set(df["symbol"]) == set(SYMBOLS)
    assert (df.groupby("symbol").size() == 100).all()
    assert df["close"].dtype.kind == "f" and df["trade_date"].dtype.kind == "M"


def test_charts_are_created_as_image_files(loaded, tmp_path):
    paths = plotter.make_charts(SYMBOLS, days=120, out_dir=tmp_path)
    names = {p.name for p in paths}
    assert names == {"ZZP1_price_ma.png", "ZZP2_price_ma.png", "returns_comparison.png", "volatility_30d.png"}
    assert all(p.exists() and p.stat().st_size > 5000 for p in paths)


def test_a_single_symbol_skips_the_comparison_chart(loaded, tmp_path):
    names = {p.name for p in plotter.make_charts(["ZZP1"], days=120, out_dir=tmp_path)}
    assert "returns_comparison.png" not in names


def test_no_data_gives_a_clear_message(tmp_path):
    with pytest.raises(SystemExit, match="No data found"):
        plotter.make_charts(["NOSUCHSYMBOL"], out_dir=tmp_path)

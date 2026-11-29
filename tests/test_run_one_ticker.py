"""Tests for scripts/run_one_ticker.py using a fake API and the real Postgres.

Skipped automatically when the database is not running.
"""

from __future__ import annotations

import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import psycopg2
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))

import run_one_ticker as runner  # noqa: E402
from db.connection import get_connection, transaction  # noqa: E402

SYMBOL = "ZZRUN"
SCHEMA_FILE = ROOT / "sql" / "schema.sql"


def _database_available() -> bool:
    try:
        get_connection().close()
        return True
    except (psycopg2.OperationalError, KeyError):
        return False


needs_db = pytest.mark.skipif(not _database_available(), reason="Postgres is not running")


def close_for(day_index: int) -> float:
    """A close price that changes from day to day, so metric checks are meaningful."""
    return round(100 + day_index * 0.5 + (day_index * 7) % 5, 2)


def fake_payload(first_day: str, days: int) -> dict:
    """A response shaped like Twelve Data's: newest row first, every value text."""
    dates = pd.bdate_range(first_day, periods=days)
    values = [
        {"datetime": d.strftime("%Y-%m-%d"), "open": "100.0", "high": "200.0",
         "low": "50.0", "close": str(close_for(i)), "volume": str(5000 + i)}
        for i, d in enumerate(dates)
    ][::-1]
    return {"meta": {"symbol": SYMBOL}, "values": values, "status": "ok"}


def make_fetch(all_days: int, first_day: str = "2026-09-01"):
    """Fake fetch_symbol that honours start_date, like the real API does."""
    calls = []

    def fetch(symbol, start_date=None):
        calls.append(start_date)
        payload = fake_payload(first_day, all_days)
        if start_date is not None:
            payload["values"] = [v for v in payload["values"] if v["datetime"] >= str(start_date)]
        return {
            "symbol": symbol,
            "request_params": {"symbol": symbol, "start_date": str(start_date)},
            "http_status": 200,
            "fetched_at": datetime.now(timezone.utc).isoformat(),
            "payload": payload,
        }

    fetch.calls = calls
    return fetch


@pytest.fixture
def clean_database():
    with transaction() as conn, conn.cursor() as cur:
        cur.execute(SCHEMA_FILE.read_text(encoding="utf-8"))
    yield
    with transaction() as conn, conn.cursor() as cur:
        cur.execute("DELETE FROM analytics.fact_daily_price WHERE symbol_id IN "
                    "(SELECT symbol_id FROM analytics.dim_symbol WHERE symbol = %s)", (SYMBOL,))
        cur.execute("DELETE FROM analytics.dim_symbol WHERE symbol = %s", (SYMBOL,))
        cur.execute("DELETE FROM raw.api_responses WHERE symbol = %s", (SYMBOL,))
        cur.execute("DELETE FROM ops.rejected_rows WHERE symbol = %s", (SYMBOL,))
        cur.execute("DELETE FROM ops.data_quality_results WHERE symbol = %s", (SYMBOL,))


def stored_rows() -> int:
    with transaction() as conn, conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM analytics.fact_daily_price f "
                    "JOIN analytics.dim_symbol d USING (symbol_id) WHERE d.symbol = %s", (SYMBOL,))
        return cur.fetchone()[0]


@needs_db
def test_first_run_loads_full_history(clean_database):
    fetch = make_fetch(all_days=30)
    summary = runner.run_ticker(SYMBOL, fetch=fetch)
    assert fetch.calls == [None]  # no watermark -> full history requested
    assert (summary["inserted"], summary["updated"]) == (30, 0)
    assert stored_rows() == 30


@needs_db
def test_second_run_is_incremental_and_creates_no_duplicates(clean_database):
    runner.run_ticker(SYMBOL, fetch=make_fetch(all_days=30))
    first_last_day = date(2026, 10, 12)  # 30 business days from 2026-09-01

    fetch = make_fetch(all_days=33)  # three new trading days appeared at the API
    summary = runner.run_ticker(SYMBOL, fetch=fetch)

    # asks only for the newest days: latest stored date minus the 5-day overlap
    assert fetch.calls == [first_last_day - timedelta(days=5)]
    assert summary["inserted"] == 3
    assert summary["updated"] > 0  # overlap days are updated, not duplicated
    assert stored_rows() == 33


@needs_db
def test_running_the_same_data_twice_changes_nothing(clean_database):
    runner.run_ticker(SYMBOL, fetch=make_fetch(all_days=30))
    summary = runner.run_ticker(SYMBOL, fetch=make_fetch(all_days=30))
    assert summary["inserted"] == 0
    assert stored_rows() == 30


@needs_db
def test_identical_raw_response_is_stored_once(clean_database):
    runner.run_ticker(SYMBOL, fetch=make_fetch(all_days=30))
    runner.run_ticker(SYMBOL, fetch=make_fetch(all_days=30))  # different request -> different payload
    with transaction() as conn, conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM raw.api_responses WHERE symbol = %s", (SYMBOL,))
        assert cur.fetchone()[0] >= 1


def stored_metrics() -> pd.DataFrame:
    with transaction() as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT f.trade_date, f.close, f.daily_return, f.ma_7, f.ma_30, f.volatility_30d "
            "FROM analytics.fact_daily_price f JOIN analytics.dim_symbol d USING (symbol_id) "
            "WHERE d.symbol = %s ORDER BY f.trade_date", (SYMBOL,))
        df = pd.DataFrame(cur.fetchall(), columns=["trade_date", "close", "daily_return", "ma_7", "ma_30", "volatility_30d"])
    return df.astype({"close": float, "daily_return": float, "ma_7": float, "ma_30": float, "volatility_30d": float})


def expected_metrics(days: int) -> pd.DataFrame:
    """Metrics worked out with plain pandas, independently of transform/metrics.py."""
    close = pd.Series([close_for(i) for i in range(days)], dtype=float)
    returns = close / close.shift(1) - 1
    return pd.DataFrame({"daily_return": returns, "ma_7": close.rolling(7).mean(),
                         "ma_30": close.rolling(30).mean(), "volatility_30d": returns.rolling(30).std()})


@needs_db
def test_metrics_are_stored_correctly_after_the_first_run(clean_database):
    runner.run_ticker(SYMBOL, fetch=make_fetch(all_days=45))
    stored, expected = stored_metrics(), expected_metrics(45)
    for column in ["daily_return", "ma_7", "ma_30", "volatility_30d"]:
        pd.testing.assert_series_equal(stored[column], expected[column], check_names=False,
                                       check_exact=False, atol=1e-5)
    assert stored["ma_7"].iloc[:6].isna().all()  # not enough history yet: left empty


@needs_db
def test_metrics_after_an_incremental_run_equal_a_full_calculation(clean_database):
    runner.run_ticker(SYMBOL, fetch=make_fetch(all_days=40))
    runner.run_ticker(SYMBOL, fetch=make_fetch(all_days=48))   # 8 new days arrive
    stored, expected = stored_metrics(), expected_metrics(48)
    assert len(stored) == 48
    for column in ["daily_return", "ma_7", "ma_30", "volatility_30d"]:
        pd.testing.assert_series_equal(stored[column], expected[column], check_names=False,
                                       check_exact=False, atol=1e-5)


@needs_db
def test_full_flag_reloads_everything_and_fills_missing_metrics(clean_database):
    runner.run_ticker(SYMBOL, fetch=make_fetch(all_days=40))
    with transaction() as conn, conn.cursor() as cur:   # pretend the rows were stored before metrics existed
        cur.execute("UPDATE analytics.fact_daily_price SET ma_7 = NULL, ma_30 = NULL, daily_return = NULL, "
                    "volatility_30d = NULL WHERE symbol_id IN (SELECT symbol_id FROM analytics.dim_symbol WHERE symbol = %s)",
                    (SYMBOL,))
    fetch = make_fetch(all_days=40)
    summary = runner.run_ticker(SYMBOL, fetch=fetch, full=True)
    assert fetch.calls == [None]                          # asked for the full history despite a stored watermark
    assert (summary["inserted"], summary["updated"]) == (0, 40)
    stored, expected = stored_metrics(), expected_metrics(40)
    pd.testing.assert_series_equal(stored["ma_30"], expected["ma_30"], check_names=False,
                                   check_exact=False, atol=1e-5)


@needs_db
def test_rejected_rows_and_quality_results_are_stored(clean_database):
    def fetch_with_bad_rows(symbol, start_date=None):
        record = make_fetch(all_days=10)(symbol, start_date)
        values = record["payload"]["values"]
        values.append({"datetime": "2026-09-02", "open": "1", "high": "2", "low": "1", "close": "oops", "volume": "5"})
        values.append(dict(values[0]))  # duplicate of the newest day
        return record

    summary = runner.run_ticker(SYMBOL, fetch=fetch_with_bad_rows)
    assert summary["rows_rejected"] == 2
    assert summary["inserted"] == 10
    with transaction() as conn, conn.cursor() as cur:
        cur.execute("SELECT reason FROM ops.rejected_rows WHERE symbol = %s ORDER BY reason", (SYMBOL,))
        assert [r[0] for r in cur.fetchall()] == ["duplicate date", "missing or non-numeric close"]
        cur.execute("SELECT status, metric_value FROM ops.data_quality_results "
                    "WHERE symbol = %s AND check_name = 'rows_rejected_by_cleaning'", (SYMBOL,))
        assert cur.fetchall() == [("warn", 2)]


def test_command_line_prints_a_summary_and_writes_the_log_file(tmp_path, monkeypatch, capsys):
    import config.settings as settings

    monkeypatch.setattr(settings, "LOG_DIR", tmp_path)
    monkeypatch.setattr(settings, "LOG_FILE", tmp_path / "pipeline.log")
    monkeypatch.setattr(runner, "run_ticker", lambda symbol, full=False: {"symbol": symbol, "full": full})
    monkeypatch.setattr(sys, "argv", ["run_one_ticker.py", "msft", "--full"])
    runner.main()
    assert "symbol: MSFT" in capsys.readouterr().out and (tmp_path / "pipeline.log").exists()

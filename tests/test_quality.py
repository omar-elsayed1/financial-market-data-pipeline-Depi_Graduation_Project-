"""Tests for transform/quality.py and scripts/generate_quality_report.py."""

from __future__ import annotations

import sys
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import psycopg2
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))

import run_one_ticker as runner  # noqa: E402
from db.connection import get_connection, transaction  # noqa: E402
from transform.clean import ALL_REASONS  # noqa: E402
from transform.quality import build_report, collect_stats, demo_stats, dirty_sample_values  # noqa: E402

SYMBOL = "ZZQUAL"
SCHEMA_FILE = ROOT / "sql" / "schema.sql"


def _database_available() -> bool:
    try:
        get_connection().close()
        return True
    except (psycopg2.OperationalError, KeyError):
        return False


needs_db = pytest.mark.skipif(not _database_available(), reason="Postgres is not running")


def test_dirty_sample_triggers_every_cleaning_rule():
    demo = demo_stats()
    by_reason = demo["stats"]["rejected_by_reason"]
    assert all(by_reason[reason] >= 1 for reason in ALL_REASONS), by_reason
    assert demo["rows_in"] == demo["stats"]["rows_clean"] + demo["stats"]["rows_rejected"]
    assert demo["stats"]["missing_volume"] == 1 and len(dirty_sample_values()) == 18


def test_report_with_no_data_still_builds():
    empty = {"generated_at": "now", "symbols": [], "duplicate_keys": 0, "gap_count": 0, "gaps": [],
             "outlier_count": 0, "outliers": [], "rejected": [], "runs": [], "checks": []}
    report = build_report(empty, demo_stats())
    assert "No data is stored yet" in report and "## 4. Demonstration" in report


def fetch_with_problems(symbol, start_date=None):
    dates = pd.bdate_range("2026-01-05", periods=20)
    values = [{"datetime": d.strftime("%Y-%m-%d"), "open": "10", "high": "12", "low": "9",
               "close": str(10 + i * 0.1), "volume": "1000"} for i, d in enumerate(dates)][::-1]
    values.append({"datetime": "2026-02-02", "open": "10", "high": "12", "low": "9", "close": "oops", "volume": "1"})
    values.append(dict(values[0]))
    return {"symbol": symbol, "request_params": {}, "http_status": 200,
            "fetched_at": datetime.now(timezone.utc).isoformat(),
            "payload": {"meta": {}, "values": values, "status": "ok"}}


@pytest.fixture
def loaded_symbol():
    with transaction() as conn, conn.cursor() as cur:
        cur.execute(SCHEMA_FILE.read_text(encoding="utf-8"))
    runner.run_ticker(SYMBOL, fetch=fetch_with_problems)
    yield
    with transaction() as conn, conn.cursor() as cur:
        cur.execute("DELETE FROM analytics.fact_daily_price WHERE symbol_id IN "
                    "(SELECT symbol_id FROM analytics.dim_symbol WHERE symbol = %s)", (SYMBOL,))
        for table in ("analytics.dim_symbol", "raw.api_responses", "ops.rejected_rows", "ops.data_quality_results"):
            cur.execute(f"DELETE FROM {table} WHERE symbol = %s", (SYMBOL,))


@needs_db
def test_stats_reflect_the_stored_data(loaded_symbol):
    stats = collect_stats()
    mine = next(s for s in stats["symbols"] if s["symbol"] == SYMBOL)
    assert mine["rows"] == 20 and mine["null_volume"] == 0
    assert stats["duplicate_keys"] == 0
    reasons = {(r[0], r[1]): r[2] for r in stats["rejected"]}
    assert reasons[(SYMBOL, "missing or non-numeric close")] == 1
    assert reasons[(SYMBOL, "duplicate date")] == 1


@needs_db
def test_report_contains_the_real_numbers(loaded_symbol):
    report = build_report(collect_stats(), demo_stats())
    for heading in ["# Data-Quality Report", "## 2. Cleaning rules", "## 3. Results on the stored data",
                    "### Rejected rows", "## 4. Demonstration", "## 5. Findings and limitations"]:
        assert heading in report
    assert SYMBOL in report and "missing or non-numeric close" in report


@needs_db
def test_generator_script_writes_the_file(loaded_symbol, tmp_path, monkeypatch):
    import generate_quality_report as generator

    monkeypatch.setattr(generator, "OUTPUT", tmp_path / "docs" / "data_quality_report.md")
    generator.main()
    assert (tmp_path / "docs" / "data_quality_report.md").read_text(encoding="utf-8").startswith("# Data-Quality Report")

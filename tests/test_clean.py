"""Tests for transform/clean.py. No database needed."""

from __future__ import annotations

import pandas as pd

from transform.clean import (
    CLEAN_COLUMNS, REASON_DUPLICATE_DATE, REASON_HIGH_BELOW_LOW, REASON_INVALID_DATE,
    REASON_MISSING_CLOSE, REASON_NEGATIVE_VOLUME, REASON_NONPOSITIVE_CLOSE, parse_and_clean,
)


def row(date="2026-10-23", open_="10", high="12", low="9", close="11", volume="100"):
    return {"datetime": date, "open": open_, "high": high, "low": low, "close": close, "volume": volume}


def test_text_values_become_numbers_and_timestamps_are_utc():
    result = parse_and_clean("AAPL", [row()])
    df = result.clean
    assert list(df.columns) == CLEAN_COLUMNS
    assert df.loc[0, "close"] == 11.0 and df.loc[0, "volume"] == 100
    assert str(df["ts_utc"].dt.tz) == "UTC"
    assert df.loc[0, "trade_date"] == pd.Timestamp("2026-10-23")
    assert df.loc[0, "symbol"] == "AAPL"
    assert result.rejected == [] and result.stats["rows_clean"] == 1


def test_each_rule_rejects_with_the_right_reason():
    values = [
        row(date="not a date"),
        row(date="2026-10-21", close="oops"),
        row(date="2026-10-20", close="0"),
        row(date="2026-10-19", high="8", low="9"),
        row(date="2026-10-16", volume="-5"),
        row(date="2026-10-15"),
    ]
    result = parse_and_clean("AAPL", values)
    reasons = {r["reason"] for r in result.rejected}
    assert reasons == {REASON_INVALID_DATE, REASON_MISSING_CLOSE, REASON_NONPOSITIVE_CLOSE,
                       REASON_HIGH_BELOW_LOW, REASON_NEGATIVE_VOLUME}
    assert len(result.clean) == 1 and result.stats["rows_rejected"] == 5
    for rejected in result.rejected:
        assert rejected["row"] in values  # the original values are kept for ops.rejected_rows


def test_duplicate_dates_keep_the_first_row_only():
    result = parse_and_clean("AAPL", [row(close="11"), row(close="99"), row(date="2026-10-22")])
    assert len(result.clean) == 2
    assert result.clean.loc[result.clean["trade_date"] == pd.Timestamp("2026-10-23"), "close"].item() == 11.0
    assert [r["reason"] for r in result.rejected] == [REASON_DUPLICATE_DATE]


def test_a_bad_row_does_not_cause_its_valid_twin_to_be_called_a_duplicate():
    result = parse_and_clean("AAPL", [row(close="oops"), row(close="11")])
    assert len(result.clean) == 1
    assert [r["reason"] for r in result.rejected] == [REASON_MISSING_CLOSE]


def test_missing_open_high_low_volume_are_kept_empty_and_counted():
    result = parse_and_clean("AAPL", [row(open_=None, volume=None), row(date="2026-10-22", high="", low="")])
    assert len(result.clean) == 2
    assert result.clean["volume"].isna().sum() == 1
    assert result.stats["missing_volume"] == 1
    assert result.stats["missing_open_high_low"] == 2


def test_non_numeric_values_are_counted_per_column():
    result = parse_and_clean("AAPL", [row(open_="abc"), row(date="2026-10-22", volume="x")])
    assert result.stats["non_numeric_values"]["open"] == 1
    assert result.stats["non_numeric_values"]["volume"] == 1


def test_output_is_sorted_oldest_first_and_input_order_does_not_matter():
    result = parse_and_clean("AAPL", [row(date="2026-10-23"), row(date="2026-10-21"), row(date="2026-10-22")])
    assert result.clean["trade_date"].is_monotonic_increasing


def test_empty_input_and_missing_columns_are_handled():
    assert parse_and_clean("AAPL", []).clean.empty
    result = parse_and_clean("AAPL", [{"datetime": "2026-10-23", "close": "5"}])
    assert len(result.clean) == 1 and result.stats["missing_volume"] == 1


def test_stats_add_up():
    values = [row(), row(), row(date="2026-10-22", close="x")]
    stats = parse_and_clean("AAPL", values).stats
    assert stats["rows_in"] == stats["rows_clean"] + stats["rows_rejected"] == 3
    assert sum(stats["rejected_by_reason"].values()) == stats["rows_rejected"]

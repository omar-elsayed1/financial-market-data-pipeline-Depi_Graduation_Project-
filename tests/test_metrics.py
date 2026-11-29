"""Tests for transform/metrics.py. No database needed."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from transform.metrics import METRIC_COLUMNS, add_metrics


def make_prices(closes, symbol="AAPL", start="2026-01-05", volumes=None) -> pd.DataFrame:
    dates = pd.bdate_range(start, periods=len(closes))
    return pd.DataFrame({
        "symbol": symbol,
        "trade_date": dates,
        "ts_utc": pd.to_datetime(dates, utc=True),
        "open": closes, "high": [c + 1 for c in closes], "low": [c - 1 for c in closes],
        "close": closes,
        "volume": volumes if volumes is not None else [1000 + i for i in range(len(closes))],
    })


def test_returns_and_moving_averages_match_hand_calculation():
    out = add_metrics(make_prices(list(range(1, 41))))  # closes 1..40
    assert np.isnan(out.loc[0, "daily_return"])
    assert out.loc[1, "daily_return"] == pytest.approx(1.0)        # 2/1 - 1
    assert out.loc[2, "daily_return"] == pytest.approx(0.5)        # 3/2 - 1
    assert out["ma_7"].iloc[:6].isna().all()
    assert out.loc[6, "ma_7"] == pytest.approx(4.0)                # mean(1..7)
    assert out["ma_30"].iloc[:29].isna().all()
    assert out.loc[29, "ma_30"] == pytest.approx(15.5)             # mean(1..30)
    assert out.loc[39, "ma_30"] == pytest.approx(25.5)             # mean(11..40)


def test_volatility_volume_and_min_max_windows():
    closes = list(range(1, 41))
    volumes = [100 * (i + 1) for i in range(40)]
    out = add_metrics(make_prices(closes, volumes=volumes))
    returns = pd.Series(closes, dtype=float).pct_change()
    assert out["volatility_30d"].iloc[:30].isna().all()            # needs 30 returns = 31 rows
    assert out.loc[30, "volatility_30d"] == pytest.approx(returns.iloc[1:31].std())
    assert out["avg_volume_30d"].iloc[:29].isna().all()
    assert out.loc[29, "avg_volume_30d"] == pytest.approx(np.mean(volumes[:30]))
    assert out.loc[39, "min_close_30d"] == 11
    assert out.loc[39, "max_close_30d"] == 40


def test_not_enough_history_stays_empty_instead_of_being_filled():
    out = add_metrics(make_prices([10.0, 11.0, 12.0]))
    assert out[["ma_7", "ma_30", "volatility_30d", "avg_volume_30d"]].isna().all().all()


def test_incremental_result_equals_full_history_result():
    closes = [100 + (i * 7) % 13 + i * 0.3 for i in range(80)]
    full = add_metrics(make_prices(closes))

    history = make_prices(closes).iloc[:60]                        # already stored
    new_rows = make_prices(closes).iloc[55:]                       # 5 overlap days + 20 new
    incremental = add_metrics(new_rows, history)

    expected = full[full["trade_date"].isin(incremental["trade_date"])].reset_index(drop=True)
    pd.testing.assert_frame_equal(
        incremental[METRIC_COLUMNS].reset_index(drop=True),
        expected[METRIC_COLUMNS],
        check_exact=False, rtol=1e-9,
    )
    assert len(incremental) == 25


def test_symbols_do_not_leak_into_each_other():
    a = make_prices(list(range(1, 41)), symbol="AAA")
    b = make_prices([1000 + i for i in range(40)], symbol="BBB")
    out = add_metrics(pd.concat([a, b], ignore_index=True))
    first_b = out[out["symbol"] == "BBB"].iloc[0]
    assert np.isnan(first_b["daily_return"])                       # not computed against AAA's last close
    assert out[out["symbol"] == "AAA"]["ma_30"].iloc[29] == pytest.approx(15.5)
    assert out[out["symbol"] == "BBB"]["ma_30"].iloc[29] == pytest.approx(1014.5)


def test_new_row_replaces_stored_row_for_the_same_day():
    history = make_prices([10.0] * 10)
    new_rows = make_prices([10.0] * 10).iloc[[9]].copy()
    new_rows["close"] = 20.0                                       # corrected value
    out = add_metrics(new_rows, history)
    assert len(out) == 1
    assert out.loc[0, "close"] == 20.0
    assert out.loc[0, "daily_return"] == pytest.approx(1.0)        # 20 / 10 - 1


def test_inputs_are_not_modified_and_only_new_rows_are_returned():
    new_rows = make_prices([1.0, 2.0, 3.0])
    history = make_prices([5.0, 6.0], start="2025-12-29")
    before_new, before_history = new_rows.copy(), history.copy()
    out = add_metrics(new_rows, history)
    pd.testing.assert_frame_equal(new_rows, before_new)
    pd.testing.assert_frame_equal(history, before_history)
    assert len(out) == 3
    assert out["trade_date"].is_monotonic_increasing


def test_empty_input_and_missing_history_are_handled():
    assert add_metrics(make_prices([1.0]).iloc[0:0]).empty
    assert len(add_metrics(make_prices([1.0, 2.0]), None)) == 2
    assert len(add_metrics(make_prices([1.0, 2.0]), make_prices([1.0]).iloc[0:0])) == 2

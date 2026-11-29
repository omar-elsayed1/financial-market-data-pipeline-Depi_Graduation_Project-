"""Metrics for daily prices: returns, moving averages, volatility, volume statistics.

Definitions (from the team guide, section 6.3):
  daily_return    = close today / close previous trading day - 1
  ma_7, ma_30     = average of the last 7 / 30 closes
  volatility_30d  = standard deviation of the last 30 daily returns
  avg_volume_30d  = average volume over the last 30 trading days
  min_close_30d / max_close_30d = lowest / highest close over the last 30 days
A metric is left empty (NULL) until enough history exists. It is never filled in.
"""

from __future__ import annotations

import pandas as pd

SHORT_WINDOW = 7
LONG_WINDOW = 30
KEY = ["symbol", "trade_date"]
METRIC_COLUMNS = [
    "daily_return", "ma_7", "ma_30", "volatility_30d",
    "avg_volume_30d", "min_close_30d", "max_close_30d",
]


def add_metrics(new_df: pd.DataFrame, history_df: pd.DataFrame | None = None) -> pd.DataFrame:
    """Calculate the metrics for new rows, using stored history for the rolling windows.

    Rolling metrics need earlier days. When only a few new days arrive (an
    incremental run), the earlier days come from ``history_df``. Pass at least
    60 stored rows so the 30-day windows are complete even after the overlap.

    Args:
        new_df: Clean rows with symbol, trade_date, close and volume
            (plus ts_utc, open, high, low, which are passed through).
        history_df: Previously stored rows for the same symbols, or None
            on the first run. If a day appears in both, the new row wins.

    Returns:
        Only the rows of ``new_df`` (one per symbol and day), sorted by
        symbol and date, with the metric columns added. Inputs are not modified.
    """
    if new_df.empty:
        return new_df.copy()

    base_columns = [c for c in new_df.columns if c not in METRIC_COLUMNS]
    frames = [new_df[base_columns]]
    if history_df is not None and not history_df.empty:
        frames.insert(0, history_df.reindex(columns=base_columns))

    combined = pd.concat(frames, ignore_index=True)
    combined["trade_date"] = pd.to_datetime(combined["trade_date"])
    combined["close"] = pd.to_numeric(combined["close"])
    combined = (
        combined.drop_duplicates(subset=KEY, keep="last")  # new rows replace stored ones
        .sort_values(KEY)
        .reset_index(drop=True)
    )
    volume = pd.to_numeric(combined["volume"], errors="coerce").astype("float64")

    by_symbol = combined.groupby("symbol", sort=False)
    combined["daily_return"] = combined["close"] / by_symbol["close"].shift(1) - 1

    def rolling(column: pd.Series, window: int, how: str) -> pd.Series:
        grouped = column.groupby(combined["symbol"], sort=False)
        result = getattr(grouped.rolling(window), how)()
        return result.reset_index(level=0, drop=True)

    combined["ma_7"] = rolling(combined["close"], SHORT_WINDOW, "mean")
    combined["ma_30"] = rolling(combined["close"], LONG_WINDOW, "mean")
    combined["volatility_30d"] = rolling(combined["daily_return"], LONG_WINDOW, "std")
    combined["avg_volume_30d"] = rolling(volume, LONG_WINDOW, "mean")
    combined["min_close_30d"] = rolling(combined["close"], LONG_WINDOW, "min")
    combined["max_close_30d"] = rolling(combined["close"], LONG_WINDOW, "max")

    new_keys = new_df[KEY].copy()
    new_keys["trade_date"] = pd.to_datetime(new_keys["trade_date"])
    new_keys = new_keys.drop_duplicates()
    result = combined.merge(new_keys, on=KEY, how="inner")
    return result[[*base_columns, *METRIC_COLUMNS]].reset_index(drop=True)

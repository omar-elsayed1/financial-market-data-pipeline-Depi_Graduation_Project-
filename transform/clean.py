"""Cleaning rules for raw API rows (the Transformation step).

The API returns every value as text. ``parse_and_clean`` converts the rows to
proper types and applies the rules below. Rows that break a rule are never
silently lost: they are returned with the reason, so the pipeline can store
them in ``ops.rejected_rows`` and the data-quality report can count them.

Rules, applied in this order (a row gets the FIRST reason that matches):
  1. invalid date                 -> the datetime cannot be parsed
  2. missing/non-numeric close    -> the close price is empty or not a number
  3. close is zero or negative    -> prices must be positive
  4. high is below low            -> impossible price range
  5. negative volume              -> volume cannot be below zero
  6. duplicate date               -> only the first row for a day is kept
Not rejected, but counted in the statistics: a missing open, high, low or
volume. Those stay empty (NULL). Values are never invented or forward-filled.

Timestamps: every datetime is converted to UTC (``ts_utc``). ``trade_date`` is
the calendar date of that UTC timestamp.
"""

from __future__ import annotations

import warnings
from dataclasses import dataclass
from typing import Any

import pandas as pd

PRICE_COLUMNS = ["open", "high", "low", "close", "volume"]
CLEAN_COLUMNS = ["symbol", "trade_date", "ts_utc", *PRICE_COLUMNS]

REASON_INVALID_DATE = "invalid date"
REASON_MISSING_CLOSE = "missing or non-numeric close"
REASON_NONPOSITIVE_CLOSE = "close is zero or negative"
REASON_HIGH_BELOW_LOW = "high is below low"
REASON_NEGATIVE_VOLUME = "negative volume"
REASON_DUPLICATE_DATE = "duplicate date"
ALL_REASONS = [
    REASON_INVALID_DATE, REASON_MISSING_CLOSE, REASON_NONPOSITIVE_CLOSE,
    REASON_HIGH_BELOW_LOW, REASON_NEGATIVE_VOLUME, REASON_DUPLICATE_DATE,
]


@dataclass
class CleanResult:
    """Output of ``parse_and_clean``.

    Attributes:
        clean: Rows that passed every rule, in the shared contract format.
        rejected: One dict per rejected row: trade_date, reason, row (original values).
        stats: Counts for the quality report.
    """

    clean: pd.DataFrame
    rejected: list[dict[str, Any]]
    stats: dict[str, Any]


def _empty_result(rows_in: int = 0) -> CleanResult:
    stats = {
        "rows_in": rows_in, "rows_clean": 0, "rows_rejected": 0,
        "rejected_by_reason": {reason: 0 for reason in ALL_REASONS},
        "non_numeric_values": {col: 0 for col in PRICE_COLUMNS},
        "missing_open_high_low": 0, "missing_volume": 0,
    }
    return CleanResult(pd.DataFrame(columns=CLEAN_COLUMNS), [], stats)


def parse_and_clean(symbol: str, values: list[dict[str, Any]]) -> CleanResult:
    """Convert raw API rows to clean, typed rows and report what was rejected.

    Args:
        symbol: Market symbol, added as a column.
        values: The ``values`` list from the API response (all values are text).

    Returns:
        A CleanResult with the clean DataFrame, the rejected rows and statistics.
    """
    if not values:
        return _empty_result()

    df = pd.DataFrame(values)
    for col in ["datetime", *PRICE_COLUMNS]:
        if col not in df.columns:
            df[col] = None

    with warnings.catch_warnings():  # mixed/odd date formats are handled row by row, no need to warn
        warnings.simplefilter("ignore", UserWarning)
        ts_utc = pd.to_datetime(df["datetime"], errors="coerce", utc=True)
    trade_date = ts_utc.dt.tz_convert(None).dt.normalize()

    numbers: dict[str, pd.Series] = {}
    non_numeric: dict[str, int] = {}
    for col in PRICE_COLUMNS:
        converted = pd.to_numeric(df[col], errors="coerce")
        non_numeric[col] = int((df[col].notna() & converted.isna()).sum())
        numbers[col] = converted

    reason = pd.Series([None] * len(df), index=df.index, dtype=object)

    def mark(mask: pd.Series, text: str) -> None:
        reason[mask & reason.isna()] = text

    mark(ts_utc.isna(), REASON_INVALID_DATE)
    mark(numbers["close"].isna(), REASON_MISSING_CLOSE)
    mark(numbers["close"] <= 0, REASON_NONPOSITIVE_CLOSE)
    mark(numbers["high"].notna() & numbers["low"].notna() & (numbers["high"] < numbers["low"]),
         REASON_HIGH_BELOW_LOW)
    mark(numbers["volume"] < 0, REASON_NEGATIVE_VOLUME)

    still_ok = reason.isna()
    # Only rows that are still valid can be duplicates of each other (a rejected row must not
    # make its valid twin look like a duplicate), so blank out the dates of rejected rows first.
    duplicate = trade_date.where(still_ok).duplicated(keep="first") & still_ok
    mark(duplicate, REASON_DUPLICATE_DATE)

    keep = reason.isna()
    rejected = [
        {
            "trade_date": None if pd.isna(trade_date[i]) else trade_date[i].date(),
            "reason": reason[i],
            "row": values[i],
        }
        for i in df.index[~keep]
    ]

    clean = pd.DataFrame({
        "symbol": symbol,
        "trade_date": trade_date[keep],
        "ts_utc": ts_utc[keep],
        **{col: numbers[col][keep] for col in PRICE_COLUMNS},
    })
    clean["volume"] = clean["volume"].round().astype("Int64")
    clean = clean[CLEAN_COLUMNS].sort_values("trade_date").reset_index(drop=True)

    by_reason = {r: int((reason == r).sum()) for r in ALL_REASONS}
    stats = {
        "rows_in": len(df),
        "rows_clean": len(clean),
        "rows_rejected": len(rejected),
        "rejected_by_reason": by_reason,
        "non_numeric_values": non_numeric,
        "missing_open_high_low": int(clean[["open", "high", "low"]].isna().any(axis=1).sum()),
        "missing_volume": int(clean["volume"].isna().sum()),
    }
    return CleanResult(clean, rejected, stats)

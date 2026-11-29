"""End-to-end run for ONE ticker: fetch -> save raw -> clean -> add metrics -> upsert.

Run from the project folder (Docker Postgres must be running):
    python scripts/run_one_ticker.py AAPL           # incremental (default)
    python scripts/run_one_ticker.py AAPL --full    # reload the full history

Run it twice. The first run loads the full history. The second run only asks
the API for the newest days (latest stored date minus a few days of overlap)
and creates no duplicates. That is incremental loading.

Rows that break a cleaning rule are stored in ops.rejected_rows, and the
cleaning statistics are stored in ops.data_quality_results.
"""

from __future__ import annotations

import argparse
import logging
import sys
from collections.abc import Callable
from datetime import timedelta
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # so "db", "ingestion", "transform" import

from config.settings import configure_logging  # noqa: E402
from db.loaders import (  # noqa: E402
    get_last_loaded_date, get_recent_prices, save_quality, save_raw, save_rejected, upsert_prices,
)
from ingestion.extract import LOOKBACK_DAYS  # noqa: E402
from ingestion.provider import fetch_symbol  # noqa: E402
from transform.clean import parse_and_clean  # noqa: E402
from transform.metrics import add_metrics  # noqa: E402

LOGGER = logging.getLogger("run_one_ticker")

HISTORY_ROWS = 60  # stored days needed for the 30-day windows plus the overlap days


def run_ticker(
    symbol: str,
    fetch: Callable[..., dict[str, Any]] = fetch_symbol,
    full: bool = False,
) -> dict[str, Any]:
    """Run the pipeline once for one symbol.

    Args:
        symbol: Market symbol, e.g. "AAPL".
        fetch: Function that fetches the symbol (replaceable in tests).
        full: Ignore the stored latest date and reload the full history
            (use once to fill metrics for rows stored earlier).

    Returns:
        Summary with the start date used, raw row id and row counts.
    """
    last_loaded = get_last_loaded_date(symbol)
    start_date = last_loaded - timedelta(days=LOOKBACK_DAYS) if last_loaded and not full else None
    LOGGER.info("%s: last loaded date=%s, requesting from=%s", symbol, last_loaded, start_date or "full history")

    record = fetch(symbol, start_date)
    raw_id = save_raw(record)

    cleaned = parse_and_clean(symbol, record["payload"]["values"])
    for rejected in cleaned.rejected:
        save_rejected(symbol, rejected["trade_date"], rejected["reason"], rejected["row"])
    n_rejected = cleaned.stats["rows_rejected"]
    if n_rejected:
        LOGGER.warning("%s: %s rows rejected: %s", symbol, n_rejected, cleaned.stats["rejected_by_reason"])
    save_quality("rows_rejected_by_cleaning", "pass" if n_rejected == 0 else "warn", n_rejected, symbol)
    save_quality("rows_missing_volume", "pass" if cleaned.stats["missing_volume"] == 0 else "warn",
                 cleaned.stats["missing_volume"], symbol)

    df = add_metrics(cleaned.clean, get_recent_prices(symbol, HISTORY_ROWS))
    inserted, updated = upsert_prices(df, source_raw_id=raw_id)

    summary = {
        "symbol": symbol,
        "requested_from": str(start_date) if start_date else "full history",
        "rows_from_api": len(record["payload"]["values"]),
        "rows_rejected": n_rejected,
        "raw_id": raw_id,
        "inserted": inserted,
        "updated": updated,
        "latest_date": str(get_last_loaded_date(symbol)),
    }
    LOGGER.info("%s: %s", symbol, summary)
    return summary


def main() -> None:
    """Command-line entry point."""
    parser = argparse.ArgumentParser(description="Run the pipeline once for one ticker.")
    parser.add_argument("symbol", nargs="?", default="AAPL", help="ticker symbol (default AAPL)")
    parser.add_argument("--full", action="store_true",
                        help="reload the full history instead of only the newest days")
    args = parser.parse_args()
    configure_logging()  # console + logs/pipeline.log
    summary = run_ticker(args.symbol.upper(), full=args.full)
    print("\nDone:")
    for key, value in summary.items():
        print(f"  {key}: {value}")


if __name__ == "__main__":
    main()

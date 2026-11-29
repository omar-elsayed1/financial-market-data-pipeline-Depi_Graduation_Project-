"""Create the time-series charts from the data stored in the database.

Run from the project folder (Docker Postgres must be running, data loaded):
    python scripts/plot_timeseries.py                     # all stored symbols, last 750 trading days
    python scripts/plot_timeseries.py --symbols AAPL MSFT --days 500

Charts are saved in docs/images/ :
    <SYMBOL>_price_ma.png     close price with 7- and 30-day moving averages, plus volume
    returns_comparison.png    all symbols rebased to 100 at the first common day
    volatility_30d.png        30-day volatility of daily returns
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

import matplotlib

matplotlib.use("Agg")  # draw to files, no window needed
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from db.connection import transaction  # noqa: E402

DEFAULT_OUTPUT = Path(__file__).resolve().parents[1] / "docs" / "images"
COLUMNS = ["symbol", "trade_date", "close", "volume", "ma_7", "ma_30", "volatility_30d"]


def load_prices(symbols: list[str] | None = None, days: int = 750) -> pd.DataFrame:
    """Read the stored prices and metrics (last ``days`` trading days per symbol).

    Args:
        symbols: Symbols to load, or None for all stored symbols.
        days: How many trading days per symbol to keep.

    Returns:
        DataFrame with symbol, trade_date, close, volume, ma_7, ma_30, volatility_30d.
    """
    with transaction() as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT symbol, trade_date, close, volume, ma_7, ma_30, volatility_30d FROM (
                SELECT d.symbol, f.trade_date, f.close, f.volume, f.ma_7, f.ma_30, f.volatility_30d,
                       ROW_NUMBER() OVER (PARTITION BY f.symbol_id ORDER BY f.trade_date DESC) AS rn
                FROM analytics.fact_daily_price f
                JOIN analytics.dim_symbol d USING (symbol_id)
                WHERE %s::text[] IS NULL OR d.symbol = ANY(%s)
            ) x WHERE rn <= %s ORDER BY symbol, trade_date
            """,
            (symbols, symbols, days),
        )
        df = pd.DataFrame(cur.fetchall(), columns=COLUMNS)
    df["trade_date"] = pd.to_datetime(df["trade_date"])
    for col in COLUMNS[2:]:
        df[col] = pd.to_numeric(df[col])
    return df


def plot_price_with_averages(df: pd.DataFrame, symbol: str, out_dir: Path) -> Path:
    """Close price with 7- and 30-day moving averages (top) and volume (bottom)."""
    data = df[df["symbol"] == symbol]
    fig, (top, bottom) = plt.subplots(2, 1, figsize=(11, 7), sharex=True, gridspec_kw={"height_ratios": [3, 1]})
    top.plot(data["trade_date"], data["close"], label="Close", linewidth=1.2)
    top.plot(data["trade_date"], data["ma_7"], label="7-day average", linewidth=1)
    top.plot(data["trade_date"], data["ma_30"], label="30-day average", linewidth=1)
    top.set_title(f"{symbol}: daily close with moving averages")
    top.set_ylabel("Price")
    top.legend()
    top.grid(alpha=0.3)
    bottom.bar(data["trade_date"], data["volume"], width=1.0)
    bottom.set_ylabel("Volume")
    bottom.grid(alpha=0.3)
    fig.tight_layout()
    path = out_dir / f"{symbol}_price_ma.png"
    fig.savefig(path, dpi=120)
    plt.close(fig)
    return path


def plot_returns_comparison(df: pd.DataFrame, out_dir: Path) -> Path:
    """All symbols rebased to 100 on the first day they all have data."""
    wide = df.pivot(index="trade_date", columns="symbol", values="close").dropna()
    rebased = wide / wide.iloc[0] * 100
    fig, ax = plt.subplots(figsize=(11, 6))
    for symbol in rebased.columns:
        ax.plot(rebased.index, rebased[symbol], label=symbol, linewidth=1.2)
    ax.axhline(100, color="grey", linewidth=0.8, linestyle="--")
    ax.set_title("Performance comparison (rebased to 100 at the start)")
    ax.set_ylabel("Value of 100 invested")
    ax.legend()
    ax.grid(alpha=0.3)
    fig.tight_layout()
    path = out_dir / "returns_comparison.png"
    fig.savefig(path, dpi=120)
    plt.close(fig)
    return path


def plot_volatility(df: pd.DataFrame, out_dir: Path) -> Path:
    """30-day volatility of daily returns for every symbol."""
    fig, ax = plt.subplots(figsize=(11, 6))
    for symbol, data in df.groupby("symbol"):
        ax.plot(data["trade_date"], data["volatility_30d"] * 100, label=symbol, linewidth=1.2)
    ax.set_title("30-day volatility (standard deviation of daily returns)")
    ax.set_ylabel("Percent per day")
    ax.legend()
    ax.grid(alpha=0.3)
    fig.tight_layout()
    path = out_dir / "volatility_30d.png"
    fig.savefig(path, dpi=120)
    plt.close(fig)
    return path


def make_charts(symbols: list[str] | None = None, days: int = 750, out_dir: Path = DEFAULT_OUTPUT) -> list[Path]:
    """Create all charts and return the file paths.

    Raises:
        SystemExit: If no data is stored.
    """
    df = load_prices(symbols, days)
    if df.empty:
        raise SystemExit("No data found. Run the pipeline first (python scripts/run_one_ticker.py AAPL).")
    out_dir.mkdir(parents=True, exist_ok=True)
    paths = [plot_price_with_averages(df, symbol, out_dir) for symbol in sorted(df["symbol"].unique())]
    if df["symbol"].nunique() > 1:
        paths.append(plot_returns_comparison(df, out_dir))
    paths.append(plot_volatility(df, out_dir))
    return paths


def main() -> None:
    """Command-line entry point."""
    parser = argparse.ArgumentParser(description="Create time-series charts from the database.")
    parser.add_argument("--symbols", nargs="*", help="symbols to plot (default: all stored)")
    parser.add_argument("--days", type=int, default=750, help="trading days per symbol (default 750)")
    args = parser.parse_args()
    symbols = [s.upper() for s in args.symbols] if args.symbols else None
    for path in make_charts(symbols, args.days):
        print("Saved", path)


if __name__ == "__main__":
    main()

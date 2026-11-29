"""Data-quality statistics and the data-quality report.

``collect_stats`` measures the data stored in the database (row counts, empty
values, gaps in dates, extreme returns, rejected rows, pipeline runs).
``dirty_sample_values`` is a small deliberately broken dataset that is run
through the cleaning rules, to show before/after counts even when the real data
happens to be clean. ``build_report`` turns both into a markdown document.

Generate the report with:  python scripts/generate_quality_report.py
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from db.connection import transaction
from transform.clean import ALL_REASONS, parse_and_clean

GAP_DAYS_LIMIT = 5        # days between two consecutive rows above which a gap is reported
OUTLIER_RETURN = 0.20     # a one-day move above 20% is reported as unusual


def dirty_sample_values() -> list[dict[str, Any]]:
    """A small dataset with one example of every problem the cleaning rules handle."""
    def row(date, open_="100", high="102", low="98", close="101", volume="5000"):
        return {"datetime": date, "open": open_, "high": high, "low": low, "close": close, "volume": volume}

    return [
        row("2026-01-05"), row("2026-01-06"), row("2026-01-07"), row("2026-01-08"),
        row("2026-01-09"), row("2026-01-12"), row("2026-01-13"), row("2026-01-14"),
        row("2026-01-14"),                                   # exact duplicate of the row above
        row("2026-01-15"), row("2026-01-15", close="150"),   # same day twice, different values
        row("2026-01-16", close="N/A"),                      # close is not a number
        row("2026-01-19", close="1,234.5"),                  # number written with a thousands comma
        row("2026-01-20", close="0"),                        # price of zero
        row("2026-01-21", high="90", low="95"),              # high below low
        row("2026-01-22", volume="-100"),                    # negative volume
        row("2026-13-45"),                                   # impossible date
        row("2026-01-23", open_=None, volume=None),          # missing open and volume (kept, left empty)
    ]


def _one(cur, sql: str, params: tuple = ()) -> Any:
    cur.execute(sql, params)
    return cur.fetchone()[0]


def collect_stats() -> dict[str, Any]:
    """Measure the data currently stored in the database.

    Returns:
        Dict with per-symbol summaries, date gaps, unusual returns, rejected
        rows, pipeline runs and quality-check results.
    """
    base = ("FROM analytics.fact_daily_price f "
            "JOIN analytics.dim_symbol d USING (symbol_id)")
    with transaction() as conn, conn.cursor() as cur:
        cur.execute(
            f"""
            SELECT d.symbol, count(*), min(f.trade_date), max(f.trade_date),
                   count(*) FILTER (WHERE f.open IS NULL),
                   count(*) FILTER (WHERE f.high IS NULL),
                   count(*) FILTER (WHERE f.low IS NULL),
                   count(*) FILTER (WHERE f.volume IS NULL)
            {base} GROUP BY d.symbol ORDER BY d.symbol
            """
        )
        symbols = [
            {"symbol": r[0], "rows": r[1], "first_date": r[2], "last_date": r[3],
             "null_open": r[4], "null_high": r[5], "null_low": r[6], "null_volume": r[7]}
            for r in cur.fetchall()
        ]
        duplicate_keys = _one(
            cur, "SELECT count(*) FROM (SELECT symbol_id, trade_date FROM analytics.fact_daily_price "
                 "GROUP BY symbol_id, trade_date HAVING count(*) > 1) x")

        gap_sql = f"""
            SELECT symbol, prev_date, trade_date, trade_date - prev_date AS gap_days FROM (
                SELECT d.symbol, f.trade_date,
                       LAG(f.trade_date) OVER (PARTITION BY f.symbol_id ORDER BY f.trade_date) AS prev_date
                {base}
            ) g WHERE trade_date - prev_date > %s
        """
        gap_count = _one(cur, f"SELECT count(*) FROM ({gap_sql}) c", (GAP_DAYS_LIMIT,))
        cur.execute(gap_sql + " ORDER BY gap_days DESC, symbol LIMIT 10", (GAP_DAYS_LIMIT,))
        gaps = cur.fetchall()

        outlier_where = "WHERE abs(f.daily_return) > %s"
        outlier_count = _one(cur, f"SELECT count(*) {base} {outlier_where}", (OUTLIER_RETURN,))
        cur.execute(f"SELECT d.symbol, f.trade_date, f.daily_return {base} {outlier_where} "
                    "ORDER BY abs(f.daily_return) DESC LIMIT 10", (OUTLIER_RETURN,))
        outliers = cur.fetchall()

        cur.execute("SELECT symbol, reason, count(*) FROM ops.rejected_rows "
                    "GROUP BY symbol, reason ORDER BY count(*) DESC, symbol")
        rejected = cur.fetchall()
        cur.execute("SELECT status, count(*), coalesce(sum(rows_loaded), 0) FROM ops.pipeline_run_log "
                    "GROUP BY status ORDER BY status")
        runs = cur.fetchall()
        cur.execute("SELECT check_name, status, count(*) FROM ops.data_quality_results "
                    "GROUP BY check_name, status ORDER BY check_name, status")
        checks = cur.fetchall()

    return {
        "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
        "symbols": symbols, "duplicate_keys": duplicate_keys,
        "gap_count": gap_count, "gaps": gaps,
        "outlier_count": outlier_count, "outliers": outliers,
        "rejected": rejected, "runs": runs, "checks": checks,
    }


def demo_stats() -> dict[str, Any]:
    """Run the deliberately dirty sample through the cleaning rules."""
    values = dirty_sample_values()
    result = parse_and_clean("DEMO", values)
    return {"rows_in": len(values), "stats": result.stats}


def _table(headers: list[str], rows: list[list[Any]]) -> str:
    lines = ["| " + " | ".join(headers) + " |", "|" + "|".join("---" for _ in headers) + "|"]
    lines += ["| " + " | ".join(str(c) for c in row) + " |" for row in rows]
    return "\n".join(lines)


def build_report(stats: dict[str, Any], demo: dict[str, Any]) -> str:
    """Build the data-quality report as markdown.

    Args:
        stats: Output of ``collect_stats``.
        demo: Output of ``demo_stats``.

    Returns:
        The report text.
    """
    total_rows = sum(s["rows"] for s in stats["symbols"])
    total_rejected = sum(r[2] for r in stats["rejected"])
    out: list[str] = []
    out.append("# Data-Quality Report\n")
    out.append(f"Generated: {stats['generated_at']}  \n"
               "Generated by `python scripts/generate_quality_report.py` from the database and the cleaning rules.\n")

    out.append("## 1. Purpose\n")
    out.append("The API returns every value as text and can contain missing, duplicated or impossible values. "
               "This report states the rules used to clean the data, shows how the stored data measures up, "
               "and proves the rules work on a deliberately broken sample.\n")

    out.append("## 2. Cleaning rules\n")
    out.append("Implemented in `transform/clean.py`. A row receives the **first** reason that matches. "
               "Rejected rows are not lost: they are stored with the reason in `ops.rejected_rows`.\n")
    out.append(_table(["#", "Rule", "Action"], [
        [1, "Date cannot be parsed", "Reject"],
        [2, "Close is missing or not a number", "Reject"],
        [3, "Close is zero or negative", "Reject"],
        [4, "High is below low", "Reject"],
        [5, "Volume is negative", "Reject"],
        [6, "Same date appears more than once", "Keep the first row, reject the rest"],
        [7, "Open, high, low or volume is missing", "Keep the row, leave the value empty (NULL), count it"],
    ]))
    out.append("\nOther handling: all text is converted to numbers; every timestamp is converted to UTC; "
               "values are never invented or forward-filled; rolling metrics stay empty until enough history exists.\n")

    out.append("## 3. Results on the stored data\n")
    if not stats["symbols"]:
        out.append("_No data is stored yet. Run the pipeline, then generate this report again._\n")
    else:
        out.append(f"**{len(stats['symbols'])} symbols, {total_rows:,} rows.** "
                   f"Duplicate (symbol, date) keys: **{stats['duplicate_keys']}** "
                   "(the primary key makes duplicates impossible).\n")
        out.append(_table(
            ["Symbol", "Rows", "First date", "Last date", "Empty open", "Empty high", "Empty low", "Empty volume"],
            [[s["symbol"], f"{s['rows']:,}", s["first_date"], s["last_date"], s["null_open"],
              s["null_high"], s["null_low"], s["null_volume"]] for s in stats["symbols"]]))
        out.append(f"\n**Gaps in dates.** {stats['gap_count']} gaps longer than {GAP_DAYS_LIMIT} days between "
                   "consecutive rows. Weekends and public holidays are normal; longer gaps need a look.\n")
        if stats["gaps"]:
            out.append(_table(["Symbol", "From", "To", "Days"], [list(g) for g in stats["gaps"]]))
            out.append("")
        out.append(f"**Unusual moves.** {stats['outlier_count']} days with a one-day move above "
                   f"{OUTLIER_RETURN:.0%}. These are reported, not removed, because real markets do move this much "
                   "(earnings, splits that the API did not adjust).\n")
        if stats["outliers"]:
            out.append(_table(["Symbol", "Date", "Daily return"],
                              [[o[0], o[1], f"{float(o[2]):+.1%}"] for o in stats["outliers"]]))
            out.append("")

    out.append("### Rejected rows\n")
    if stats["rejected"]:
        out.append(f"{total_rejected} rows were rejected by the cleaning rules during pipeline runs.\n")
        out.append(_table(["Symbol", "Reason", "Rows"], [list(r) for r in stats["rejected"]]))
    else:
        out.append("No real rows were rejected: the API data passed every rule. "
                   "Section 4 shows the rules working on a deliberately broken sample.")
    out.append("")

    if stats["runs"] or stats["checks"]:
        out.append("### Pipeline runs and recorded checks\n")
        if stats["runs"]:
            out.append(_table(["Run status", "Task runs", "Rows loaded"], [list(r) for r in stats["runs"]]))
            out.append("")
        if stats["checks"]:
            out.append(_table(["Check", "Result", "Times recorded"], [list(c) for c in stats["checks"]]))
            out.append("")

    out.append("## 4. Demonstration on deliberately broken data\n")
    s = demo["stats"]
    out.append(f"A sample of **{demo['rows_in']} rows** containing one example of every problem was run through "
               f"the same cleaning code: **{s['rows_clean']} rows kept, {s['rows_rejected']} rejected**.\n")
    out.append(_table(["Reason", "Rows rejected"], [[r, s["rejected_by_reason"][r]] for r in ALL_REASONS]))
    out.append(f"\nKept but incomplete: {s['missing_open_high_low']} row(s) with an empty open/high/low, "
               f"{s['missing_volume']} row(s) with an empty volume. "
               f"Values that could not be converted to numbers: {sum(s['non_numeric_values'].values())}.\n")

    out.append("## 5. Findings and limitations\n")
    out.append("- Prices returned by the API appear to be split-adjusted (for example, AAPL's 2006 close is about $3), "
               "so old prices are not the prices actually traded at the time.\n"
               "- The rules catch impossible values, not values that are wrong but plausible.\n"
               "- Gaps are reported against a simple calendar threshold. The pipeline does not use an exchange holiday calendar.\n"
               "- The free API tier limits how many calls can be made per minute and per day, which limits "
               "the number of tickers per run.\n")
    return "\n".join(out) + "\n"

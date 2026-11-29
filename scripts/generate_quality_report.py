"""Generate docs/data_quality_report.md from the database and the cleaning rules.

Run from the project folder (Docker Postgres must be running, data loaded):
    python scripts/generate_quality_report.py
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from transform.quality import build_report, collect_stats, demo_stats  # noqa: E402

OUTPUT = Path(__file__).resolve().parents[1] / "docs" / "data_quality_report.md"


def main() -> None:
    """Measure the stored data and write the report."""
    report = build_report(collect_stats(), demo_stats())
    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    OUTPUT.write_text(report, encoding="utf-8")
    print(f"Wrote {OUTPUT} ({len(report.splitlines())} lines)")


if __name__ == "__main__":
    main()

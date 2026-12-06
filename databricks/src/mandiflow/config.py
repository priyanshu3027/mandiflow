"""Job parameters."""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from datetime import date


@dataclass(frozen=True)
class Settings:
    arrival_date: date
    landing_root: str  # e.g. abfss://landing@<account>.dfs.core.windows.net/mandi_prices
    # ID of the Data Factory pipeline run whose pages are to be loaded.
    landing_run: str
    catalog: str = "mandiflow"
    # Share of a day's rows that may fail validation before the run is stopped.
    max_reject_ratio: float = 0.2
    # Share of a day's rows that may be an exact repeat of another row before the run is stopped.
    max_duplicate_ratio: float = 0.02
    run_id: str = "manual"

    @property
    def landing_path(self) -> str:
        """Folder the ingestion run wrote this day's pages to."""
        root = self.landing_root.rstrip("/")
        return f"{root}/arrival_date={self.arrival_date.isoformat()}/run_id={self.landing_run}"


def parse_args(argv: list[str] | None = None) -> Settings:
    parser = argparse.ArgumentParser(description="MandiFlow layer job")
    parser.add_argument("--arrival-date", required=True, type=date.fromisoformat, help="Day to process, YYYY-MM-DD")
    parser.add_argument("--landing-root", required=True)
    parser.add_argument("--landing-run", required=True)
    parser.add_argument("--catalog", default="mandiflow")
    parser.add_argument("--max-reject-ratio", type=float, default=0.2)
    parser.add_argument("--max-duplicate-ratio", type=float, default=0.02)
    parser.add_argument("--run-id", default="manual")
    args = parser.parse_args(argv)
    return Settings(
        arrival_date=args.arrival_date,
        landing_root=args.landing_root,
        landing_run=args.landing_run,
        catalog=args.catalog,
        max_reject_ratio=args.max_reject_ratio,
        max_duplicate_ratio=args.max_duplicate_ratio,
        run_id=args.run_id,
    )

"""Central configuration for the blind 13F institutional-flow radar."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = BASE_DIR / "data"
CACHE_DIR = BASE_DIR / "cache" / "zips"
OUTPUT_DIR = BASE_DIR / "output"

DUCKDB_PATH = DATA_DIR / "13f.duckdb"
MONTHLY_CLUSTERS_PARQUET = OUTPUT_DIR / "monthly_clusters.parquet"
TRIGGER_EVENTS_PARQUET = OUTPUT_DIR / "trigger_events.parquet"
BURST_SCORES_PARQUET = OUTPUT_DIR / "monthly_burst_scores.parquet"
COBUY_EDGES_PARQUET = OUTPUT_DIR / "monthly_cobuy_edges.parquet"
EXIT_SIGNALS_PARQUET = OUTPUT_DIR / "exit_signals.parquet"
AI_REPORT_PATH = OUTPUT_DIR / "ai_discovery_report.md"
SCAN_DONE_PATH = OUTPUT_DIR / "scan_done.txt"

SEC_DATASETS_URL = "https://www.sec.gov/data-research/sec-markets-data/form-13f-data-sets"
SEC_ZIP_URL = "https://www.sec.gov/files/structureddata/data/form-13f-data-sets/{dataset_id}.zip"
SEC_USER_AGENT = "ThesisRadarResearch/1.0 (contact@example.com)"
SEC_MAX_RPS = 5

# Jan 3, 2023: SEC switched VALUE from thousands of dollars to whole dollars.
UNIT_CUTOFF = date(2023, 1, 3)

WARMUP_QUARTERS = ("2019q1", "2019q2", "2019q3", "2019q4")


@dataclass
class DiscoveryParams:
    """Tunable thresholds. No AI/ticker/thematic knowledge may ever enter here."""

    # Step 1 - signal-manager filter
    min_distinct_cusips: int = 10
    max_distinct_cusips: int = 100
    min_portfolio_value_usd: float = 100_000_000.0
    min_turnover: float = 0.05
    max_turnover: float = 0.90

    # Step 2 - conviction buy events (split-adjusted)
    fresh_initiation_min_weight: float = 0.010
    size_up_min_increase: float = 0.50
    size_up_min_weight: float = 0.015
    event_lookback_days: int = 90

    # Step 3 - adoption burst
    min_burst_count: int = 5
    burst_z_min: float = 2.0
    baseline_windows: int = 4

    # Step 4 - co-buying graph
    cobuy_lookback_days: int = 180
    min_cobuyers: int = 3
    min_cluster_stocks: int = 4
    leiden_seed: int = 42
    resolution: float = 1.0
    strength_weights: tuple[float, float, float] = (0.4, 0.4, 0.2)

    # Step 5 - tracking
    tracking_jaccard: float = 0.35


DEFAULT_PARAMS = DiscoveryParams()


def monthly_eval_dates(start: str = "2020-01-31", end: str | None = None) -> list[str]:
    """Monthly analysis dates T: the last calendar day of every month in [start, end]."""
    s = date.fromisoformat(start)
    e = date.fromisoformat(end) if end else date.today()
    out: list[str] = []
    y, m = s.year, s.month
    while (y, m) <= (e.year, e.month):
        first_next = date(y + (m == 12), 1 if m == 12 else m + 1, 1)
        out.append((first_next - timedelta(days=1)).isoformat())
        m += 1
        if m > 12:
            y, m = y + 1, 1
    return out

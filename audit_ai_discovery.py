"""Post-hoc audit: identify the AI trade among the frozen, blind cluster output.

This is the ONLY module permitted to reference AI-ecosystem issuer names.
It reads the discovery parquets (never recomputes anything) and writes
output/ai_discovery_report.md.
"""
from __future__ import annotations

import argparse
import logging
from datetime import date, timedelta
from pathlib import Path

import duckdb
import polars as pl

from clean_pit import issuer_names
from config import (AI_REPORT_PATH, BURST_SCORES_PARQUET, COBUY_EDGES_PARQUET,
                    DUCKDB_PATH, MONTHLY_CLUSTERS_PARQUET, OUTPUT_DIR,
                    TRIGGER_EVENTS_PARQUET)

LOG = logging.getLogger(__name__)

# ---- Allowed here (post-hoc only): AI-ecosystem issuer-name identifiers ----
AI_KEYWORDS = [
    "NVIDIA", "ADVANCED MICRO", "ANALOG DEVICES", "BROADCOM", "MARVELL",
    "MICRON", "INTEL", "QUALCOMM", "TAIWAN SEMICON", "ASM", "ARM HOLD",
    "SUPER MICRO", "DELL TECHNOLOGIES", "HEWLETT PACKARD ENTERPRISE",
    "ARISTA NETWORK", "CISCO", "JUNIPER", "F5 ", "NETSCOUT",
    "PALANTIR", "MICROSOFT", "ALPHABET", "META PLATFORM", "AMAZON COM",
    "ORACLE", "SNOWFLAKE", "DATADOG", "CLOUDFLARE", "MONGODB", "ELASTIC",
    "APPLOVIN", "PALO ALTO", "CROWDSTRIKE", "ZSCALER", "FORTINET",
    "VERTIV", "EATON", "SCHNEIDER ELECTRIC", "CONSTELLATION ENERGY",
    "VISTRA", "CELESTICA", "JABIL", "FLEX LTD", "SANMINA", "Benchmark",
    "AMKOR", "TERADYNE", "LAM RESEARCH", "APPLIED MATERIALS", "KLA ",
    "ASML", "SYNOPSYS", "CADENCE", "GLOBALFOUNDRIES", "COHERENT",
    "LUMENTUM", "II-VI", "CREDO", "ASTERA", "ALAB", "COREWEAVE", "NEBIUS",
    "GRAPHFET", "SK hynix", "SAMSUNG", "TDK", "MURATA",
]


def _one_day() -> timedelta:
    return timedelta(days=1)


def load_outputs(output_dir: Path) -> tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame, pl.DataFrame]:
    clusters = pl.read_parquet(Path(output_dir) / MONTHLY_CLUSTERS_PARQUET.name)
    events = pl.read_parquet(Path(output_dir) / TRIGGER_EVENTS_PARQUET.name)
    scores = pl.read_parquet(Path(output_dir) / BURST_SCORES_PARQUET.name)
    edges = pl.read_parquet(Path(output_dir) / COBUY_EDGES_PARQUET.name)
    return clusters, events, scores, edges


def is_ai_cluster(cusips: list[str], names: dict[str, str]) -> float:
    """Fraction of constituents whose issuer name matches an AI-ecosystem keyword."""
    if not cusips:
        return 0.0
    hits = 0
    for c in cusips:
        nm = (names.get(c) or "").upper()
        if any(k.upper() in nm for k in AI_KEYWORDS):
            hits += 1
    return hits / len(cusips)


def audit(output_dir: Path = OUTPUT_DIR, db_path: Path = DUCKDB_PATH,
          ai_name_share_min: float = 0.6) -> str:
    clusters, events, scores, edges = load_outputs(output_dir)
    con = duckdb.connect(str(db_path), read_only=True)
    try:
        names = {r["cusip"]: r["nameofissuer"] for r in issuer_names(con).iter_rows(named=True)}
    finally:
        con.close()
    if clusters.is_empty():
        raise SystemExit("No clusters found in the frozen discovery output; run discover_clusters.py first.")

    per_cluster = clusters.group_by("cluster_id").agg(
        pl.col("cusips").first().alias("cusips_first"),
        pl.col("first_detected_date").min().alias("first_detected_date"),
        pl.col("as_of_date").n_unique().alias("months_active"),
        pl.col("strength").max().alias("peak_strength"),
        pl.col("total_funds").max().alias("peak_funds"),
    )
    ai_rows = []
    for row in per_cluster.iter_rows(named=True):
        share = is_ai_cluster(row["cusips_first"], names)
        if share >= ai_name_share_min:
            ai_rows.append((row, share))
    ai_rows.sort(key=lambda t: t[0]["first_detected_date"])
    if not ai_rows:
        raise SystemExit("No persistent cluster passed the post-hoc AI name-share screen.")

    primary, _share = ai_rows[0]
    cid = primary["cluster_id"]

    # ---- first discovery details -------------------------------------------
    hist = clusters.filter(pl.col("cluster_id") == cid).sort("as_of_date")
    first_T = hist["as_of_date"][0]
    first_row = hist.row(0, named=True)
    seed_cusips = first_row["cusips"]

    as_of_dt = (date.fromisoformat(first_T) - _one_day()).isoformat()
    triggering = events.filter(
        (pl.col("as_of_date") == first_T) & pl.col("cusip").is_in(seed_cusips)
        & pl.col("event_type").is_in(["fresh_initiation", "major_size_up"])
    )
    filing_dates = sorted(set(str(d) for d in triggering["public_date"].to_list()))
    periods = sorted(set(str(p) for p in triggering["period"].to_list()))

    top_managers = (
        triggering.group_by("cik", "manager_name")
        .agg(pl.col("cusip").n_unique().alias("n_buys"),
             pl.col("weight").max().alias("max_weight"))
        .sort(["n_buys", "max_weight"], descending=[True, True])
        .head(10)
    )

    first_scores = scores.filter(pl.col("as_of_date") == first_T)
    seed_rows = []
    for c in seed_cusips:
        sc = first_scores.filter(pl.col("cusip") == c)
        n_buys = triggering.filter(pl.col("cusip") == c)["cik"].n_unique()
        seed_rows.append({
            "cusip": c,
            "issuer": names.get(c, "") or "",
            "n_buys": n_buys,
            "z": float(sc["burst_zscore"][0]) if sc.height else 0.0,
        })
    seed_rows.sort(key=lambda r: (-r["n_buys"], -r["z"]))

    # ---- co-buying pairs -----------------------------------------------------
    ev_pairs = (
        triggering.select("cusip", "cik").unique()
        .join(triggering.select("cusip", "cik").unique(), on="cik")
        .filter(pl.col("cusip") < pl.col("cusip_right"))
        .group_by("cusip", "cusip_right").agg(pl.len().alias("n"))
        .sort("n", descending=True).head(10)
    )
    first_edges = edges.filter(pl.col("as_of_date") == first_T)
    pair_rows = []
    for r in ev_pairs.iter_rows(named=True):
        w = first_edges.filter(
            (pl.col("cusip_a") == r["cusip"]) & (pl.col("cusip_b") == r["cusip_right"]))
        if w.is_empty():
            w = first_edges.filter(
                (pl.col("cusip_a") == r["cusip_right"]) & (pl.col("cusip_b") == r["cusip"]))
        wval = float(w["weight"][0]) if w.height else 0.0
        pair_rows.append((r["cusip"], r["cusip_right"], wval))
    pair_rows.sort(key=lambda t: -t[2])

    # ---- evolution -----------------------------------------------------------
    evo_lines = []
    for r in hist.iter_rows(named=True):
        prev = hist.filter(pl.col("as_of_date") < r["as_of_date"])
        prev_cusips = set().union(*[set(x) for x in prev["cusips"]]) if prev.height else set()
        cur = list(r["cusips"])
        new = [c for c in cur if c not in prev_cusips]
        members = ", ".join(
            f"**{names.get(c, c)} ({c})**" if c in new else f"{names.get(c, c)} ({c})"
            for c in cur)
        evo_lines.append(
            f"| {r['as_of_date']} | {r['n_stocks']} | {r['total_funds']} | "
            f"{r['mean_burst_z']:.2f} | {r['strength']:.3f} | {members} |")

    # ---- signal-to-noise -----------------------------------------------------
    n_all = per_cluster.height
    ai_table_rows = []
    for row, share in ai_rows:
        sample = ", ".join((names.get(c) or c) for c in row["cusips_first"][:5])
        ai_table_rows.append(
            f"| {row['cluster_id']} | {row['first_detected_date']} | "
            f"{row['months_active']} | {row['peak_funds']} | {share:.0%} | {sample} |")

    non_ai = per_cluster.filter(~pl.col("cluster_id").is_in([r[0]["cluster_id"] for r in ai_rows]))
    non_ai_rows = []
    for row in non_ai.sort("peak_strength", descending=True).head(10).iter_rows(named=True):
        sample = ", ".join((names.get(c) or c) for c in row["cusips_first"][:4])
        non_ai_rows.append(
            f"| {row['cluster_id']} | {row['first_detected_date']} | {row['months_active']} | "
            f"{row['peak_strength']:.3f} | unclassified | {sample} |")

    peak_row = hist.sort("total_funds", descending=True).row(0, named=True)

    # ---- exit-signal dashboard ------------------------------------------------
    exit_section = ""
    exit_path = Path(output_dir) / "exit_signals.parquet"
    if exit_path.exists():
        ex = pl.read_parquet(exit_path).filter(pl.col("cluster_id") == cid).sort("as_of_date")
        if not ex.is_empty():
            exit_lines = []
            for r in ex.tail(12).iter_rows(named=True):
                flags = [f for f, on in (("funds_falling", r["funds_falling"]),
                                         ("early_selling", r["early_selling"]),
                                         ("aged_crowd", r["aged_crowd"])) if on]
                exit_lines.append(
                    f"| {r['as_of_date']} | {r['n_funds']} | {r['d_funds']:+d} | {r['new_funds']} | "
                    f"{r['early_exits']} | {r['exit_ratio']:.1%} | {r['median_holding_age_months']:.1f} | "
                    f"{', '.join(flags) or '-'} | {r['exit_score']} |")
            exit_section = (
                "\n\n## Exit-signal dashboard for `" + cid + "` (last "
                + str(min(12, ex.height)) + " months)\n\n"
                + "| Month (T) | funds | dfunds | new | early exits | exit ratio | median holding age (mo) | flags | exit score |\n"
                + "|---|---|---|---|---|---|---|---|---|\n"
                + chr(10).join(exit_lines) + "\n")

    report = f"""# AI Trade Discovery Audit (post-hoc)

Blind run: {clusters['as_of_date'].n_unique()} monthly evaluations, {n_all} total clusters detected.

## Primary AI cluster: `{cid}`

- **First detected (public as_of_date T): {first_T}** (visibility cutoff T-1 = {as_of_dt})
- Underlying SEC **FILING_DATEs that triggered it:** {", ".join(filing_dates)}
- PERIODOFREPORT quarters represented: {", ".join(periods)}
- Peak strength: {hist['strength'].max():.3f}; peak unique concentrated funds: {hist['total_funds'].max()}
- Active months: {hist.height}; crowding peak (max unique funds) on: {peak_row['as_of_date']}

## Seed stocks on the first detection date

| CUSIP | Issuer | Conviction buys (trailing 90d) | Burst Z-Score |
|---|---|---|---|
{chr(10).join(f"| {r['cusip']} | {r['issuer']} | {r['n_buys']} | {r['z']:.2f} |" for r in seed_rows)}

## Top co-buying stock pairs on the first detection date (NPMI edge weight)

| Stock A | Stock B | NPMI |
|---|---|---|
{chr(10).join(f"| {names.get(a, a)} ({a}) | {names.get(b, b)} ({b}) | {w:.4f} |" for a, b, w in pair_rows)}

## Top 10 triggering concentrated managers

| CIK | Manager | # conviction buys in cluster seeds | Max portfolio weight |
|---|---|---|---|
{chr(10).join(f"| {r['cik']} | {r['manager_name']} | {r['n_buys']} | {r['max_weight']:.2%} |" for r in top_managers.iter_rows(named=True))}

## Quarter-by-quarter evolution

| Month (T) | # stocks | unique funds | mean burst z | strength | constituents (new in bold) |
|---|---|---|---|---|---|
{chr(10).join(evo_lines)}
{exit_section}

## All post-hoc AI-screen-passing clusters

| cluster_id | first detected | active months | peak funds | AI name share | sample constituents |
|---|---|---|---|---|---|
{chr(10).join(ai_table_rows)}

## Signal-to-noise audit

**Total clusters detected 2020-2026: {n_all}** (of which {len(ai_rows)} passed the post-hoc AI name screen).

Top 10 non-AI clusters by peak strength:

| cluster_id | first detected | active months | peak strength | post-hoc theme | sample constituents |
|---|---|---|---|---|---|
{chr(10).join(non_ai_rows)}
"""
    report_path = Path(output_dir) / AI_REPORT_PATH.name
    report_path.write_text(report, encoding="utf-8")
    LOG.info("wrote %s", report_path)
    return report


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description="Post-hoc AI discovery audit")
    parser.add_argument("--output-dir", type=Path, default=OUTPUT_DIR)
    parser.add_argument("--db", type=Path, default=DUCKDB_PATH)
    args = parser.parse_args()
    audit(args.output_dir, args.db)


if __name__ == "__main__":
    main()

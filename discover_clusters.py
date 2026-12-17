"""Blind unsupervised 13F co-buying cluster discovery.

DISCOVERY IS STRICTLY BLIND: no ticker, CUSIP, issuer name, or thematic keyword
appears anywhere in this module. Every cluster emerges deterministically from
13F holdings math under a strict FILING_DATE <= T-1 visibility firewall.
"""
from __future__ import annotations

import gc
import logging
import math
import statistics
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path

import duckdb
import igraph as ig
import leidenalg
import polars as pl

from clean_pit import load_pit_snapshot
from config import (BURST_SCORES_PARQUET, COBUY_EDGES_PARQUET, DEFAULT_PARAMS,
                    DUCKDB_PATH, EXIT_SIGNALS_PARQUET, MONTHLY_CLUSTERS_PARQUET,
                    OUTPUT_DIR, SCAN_DONE_PATH, TRIGGER_EVENTS_PARQUET,
                    DiscoveryParams, monthly_eval_dates)

LOG = logging.getLogger(__name__)

BUY_TYPES = ("fresh_initiation", "major_size_up")
SELL_TYPES = ("major_trim", "full_exit")
_EVENT_COLS = ["cik", "cusip", "event_type", "period", "public_date",
               "weight", "shares", "adj_shares", "prev_shares", "prev_weight"]


# ---------------------------------------------------------------------------
# quarter keys
# ---------------------------------------------------------------------------

def _qkey(p: date) -> int:
    return p.year * 4 + (p.month - 1) // 3


def _prev_qkey(k: int) -> int:
    return k - 1


def _qkey_to_period(k: int) -> date:
    return date(k // 4, ((k % 4) * 3) + 1, 1)


def _add_qkey(df: pl.DataFrame) -> pl.DataFrame:
    return df.with_columns(
        ((pl.col("period").dt.year() * 4) + ((pl.col("period").dt.month() - 1) // 3))
        .cast(pl.Int64).alias("_qkey")
    )


# ---------------------------------------------------------------------------
# empty frames
# ---------------------------------------------------------------------------

def _empty_manager_frame() -> pl.DataFrame:
    return pl.DataFrame(schema={
        "cik": pl.Utf8, "cusip": pl.Utf8, "period": pl.Date, "public_date": pl.Date,
        "shares": pl.Float64, "adj_shares": pl.Float64, "value_usd": pl.Float64,
        "prev_shares": pl.Float64, "prev_value": pl.Float64,
        "total_value": pl.Float64, "total_value_prev": pl.Float64,
    })


def _empty_events() -> pl.DataFrame:
    return pl.DataFrame(schema={
        "cik": pl.Utf8, "cusip": pl.Utf8, "event_type": pl.Utf8, "period": pl.Date,
        "public_date": pl.Date, "weight": pl.Float64, "shares": pl.Float64,
        "adj_shares": pl.Float64, "prev_shares": pl.Float64, "prev_weight": pl.Float64,
        "manager_name": pl.Utf8,
    })


def _empty_scores() -> pl.DataFrame:
    return pl.DataFrame(schema={
        "cusip": pl.Utf8, "burst_count": pl.UInt32, "baseline_mean": pl.Float64,
        "baseline_std": pl.Float64, "burst_zscore": pl.Float64,
        "burst_pct_rank": pl.Float64,
    })


def _empty_edges() -> pl.DataFrame:
    return pl.DataFrame(schema={"cusip_a": pl.Utf8, "cusip_b": pl.Utf8, "weight": pl.Float64})


def _empty_clusters() -> pl.DataFrame:
    return pl.DataFrame(schema={
        "as_of_date": pl.Utf8, "cluster_id": pl.Utf8, "first_detected_date": pl.Utf8,
        "n_stocks": pl.Int64, "cusips": pl.List(pl.Utf8), "issuers": pl.List(pl.Utf8),
        "mean_burst_z": pl.Float64, "total_funds": pl.Int64, "density": pl.Float64,
        "strength": pl.Float64,
    })


def _empty_sells() -> pl.DataFrame:
    return _empty_events()


def _empty_exit_base() -> pl.DataFrame:
    return pl.DataFrame(schema={
        "cik": pl.Utf8, "cusip": pl.Utf8, "period": pl.Date, "public_date": pl.Date,
        "prev_shares": pl.Float64, "prev_value": pl.Float64, "total_value_prev": pl.Float64,
    })


def _empty_exit_signals() -> pl.DataFrame:
    return pl.DataFrame(schema={
        "as_of_date": pl.Utf8, "cluster_id": pl.Utf8, "first_detected_date": pl.Utf8,
        "n_funds": pl.Int64, "d_funds": pl.Int64, "new_funds": pl.Int64,
        "early_exits": pl.Int64, "exit_ratio": pl.Float64,
        "median_holding_age_months": pl.Float64,
        "funds_falling": pl.Boolean, "early_selling": pl.Boolean,
        "aged_crowd": pl.Boolean, "exit_score": pl.Int64,
    })


@dataclass
class ManagerState:
    cik: str
    manager_name: str
    latest_period: date
    latest_public_date: date
    total_value: float
    n_cusips: int
    turnover: float


# ---------------------------------------------------------------------------
# Step 1 - qualifying managers + event frame
# ---------------------------------------------------------------------------

def qualifying_managers(
    eff_adj: pl.DataFrame, as_of: date, params: DiscoveryParams,
    manager_names: dict[str, str] | None = None,
) -> tuple[pl.DataFrame, dict[str, ManagerState]]:
    """Point-in-time signal-manager filter plus the trailing five-quarter event frame."""
    hq = _add_qkey(eff_adj)
    per_manager = hq.group_by("cik", "_qkey").agg(
        pl.col("period").first(),
        pl.col("value_usd").sum().alias("total_value"),
        pl.len().alias("n_cusips"),
        pl.col("public_date").max().alias("public_date"),
    )

    latest_keys = per_manager.group_by("cik").agg(pl.col("_qkey").max().alias("_qkey"))
    latest = latest_keys.join(per_manager, on=["cik", "_qkey"], how="inner").with_columns(
        (pl.col("_qkey") - 1).alias("_qkey_p1")
    ).with_columns(
        (pl.col("_qkey_p1") - 1).alias("_qkey_p2")
    )

    qt = hq.group_by("cik", "_qkey").agg(pl.col("shares").sum().alias("_qt"))
    s_now = qt.rename({"_qkey": "_kc", "_qt": "_s_now"})
    s_p1 = qt.rename({"_qkey": "_kp", "_qt": "_s_p1"})
    s_p2 = qt.rename({"_qkey": "_kp", "_qt": "_s_p2"})

    d1 = (
        latest.select("cik", pl.col("_qkey").alias("_kc"),
                      pl.col("_qkey_p1").alias("_kp"))
        .join(s_now, on=["cik", "_kc"], how="left")
        .join(s_p1, on=["cik", "_kp"], how="left")
        .with_columns((pl.col("_s_now") - pl.col("_s_p1")).abs().alias("_d1"))
        .select("cik", "_d1")
    )
    d2 = (
        latest.select("cik", pl.col("_qkey_p1").alias("_kc"),
                      pl.col("_qkey_p2").alias("_kp"))
        .join(s_now, on=["cik", "_kc"], how="left")
        .join(s_p2, on=["cik", "_kp"], how="left")
        .with_columns((pl.col("_s_now") - pl.col("_s_p2")).abs().alias("_d2"))
        .select("cik", "_d2")
    )
    has_p2 = (
        latest.select("cik", "_qkey_p2")
        .join(per_manager.select("cik", "_qkey"), left_on=["cik", "_qkey_p2"],
              right_on=["cik", "_qkey"], how="inner")
        .select("cik").unique().with_columns(pl.lit(True).alias("_has_p2"))
    )
    shares_q = (
        hq.join(latest.select("cik", "_qkey"), on=["cik", "_qkey"], how="inner")
        .group_by("cik").agg(pl.col("shares").sum().alias("total_shares_q"))
    )

    cand = (
        latest.select("cik", "_qkey", "total_value", "n_cusips", "public_date")
        .join(d1, on="cik", how="left")
        .join(d2, on="cik", how="left")
        .join(has_p2, on="cik", how="left")
        .join(shares_q, on="cik", how="inner")
        .with_columns(pl.col("_has_p2").fill_null(False))
        .with_columns(
            pl.when(pl.col("_has_p2")).then(pl.col("_d2").fill_null(0.0)).otherwise(0.0).alias("_d2")
        )
        .with_columns(
            (
                (pl.col("_d1").fill_null(0.0) + pl.col("_d2"))
                / ((pl.when(pl.col("_has_p2")).then(2).otherwise(1)) * pl.col("total_shares_q"))
            ).alias("turnover")
        )
        .filter(
            (pl.col("n_cusips") >= params.min_distinct_cusips)
            & (pl.col("n_cusips") <= params.max_distinct_cusips)
            & (pl.col("total_value") >= params.min_portfolio_value_usd)
            & pl.col("turnover").is_not_null()
            & (pl.col("turnover") >= params.min_turnover)
            & (pl.col("turnover") <= params.max_turnover)
        )
    )
    if cand.is_empty():
        return _empty_manager_frame(), {}, _empty_exit_base()

    manager_names = manager_names or {}
    states = {
        str(r["cik"]): ManagerState(
            cik=str(r["cik"]), manager_name=manager_names.get(str(r["cik"]), ""),
            latest_period=_qkey_to_period(r["_qkey"]),
            latest_public_date=r["public_date"], total_value=float(r["total_value"]),
            n_cusips=int(r["n_cusips"]), turnover=float(r["turnover"]),
        )
        for r in cand.iter_rows(named=True)
    }

    pair_frames = []
    cur_keys = cand.select("cik", "_qkey")
    for _off in range(5):
        pair_frames.append(cur_keys)
        cur_keys = cur_keys.with_columns(
            (pl.col("_qkey") - 1).alias("_qkey")
        ).select("cik", "_qkey")
    event_pairs = pl.concat(pair_frames).unique()
    event_pairs = event_pairs.join(
        per_manager.select("cik", "_qkey", "public_date"),
        on=["cik", "_qkey"], how="inner",
    ).filter(pl.col("public_date") > (as_of - timedelta(days=5 * 91 + 20)))

    ev_cur = hq.join(event_pairs, on=["cik", "_qkey"], how="inner").with_columns(
        (pl.col("_qkey") - 1).alias("_qkey_prev")
    )
    ev_prev = hq.select(
        pl.col("cik"), pl.col("_qkey").alias("_qkey_prev"), pl.col("cusip"),
        pl.col("adj_shares").alias("prev_shares"),
        pl.col("value_usd").alias("prev_value"),
    )
    totals = per_manager.select(
        pl.col("cik"), pl.col("_qkey"), pl.col("total_value").alias("total_value_cur"),
    )
    totals_prev = per_manager.select(
        pl.col("cik"), pl.col("_qkey").alias("_qkey_prev"),
        pl.col("total_value").alias("total_value_prev"),
    )
    mf = (
        ev_cur.join(ev_prev, on=["cik", "_qkey_prev", "cusip"], how="left")
        .join(totals, on=["cik", "_qkey"], how="left")
        .join(totals_prev, on=["cik", "_qkey_prev"], how="left")
        .with_columns(
            pl.col("prev_shares").fill_null(0.0),
            pl.col("prev_value").fill_null(0.0),
            pl.col("total_value_prev").fill_null(0.0),
        )
        .with_columns(pl.col("total_value_cur").alias("total_value"))
        .select(
            "cik", "cusip", "period", "public_date", "shares", "adj_shares",
            "value_usd", "prev_shares", "prev_value",
            "total_value", "total_value_prev",
        )
    )

    # full liquidations: held in the prior quarter of an event quarter, absent now
    held_next = ev_cur.select(
        pl.col("cik"), pl.col("_qkey").alias("_qk_next"), "cusip"
    ).unique()
    full_exit_base = (
        ev_prev.select("cik", "cusip", "_qkey_prev", "prev_shares", "prev_value")
        .join(totals_prev, on=["cik", "_qkey_prev"], how="inner")
        .with_columns((pl.col("_qkey_prev") + 1).alias("_qk_next"))
        .join(held_next, on=["cik", "_qk_next", "cusip"], how="anti")
        .join(event_pairs.rename({"_qkey": "_qk_next"}),
              on=["cik", "_qk_next"], how="semi")
        .join(
            per_manager.select("cik", "_qkey", "period", "public_date")
            .rename({"_qkey": "_qk_next"}),
            on=["cik", "_qk_next"], how="inner",
        )
        .filter(pl.col("prev_value") > 0)
        .select("cik", "cusip", "period", "public_date",
                "prev_shares", "prev_value", "total_value_prev")
    )
    return mf, states, full_exit_base


# ---------------------------------------------------------------------------
# Step 2 - conviction buy events
# ---------------------------------------------------------------------------

def conviction_buy_events(
    manager_frame: pl.DataFrame, states: dict[str, ManagerState],
    as_of: date, params: DiscoveryParams,
) -> pl.DataFrame:
    """Fresh initiations / major size-ups, split-adjusted, per manager-quarter."""
    if manager_frame.is_empty():
        return _empty_events()
    mf = manager_frame.with_columns(
        (pl.col("value_usd") / pl.col("total_value")).alias("weight"),
        pl.when(pl.col("total_value_prev") > 0)
        .then(pl.col("prev_value") / pl.col("total_value_prev"))
        .otherwise(0.0).alias("prev_weight"),
    )

    fresh = mf.filter(
        (pl.col("prev_shares") <= 0) & (pl.col("adj_shares") > 0)
        & (pl.col("weight") >= params.fresh_initiation_min_weight)
    ).with_columns(pl.lit("fresh_initiation").alias("event_type"))

    size_up = mf.filter(
        (pl.col("prev_shares") > 0)
        & (pl.col("adj_shares") >= (1.0 + params.size_up_min_increase) * pl.col("prev_shares"))
        & (pl.col("weight") >= params.size_up_min_weight)
    ).with_columns(pl.lit("major_size_up").alias("event_type"))

    events = pl.concat([fresh, size_up], how="vertical")
    if events.is_empty():
        return _empty_events()
    return events.select(
        "cik", "cusip", "event_type", "period", "public_date",
        "weight", "shares", "adj_shares", "prev_shares", "prev_weight",
    ).sort(["cusip", "cik"]).with_columns(
        pl.col("cik").replace_strict(
            {c: s.manager_name for c, s in states.items()}, default=""
        ).alias("manager_name")
    )


# ---------------------------------------------------------------------------
# Step 2b - exit events
# ---------------------------------------------------------------------------

def conviction_sell_events(
    manager_frame: pl.DataFrame, full_exit_base: pl.DataFrame,
    states: dict[str, ManagerState], as_of: date, params: DiscoveryParams,
) -> pl.DataFrame:
    """Exit events: >=50% trims of >=1% positions and full liquidations (split-adjusted)."""
    parts = []
    if not manager_frame.is_empty():
        mf = manager_frame.with_columns(
            (pl.col("value_usd") / pl.col("total_value")).alias("weight"),
            pl.when(pl.col("total_value_prev") > 0)
            .then(pl.col("prev_value") / pl.col("total_value_prev"))
            .otherwise(0.0).alias("prev_weight"),
        )
        trim = mf.filter(
            (pl.col("prev_shares") > 0) & (pl.col("adj_shares") > 0)
            & (pl.col("adj_shares") < (1.0 - params.size_up_min_increase) * pl.col("prev_shares"))
            & (pl.col("prev_weight") >= params.fresh_initiation_min_weight)
        ).with_columns(pl.lit("major_trim").alias("event_type"))
        parts.append(trim.select(_EVENT_COLS))
    if full_exit_base is not None and not full_exit_base.is_empty():
        fx = full_exit_base.with_columns(
            pl.when(pl.col("total_value_prev") > 0)
            .then(pl.col("prev_value") / pl.col("total_value_prev"))
            .otherwise(0.0).alias("prev_weight"),
            pl.lit(0.0).alias("weight"),
            pl.lit(0.0).alias("shares"),
            pl.lit(0.0).alias("adj_shares"),
            pl.lit("full_exit").alias("event_type"),
        )
        parts.append(fx.select(_EVENT_COLS))
    if not parts:
        return _empty_sells()
    sells = pl.concat(parts, how="vertical")
    return sells.sort(["cusip", "cik"]).with_columns(
        pl.col("cik").replace_strict(
            {c: s.manager_name for c, s in states.items()}, default=""
        ).alias("manager_name")
    )


# ---------------------------------------------------------------------------
# Step 3 - adoption burst z-scores
# ---------------------------------------------------------------------------

def burst_scores(
    events: pl.DataFrame, T: date, params: DiscoveryParams
) -> pl.DataFrame:
    """B(cusip, T) vs the prior-4-windows baseline, plus cross-sectional rank."""
    window_start = T - timedelta(days=params.event_lookback_days)
    win = events.filter(
        (pl.col("public_date") > window_start) & (pl.col("public_date") <= T)
    )
    b = win.group_by("cusip").agg(pl.col("cik").n_unique().alias("burst_count"))
    if b.is_empty():
        return _empty_scores()

    # baseline: same-length windows stepped back by quarter over the prior year
    bl_parts = []
    for w in range(1, params.baseline_windows + 1):
        hi = window_start - timedelta(days=91 * (w - 1))
        lo = hi - timedelta(days=91)
        part = events.filter(
            (pl.col("public_date") > lo) & (pl.col("public_date") <= hi)
        ).group_by("cusip").agg(pl.col("cik").n_unique().alias("cnt"))
        bl_parts.append(part.select("cusip", "cnt"))
    bl = pl.concat(bl_parts, how="vertical") if bl_parts else pl.DataFrame()
    base = bl.group_by("cusip").agg(
        pl.col("cnt").mean().alias("baseline_mean"),
        pl.col("cnt").std().alias("baseline_std"),
    )

    scored = (
        b.join(base, on="cusip", how="left")
        .with_columns(
            pl.col("baseline_mean").fill_null(0.0),
            pl.col("baseline_std").fill_null(0.0),
        )
        .with_columns(
            ((pl.col("burst_count") - pl.col("baseline_mean"))
             / (pl.col("baseline_std") + 1.0)).alias("burst_zscore")
        )
        .filter(
            (pl.col("burst_count") >= params.min_burst_count)
            & (pl.col("burst_zscore") >= params.burst_z_min)
        )
    )
    if scored.is_empty():
        return _empty_scores()
    n = scored.height
    return scored.with_columns(
        (pl.col("burst_zscore").rank("ordinal") / n).alias("burst_pct_rank")
    ).select("cusip", "burst_count", "baseline_mean", "baseline_std",
             "burst_zscore", "burst_pct_rank")


# ---------------------------------------------------------------------------
# Step 4 - co-buying graph + Leiden
# ---------------------------------------------------------------------------

def cobuy_edges_and_communities(
    events: pl.DataFrame, surging: pl.DataFrame, T: date, params: DiscoveryParams
) -> tuple[dict[frozenset[str], float], list[set[str]], dict[str, set[str]]]:
    """NPMI-weighted co-buying edges among surging cusips + Leiden communities."""
    start180 = T - timedelta(days=params.cobuy_lookback_days)
    recent = events.filter(
        (pl.col("public_date") > start180) & (pl.col("public_date") <= T)
        & pl.col("cusip").is_in(surging["cusip"].to_list())
    )
    if recent.is_empty():
        return {}, [], {}

    cobuy = recent.select("cusip", "cik").unique()
    n_managers = cobuy["cik"].n_unique()
    stock_count = cobuy.group_by("cusip").agg(pl.len().alias("n_a"))
    pair_counts = (
        cobuy.join(cobuy, on="cik", how="inner")
        .filter(pl.col("cusip") < pl.col("cusip_right"))
        .group_by("cusip", "cusip_right").agg(pl.len().alias("n_ab"))
    )
    sc_a = stock_count.rename({"n_a": "cnt_a"})
    sc_b = stock_count.rename({"cusip": "cusip_right", "n_a": "cnt_b"})
    pairs = (
        pair_counts.join(sc_a, on="cusip", how="left")
        .join(sc_b, on="cusip_right", how="left")
        .filter(pl.col("n_ab") >= params.min_cobuyers)
    )

    edge_weights: dict[frozenset[str], float] = {}
    for r in pairs.iter_rows(named=True):
        pab = r["n_ab"] / n_managers
        pa = r["cnt_a"] / n_managers
        pb = r["cnt_b"] / n_managers
        pmi = math.log(pab / (pa * pb))
        npmi = max(pmi / (-math.log(pab)), 0.0) if pab < 1.0 else 0.0
        edge_weights[frozenset([r["cusip"], r["cusip_right"]])] = npmi
    if not edge_weights:
        return {}, [], {}

    nodes = sorted({c for fs in edge_weights for c in fs})
    idx = {c: i for i, c in enumerate(nodes)}
    edges = []
    weights = []
    for fs, w in edge_weights.items():
        a, b = tuple(fs)
        edges.append((idx[a], idx[b]))
        weights.append(w)
    g = ig.Graph(n=len(nodes), edges=edges, directed=False)
    parts = leidenalg.find_partition(
        g, leidenalg.RBConfigurationVertexPartition, weights=weights,
        resolution_parameter=params.resolution, seed=params.leiden_seed,
    )
    communities = []
    for mem in parts:
        cs = {nodes[i] for i in mem}
        if len(cs) >= params.min_cluster_stocks:
            communities.append(cs)

    cobuy_sets: dict[str, set[str]] = {}
    for r in cobuy.iter_rows(named=True):
        cobuy_sets.setdefault(r["cusip"], set()).add(r["cik"])
    return edge_weights, communities, cobuy_sets


def cluster_strength(members: list[str], scores: pl.DataFrame, cobuy_sets: dict[str, set[str]],
                     edge_weights: dict[frozenset[str], float], params: DiscoveryParams) -> dict:
    members_l = sorted(members)
    sc = {r["cusip"]: r for r in scores.filter(pl.col("cusip").is_in(members_l)).iter_rows(named=True)}
    zs = [sc[c]["burst_zscore"] for c in members_l if c in sc]
    funds: set[str] = set()
    for c in members_l:
        funds |= cobuy_sets.get(c, set())
    internal = [w for fs, w in edge_weights.items() if fs.issubset(set(members_l))]
    possible = len(members_l) * (len(members_l) - 1) / 2
    density = len(internal) / possible if possible else 0.0
    mean_z = sum(zs) / len(zs) if zs else 0.0
    zw, fw, dw = params.strength_weights
    strength = (zw * min(mean_z / 5.0, 1.0)
                + fw * min(len(funds) / 100.0, 1.0)
                + dw * density)
    return {
        "cusips": members_l, "mean_burst_z": mean_z, "total_funds": len(funds),
        "density": density, "strength": strength,
    }


# ---------------------------------------------------------------------------
# Step 5 - tracking
# ---------------------------------------------------------------------------

def jaccard(a: set[str], b: set[str]) -> float:
    if not a or not b:
        return 0.0
    return len(a & b) / len(a | b)


class ClusterTracker:
    """Matches month-T clusters to prior cluster lineages.

    Matches against the union of all members a cluster has ever had (stocks)
    and all funds that ever held it (managers), so slowly-evolving themes keep
    one identity instead of fragmenting into new ids as constituents rotate.
    A manager-only match additionally requires some stock overlap.
    """

    def __init__(self, jaccard_threshold: float = 0.35):
        self.threshold = jaccard_threshold
        self.union_members: dict[str, set[str]] = {}
        self.union_managers: dict[str, set[str]] = {}
        self.first_dates: dict[str, str] = {}
        self.counter = 0
        self.prev_funds: dict[str, int] = {}
        self.fund_first_seen: dict[str, dict[str, date]] = {}

    def assign(
        self, clusters_df: pl.DataFrame,
        managers_per_cluster: list[set[str]] | None = None,
    ) -> pl.DataFrame:
        if clusters_df.is_empty():
            return clusters_df
        managers_per_cluster = managers_per_cluster or [set()] * clusters_df.height
        new_ids, new_first = [], []
        for i, row in enumerate(clusters_df.iter_rows(named=True)):
            members = set(row["cusips"])
            mgrs = managers_per_cluster[i] or set()
            best_id, best_j = None, 0.0
            for cid, prev_members in self.union_members.items():
                j = jaccard(members, prev_members)
                if cid in self.union_managers and mgrs:
                    j = max(j, jaccard(mgrs, self.union_managers[cid]))
                if j > best_j:
                    best_id, best_j = cid, j
            if best_id is not None and best_j >= self.threshold:
                cid = best_id
                new_ids.append(cid)
                new_first.append(self.first_dates[cid])
                self.union_members[cid] |= members
                self.union_managers[cid] = self.union_managers.get(cid, set()) | mgrs
            else:
                self.counter += 1
                cid = f"CLU-{self.counter:04d}"
                new_ids.append(cid)
                new_first.append(row["as_of_date"])
                self.union_members[cid] = members
                self.union_managers[cid] = mgrs
                self.first_dates[cid] = row["as_of_date"]
        return clusters_df.with_columns(
            pl.Series("cluster_id", new_ids),
            pl.Series("first_detected_date", new_first),
        )

    def exit_rows(
        self, clusters_df: pl.DataFrame, buys90: pl.DataFrame,
        sells90: pl.DataFrame, T: date,
    ) -> pl.DataFrame:
        """Per-cluster crowding/exit metrics: fund momentum, early selling, cohort age."""
        rows = []
        for row in clusters_df.iter_rows(named=True):
            cid = row["cluster_id"]
            members = set(row["cusips"])
            holders = (
                buys90.filter(pl.col("cusip").is_in(members))
                .group_by("cik").agg(pl.col("public_date").min().alias("first_buy"))
                if not buys90.is_empty() else pl.DataFrame(schema={
                    "cik": pl.Utf8, "first_buy": pl.Date})
            )
            n_funds = holders.height
            seen = self.fund_first_seen.setdefault(cid, {})
            ages = []
            new_funds = 0
            for c in holders["cik"].to_list():
                if c not in seen:
                    seen[c] = T
                    new_funds += 1
                else:
                    ages.append((T - seen[c]).days / 30.44)
            median_age = statistics.median(ages) if ages else 0.0
            early_exits = (
                sells90.filter(pl.col("cusip").is_in(members))["cik"].n_unique()
                if not sells90.is_empty() else 0
            )
            exit_ratio = (early_exits / (n_funds + early_exits)
                          if (n_funds + early_exits) else 0.0)
            d_funds = n_funds - self.prev_funds[cid] if cid in self.prev_funds else 0
            funds_falling = d_funds < 0
            early_selling = early_exits > 0 and exit_ratio >= 0.05
            aged_crowd = median_age >= 6.0
            rows.append({
                "as_of_date": T.isoformat(), "cluster_id": cid,
                "first_detected_date": row["first_detected_date"],
                "n_funds": n_funds, "d_funds": d_funds, "new_funds": new_funds,
                "early_exits": early_exits, "exit_ratio": exit_ratio,
                "median_holding_age_months": median_age,
                "funds_falling": funds_falling, "early_selling": early_selling,
                "aged_crowd": aged_crowd, "exit_score": int(funds_falling) + int(early_selling) + int(aged_crowd),
            })
            self.prev_funds[cid] = n_funds
        if not rows:
            return _empty_exit_signals()
        return pl.DataFrame(rows)


# ---------------------------------------------------------------------------
# monthly orchestration
# ---------------------------------------------------------------------------

def discover_month(
    T: date, snapshot, params: DiscoveryParams
) -> tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame, pl.DataFrame]:
    """Run the radar for one analysis date T (snapshot already T-1 firewalled)."""
    as_of = T - timedelta(days=1)
    eff_adj = snapshot.adjusted()

    names = {}
    if snapshot.manager_names is not None:
        names = dict(zip(
            snapshot.manager_names["cik"].cast(pl.Utf8).to_list(),
            snapshot.manager_names["manager_name"].to_list(),
        ))
    manager_frame, states, full_exit_base = qualifying_managers(
        eff_adj, as_of, params, manager_names=names)
    all_events = conviction_buy_events(manager_frame, states, as_of, params)
    all_sells = conviction_sell_events(manager_frame, full_exit_base, states, as_of, params)

    issuer_by_cusip = {}
    if snapshot.issuer_map is not None:
        issuer_by_cusip = dict(zip(snapshot.issuer_map["cusip"].to_list(),
                                   snapshot.issuer_map["nameofissuer"].to_list()))
    window_start = as_of - timedelta(days=params.event_lookback_days)
    buys90 = all_events.filter(
        (pl.col("public_date") > window_start) & (pl.col("public_date") <= as_of))
    sells90 = all_sells.filter(
        (pl.col("public_date") > window_start) & (pl.col("public_date") <= as_of))
    events_out = (
        pl.concat([buys90, sells90], how="vertical")
        .with_columns(pl.lit(True).alias("is_qualifying_manager"))
        .with_columns(
            pl.col("cusip").replace_strict(issuer_by_cusip, default="").alias("nameofissuer")
        )
        .with_columns(pl.lit(T.isoformat()).alias("as_of_date"))
    )

    scores = burst_scores(all_events, as_of, params)
    if scores.is_empty():
        return _empty_clusters(), events_out, _empty_scores(), _empty_edges()

    surging = scores.filter(
        (pl.col("burst_count") >= params.min_burst_count)
        & (pl.col("burst_zscore") >= params.burst_z_min)
    )
    edge_weights, cluster_sets, cobuy_sets = cobuy_edges_and_communities(
        all_events, surging, as_of, params
    )
    edges_out = (
        pl.DataFrame({
            "cusip_a": [sorted(fs)[0] for fs in edge_weights],
            "cusip_b": [sorted(fs)[1] for fs in edge_weights],
            "weight": list(edge_weights.values())},
        ) if edge_weights else _empty_edges()
    )
    if not cluster_sets:
        return _empty_clusters(), events_out, scores, edges_out

    rows = [cluster_strength(m, scores, cobuy_sets, edge_weights, params)
            for m in cluster_sets]
    met = pl.DataFrame(rows)
    cluster_rows = []
    for r in met.iter_rows(named=True):
        cusips = r["cusips"]
        cluster_rows.append({
            "as_of_date": T.isoformat(),
            "cluster_id": "",
            "first_detected_date": "",
            "n_stocks": len(cusips),
            "cusips": cusips,
            "issuers": [issuer_by_cusip.get(c, "") for c in cusips],
            "mean_burst_z": r["mean_burst_z"],
            "total_funds": r["total_funds"],
            "density": r["density"],
            "strength": r["strength"],
        })
    return pl.DataFrame(cluster_rows), events_out, scores, edges_out


def ensure_clean_tables(db_path=DUCKDB_PATH) -> None:
    """(Re)build the clean point-in-time tables from all ingested raw data."""
    from clean_pit import build_clean_tables, sanity_check_unit_boundary
    con = duckdb.connect(str(db_path))
    try:
        build_clean_tables(con)
        stats = sanity_check_unit_boundary(con)
        LOG.info("unit-boundary sanity check: %s", {k: round(v, 2) for k, v in stats.items()})
    finally:
        con.close()


def run_radar(
    db_path=DUCKDB_PATH,
    start: str = "2020-01-31",
    end: str | None = None,
    params: DiscoveryParams = DEFAULT_PARAMS,
    output_dir=OUTPUT_DIR,
) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Evaluate the radar on the last calendar day of every month, T-1 firewall on."""
    output_dir = Path(output_dir) if not isinstance(output_dir, Path) else output_dir
    output_dir.mkdir(parents=True, exist_ok=True)

    tracker = ClusterTracker(params.tracking_jaccard)
    all_clusters, all_events, all_scores, all_edges, all_exits = [], [], [], [], []

    for T_str in monthly_eval_dates(start, end):
        T = date.fromisoformat(T_str)
        as_of = (T - timedelta(days=1)).isoformat()
        con = duckdb.connect(str(db_path), read_only=True)
        try:
            snapshot = load_pit_snapshot(
                con, as_of,
                keep_min_value=params.min_portfolio_value_usd,
                keep_max_cusips=params.max_distinct_cusips * 10,
            )
        finally:
            con.close()
        gc.collect()
        clusters, events, scores, edges = discover_month(T, snapshot, params)
        del snapshot
        gc.collect()
        if events.is_empty():
            ev90 = sells90 = events
        else:
            ev90 = events.filter(pl.col("event_type").is_in(BUY_TYPES))
            sells90 = events.filter(pl.col("event_type").is_in(SELL_TYPES))
        managers_per_cluster = [
            set(ev90.filter(pl.col("cusip").is_in(list(row["cusips"])))["cik"])
            for row in clusters.iter_rows(named=True)
        ] if not clusters.is_empty() else []
        clusters = tracker.assign(clusters, managers_per_cluster)
        exit_df = tracker.exit_rows(clusters, ev90, sells90, T)
        all_clusters.append(clusters)
        all_events.append(events)
        all_scores.append(scores.with_columns(pl.lit(T_str).alias("as_of_date")))
        all_edges.append(edges.with_columns(pl.lit(T_str).alias("as_of_date")))
        all_exits.append(exit_df)
        LOG.info("%s: %d clusters, %d conviction-buy events",
                 T_str, clusters.height, events.height)

    def _concat(frames, empty):
        frames = [f for f in frames if not f.is_empty()]
        return pl.concat(frames, how="vertical") if frames else empty

    clusters_df = _concat(all_clusters, _empty_clusters())
    events_df = _concat(all_events, _empty_events())
    scores_df = _concat(all_scores, _empty_scores())
    edges_df = _concat(all_edges, _empty_edges())
    exit_df = _concat(all_exits, _empty_exit_signals())

    clusters_df.write_parquet(output_dir / MONTHLY_CLUSTERS_PARQUET.name)
    events_df.write_parquet(output_dir / TRIGGER_EVENTS_PARQUET.name)
    scores_df.write_parquet(output_dir / BURST_SCORES_PARQUET.name)
    edges_df.write_parquet(output_dir / COBUY_EDGES_PARQUET.name)
    exit_df.write_parquet(output_dir / EXIT_SIGNALS_PARQUET.name)
    (output_dir / SCAN_DONE_PATH.name).write_text(
        f"months evaluated; clusters={clusters_df.height}, events={events_df.height}\n")
    return clusters_df, events_df


def main() -> None:
    import argparse
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description="Blind 13F co-buying cluster discovery")
    parser.add_argument("--db", type=str, default=str(DUCKDB_PATH))
    parser.add_argument("--start", type=str, default="2020-01-31")
    parser.add_argument("--end", type=str, default=None)
    args = parser.parse_args()
    ensure_clean_tables(args.db)
    run_radar(db_path=args.db, start=args.start, end=args.end)


if __name__ == "__main__":
    main()

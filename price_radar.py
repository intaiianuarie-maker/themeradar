"""Price-based early-warning and exit layer for the 13F radar.

The 13F radar only sees institutional flow ~2-4.5 months late (quarter end +
45-day deadline + eval date). Prices show the footprint of large coordinated
buying/selling while it happens. This module:

  1. Maps cluster CUSIPs/issuer names to exchange tickers (SEC company_tickers
     fuzzy match; no AI, no ticker guessing from keywords).
  2. Fetches daily OHLCV from Yahoo's public chart API (cached, rate-limited).
  3. Computes strictly backward-looking per-stock features (volume z-score,
     Amihud illiquidity z-score, down-day volume share, Chaikin money flow).
  4. Event study: for each first-detected cluster-month, measures the basket
     footprint over the 60 trading days BEFORE the 13F eval date T (window
     ends at T-1, same firewall as the 13F side) and scores it against random
     control baskets of the same size -> is the flow visible in price earlier?
     Also reports lead_days: how many days before T the basket volume burst.
  5. Confirmation table: per cluster-month footprint stats and a flag.
  6. Live exit scores: daily basket distribution score for clusters still
     active at the latest eval (down-day volume concentration + price/flow
     divergence), giving sell warnings in days instead of months.

Outputs (output/): price_event_study.parquet, price_confirmation.parquet,
price_exits.parquet. Prices live in cache/prices/ and are never committed.
"""

from __future__ import annotations

import argparse
import json
import re
import time
from dataclasses import dataclass
from pathlib import Path

import polars as pl
import requests

OUTPUT_DIR = Path("output")
PRICE_CACHE = Path("cache/prices")
SEC_TICKERS_URL = "https://www.sec.gov/files/company_tickers.json"
SEC_UA = {"User-Agent": "ThesisRadarResearch/1.0 (contact@example.com)"}
YAHOO_CHART = "https://query1.finance.yahoo.com/v8/finance/chart/{sym}"
FETCH_SLEEP_SECONDS = 0.2

_TOKEN_DROP = {
    "INC", "INCORPORATED", "CORP", "CORPORATION", "CO", "COMPANY", "LTD",
    "LIMITED", "PLC", "HOLDINGS", "HOLDING", "GROUP", "TRUST", "ETF", "FUND",
    "THE", "CLASS", "A", "B", "C", "SA", "NV", "AG", "LP", "LLC", "PARTNERS",
    "SPONSORED", "ADS", "ADR", "REPRESENTING", "COMMON", "STOCK", "NEW",
    "DEL", "DELAWARE",
}
_ABBREV = {
    "HLDG": "HOLDINGS", "HLDGS": "HOLDINGS", "HLDNG": "HOLDINGS",
    "HLDNGS": "HOLDINGS", "HTGS": "HOLDINGS", "GRP": "GROUP", "GPS": "GROUP",
    "COS": "COMPANIES", "PHARM": "PHARMACEUTICALS", "PHARMS": "PHARMACEUTICALS",
    "BIOPHARMA": "PHARMACEUTICALS", "BIOPHARMACEUTICALS": "PHARMACEUTICALS",
    "LABS": "LABORATORIES", "LABORATORIES": "LABORATORIES",
    "TECH": "TECHNOLOGIES", "TECHNOLOGY": "TECHNOLOGIES",
    "COMM": "COMMUNICATIONS", "COMMUNICATIONS": "COMMUNICATIONS",
    "INTL": "INTERNATIONAL", "PWR": "POWER", "ENTRP": "ENTERPRISES",
    "ENT": "ENTERPRISES", "FINL": "FINANCIAL", "FIN": "FINANCIAL",
    "MGMT": "MANAGEMENT", "PTNR": "PARTNERS", "PTNRS": "PARTNERS",
    "SVCS": "SERVICES", "SVC": "SERVICES", "RES": "RESOURCES",
    "MED": "MEDICAL", "HLTH": "HEALTH", "MFG": "MANUFACTURING",
    "ENGRG": "ENGINEERING", "INDS": "INDUSTRIES", "IND": "INDUSTRIES",
    "ACQUISITION": "ACQUISITION", "TELECOM": "TELECOMMUNICATIONS",
}


def normalize_name(name: str) -> list[str]:
    s = re.sub(r"[^A-Z0-9 ]", " ", str(name).upper())
    toks = [t for t in s.split() if t]
    toks = [_ABBREV.get(t, t) for t in toks]
    return [t for t in toks if t not in _TOKEN_DROP]


class TickerMapper:
    """Fuzzy issuer-name -> ticker via the SEC company_tickers file."""

    def __init__(self, cache_path: Path = PRICE_CACHE / "sec_tickers.json"):
        self.cache_path = cache_path
        self._entries: list[tuple[str, list[str]]] = []
        self._exact: dict[str, str] = {}
        self._load()

    def _load(self) -> None:
        if self.cache_path.exists():
            raw = json.loads(self.cache_path.read_text())
        else:
            resp = requests.get(SEC_TICKERS_URL, headers=SEC_UA, timeout=30)
            resp.raise_for_status()
            raw = resp.json()
            self.cache_path.parent.mkdir(parents=True, exist_ok=True)
            self.cache_path.write_text(json.dumps(raw))
        seen: dict[str, str] = {}
        for v in raw.values():
            ticker, title = v["ticker"], v["title"]
            toks = normalize_name(title)
            if not toks or not re.match(r"^[A-Z.\-]+$", ticker):
                continue
            key = " ".join(toks)
            if key not in seen or (("-" not in ticker) and "-" in seen[key]):
                seen[key] = ticker
            self._entries.append((ticker, toks))
        self._exact = seen

    def match(self, issuer: str) -> str | None:
        toks = normalize_name(issuer)
        if not toks:
            return None
        hit = self._exact.get(" ".join(toks))
        if hit:
            return hit
        ts = set(toks)
        best, best_score = None, 0.0
        for ticker, cand in self._entries:
            cs = set(cand)
            inter = len(ts & cs)
            if not inter:
                continue
            score = inter / max(len(ts), len(cs))
            if len(ts) == 1 and len(cs) > 1:
                score = 1.0 if toks[0] == cand[0] else 0.0
            if score > best_score + 1e-9 or (
                abs(score - best_score) <= 1e-9
                and best is not None
                and "-" not in ticker
                and "-" in best
                and len(cand) < len(self._entries[[e[0] for e in self._entries].index(best)][1])
            ):
                best, best_score = ticker, score
        return best if best_score >= 0.7 else None


def fetch_daily(ticker: str, start: str, end: str,
                cache_dir: Path = PRICE_CACHE) -> pl.DataFrame | None:
    """Daily OHLCV with adjusted close, from Yahoo chart API, cached by file."""
    cache_dir.mkdir(parents=True, exist_ok=True)
    fp = cache_dir / f"{ticker}.csv"
    if fp.exists():
        return pl.read_csv(fp, schema_overrides={"date": pl.Utf8}).with_columns(
            pl.col("date").str.to_date("%Y-%m-%d")
        )
    from datetime import datetime as _dt

    p1 = int(_dt.strptime(start, "%Y-%m-%d").timestamp())
    p2 = int(_dt.strptime(end, "%Y-%m-%d").timestamp())
    for attempt in range(3):
        try:
            resp = requests.get(
                YAHOO_CHART.format(sym=ticker),
                params={"period1": p1, "period2": p2, "interval": "1d",
                        "events": "div,splits"},
                headers={"User-Agent": "Mozilla/5.0 (X11; Linux x86_64)"},
                timeout=20,
            )
            data = resp.json()
        except (requests.RequestException, ValueError):
            time.sleep(FETCH_SLEEP_SECONDS * (attempt + 1))
            continue
        result = (data.get("chart") or {}).get("result") or []
        if not result:
            return None
        r = result[0]
        ts = r.get("timestamp") or []
        q = (r.get("indicators") or {}).get("quote") or [{}]
        adj = (r.get("indicators") or {}).get("adjclose") or [{}]
        closes = q[0].get("close") or []
        adjc = adj[0].get("adjclose") or closes
        rows = [
            {"date": ts[i], "open": q[0].get("open", [None] * len(ts))[i],
             "high": q[0].get("high", [None] * len(ts))[i],
             "low": q[0].get("low", [None] * len(ts))[i],
             "close": closes[i], "adjclose": adjc[i],
             "volume": q[0].get("volume", [None] * len(ts))[i]}
            for i in range(len(ts))
            if closes[i] is not None and q[0].get("volume", [None] * len(ts))[i] is not None
        ]
        if not rows:
            return None
        df = pl.DataFrame(rows).with_columns(
            (pl.from_epoch("date", time_unit="s").dt.date()
             .alias("date"))
        ).unique(subset="date").sort("date")
        df.write_csv(fp)
        time.sleep(FETCH_SLEEP_SECONDS)
        return df
    return None


@dataclass
class PriceParams:
    vol_baseline_days: int = 60
    amihud_baseline_days: int = 60
    down_share_window: int = 10
    down_share_baseline: int = 120
    event_window_days: int = 60
    control_baskets: int = 30
    burst_z_threshold: float = 2.0
    confirm_vol_z: float = 1.0
    confirm_ret_z: float = 0.5
    dist_flag_threshold: float = 2.0


def add_features(df: pl.DataFrame, params: PriceParams = PriceParams()) -> pl.DataFrame:
    """Backward-looking features only: every baseline is shifted by 1 day."""
    df = df.sort("date").with_columns(
        (pl.col("adjclose") / pl.col("adjclose").shift(1) - 1.0).alias("ret")
    )
    vol_mean = pl.col("volume").rolling_mean(params.vol_baseline_days).shift(1)
    vol_std = pl.col("volume").rolling_std(params.vol_baseline_days).shift(1)
    df = df.with_columns(
        ((pl.col("volume") - vol_mean) / (vol_std + 1.0)).alias("vol_z")
    )
    dollar_vol = pl.col("adjclose") * pl.col("volume")
    am = (pl.col("ret").abs() / (dollar_vol + 1.0))
    am_mean = am.rolling_mean(params.amihud_baseline_days).shift(1)
    am_std = am.rolling_std(params.amihud_baseline_days).shift(1)
    df = df.with_columns(((am - am_mean) / (am_std + 1e-15)).alias("amihud_z"))
    up = (pl.col("ret") > 1e-9).cast(pl.Float64)
    down = (pl.col("ret") < -1e-9).cast(pl.Float64)
    df = df.with_columns(
        (up * pl.col("volume")).rolling_sum(params.down_share_window)
        .alias("up_vol_sum"),
        (down * pl.col("volume")).rolling_sum(params.down_share_window)
        .alias("down_vol_sum"),
    )
    df = df.with_columns(
        (pl.col("down_vol_sum") /
         (pl.col("down_vol_sum") + pl.col("up_vol_sum") + 1.0)).alias("down_share")
    )
    mfm = ((pl.col("close") - pl.col("low")) - (pl.col("high") - pl.col("close"))) / (
        pl.col("high") - pl.col("low") + 1e-12
    )
    df = df.with_columns(
        (mfm * pl.col("volume")).rolling_sum(10)
        .alias("cmf_num"),
        pl.col("volume").rolling_sum(10).alias("cmf_den"),
    )
    df = df.with_columns((pl.col("cmf_num") / (pl.col("cmf_den") + 1.0)).alias("cmf_10"))
    return df.drop(["up_vol_sum", "down_vol_sum", "cmf_num", "cmf_den"])


def basket_series(frames: list[pl.DataFrame], params: PriceParams) -> pl.DataFrame:
    """Equal-weight basket aggregation of per-stock features, by date."""
    parts = [f.select("date", "ret", "vol_z", "amihud_z", "down_share", "cmf_10")
             for f in frames if f.height > 0]
    if not parts:
        return pl.DataFrame()
    joined = pl.concat(parts)
    return joined.group_by("date").agg(
        pl.col("ret").mean().alias("ret"),
        pl.col("vol_z").mean().alias("vol_z"),
        pl.col("amihud_z").mean().alias("amihud_z"),
        pl.col("down_share").mean().alias("down_share"),
        pl.col("cmf_10").mean().alias("cmf_10"),
    ).sort("date")


def _window_stats(bs: pl.DataFrame, end_idx: int, window: int) -> dict | None:
    sub = bs.slice(max(0, end_idx - window + 1), end_idx - max(0, end_idx - window + 1) + 1)
    if sub.height < window // 2:
        return None
    cum = (1.0 + sub["ret"].fill_null(0.0)).product() - 1.0
    lead = None
    vz = sub["vol_z"].to_list()
    for i, z in enumerate(vz):
        if z is not None and z >= PriceParams().burst_z_threshold:
            lead = sub.height - 1 - i
            break
    return {
        "window_vol_z": float(sub["vol_z"].drop_nulls().mean() or 0.0),
        "window_amihud_z": float(sub["amihud_z"].drop_nulls().mean() or 0.0),
        "window_cum_ret": float(cum),
        "window_down_share": float(sub["down_share"].drop_nulls().mean() or 0.0),
        "lead_days": lead,
    }


def event_study(clusters: pl.DataFrame, prices: dict[str, pl.DataFrame],
                all_dates: list, params: PriceParams = PriceParams(),
                seed: int = 42) -> pl.DataFrame:
    """For each first-detected cluster-month: basket footprint in the 60 bars
    before T vs random same-size control baskets."""
    import random

    rng = random.Random(seed)
    first = clusters.filter(
        pl.col("as_of_date") == pl.col("first_detected_date")
    ).unique(subset=["cluster_id"])
    tickers_with_data = [t for t, f in prices.items() if f.height > params.vol_baseline_days + 5]
    rows = []
    for rec in first.iter_rows(named=True):
        t_asof = rec["as_of_date"]
        t_end = _to_date(t_asof)
        usable = [d for d in all_dates if d < t_end]
        if not usable:
            continue
        end_idx = len(usable) - 1
        start_idx = max(0, end_idx - params.event_window_days + 1)
        if end_idx - start_idx + 1 < params.event_window_days // 2:
            continue
        window_dates = usable[start_idx:end_idx + 1]

        frames = []
        mapped = 0
        for cusip, issuer in zip(rec["cusips"], rec["issuers"]):
            tick = prices.get(f"{cusip}|{issuer}")
            if tick is None:
                tick = prices.get(issuer)
            if tick is not None:
                frames.append(tick.filter(pl.col("date").is_in(window_dates)))
                mapped += 1
        n_stocks = len(rec["cusips"])
        if mapped < max(2, int(0.5 * n_stocks)) or not frames:
            continue
        bs = basket_series(frames, params)
        stats = _window_stats(bs, len(window_dates) - 1, params.event_window_days)
        if stats is None:
            continue

        ctrl = {k: [] for k in ("window_vol_z", "window_amihud_z", "window_cum_ret", "window_down_share")}
        for _ in range(params.control_baskets):
            sample = rng.sample(tickers_with_data, min(mapped, len(tickers_with_data)))
            cframes = [prices[t].filter(pl.col("date").is_in(window_dates)) for t in sample]
            cb = basket_series(cframes, params)
            cst = _window_stats(cb, len(window_dates) - 1, params.event_window_days)
            if cst:
                for k in ctrl:
                    ctrl[k].append(cst[k])
        if len(ctrl["window_vol_z"]) < 10:
            continue

        def z(key: str) -> float:
            vals = ctrl[key]
            m = sum(vals) / len(vals)
            sd = (sum((v - m) ** 2 for v in vals) / max(1, len(vals) - 1)) ** 0.5
            return (stats[key] - m) / (sd + 1e-9)

        es = {f"es_{k}": z(k) for k in ctrl}
        confirmed = (
            es["es_window_vol_z"] >= params.confirm_vol_z
            and es["es_window_cum_ret"] >= params.confirm_ret_z
        )
        rows.append({
            "as_of_date": t_asof,
            "cluster_id": rec["cluster_id"],
            "n_stocks": n_stocks,
            "n_mapped": mapped,
            **stats,
            **es,
            "price_confirmed": confirmed,
        })
    return pl.DataFrame(rows).sort("as_of_date", "cluster_id") if rows else pl.DataFrame()


def distribution_score(frames: list[pl.DataFrame], params: PriceParams) -> pl.DataFrame:
    """Daily basket distribution score (0-3) for exit warnings.

    +1 when 10-day down-day volume share z > 1.5 (selling concentrated on
    red days), +1 when that share is trending up over 20 days, +1 when price
    drifts up while the money-flow line diverges (rallies not trusted).
    """
    bs = basket_series(frames, params)
    if bs.height < params.down_share_baseline + params.down_share_window + 5:
        return pl.DataFrame()
    ds_mean = pl.col("down_share").rolling_mean(params.down_share_baseline).shift(1)
    ds_std = pl.col("down_share").rolling_std(params.down_share_baseline).shift(1)
    bs = bs.with_columns(
        ((pl.col("down_share") - ds_mean) / (ds_std + 1e-9)).alias("down_share_z")
    )
    bs = bs.with_columns(
        (pl.col("down_share_z").rolling_mean(20) - pl.col("down_share_z")).alias("ds_trend_proxy"),
        pl.col("ret").rolling_sum(20).alias("ret_20"),
        pl.col("cmf_10").rolling_mean(10).alias("cmf_10_mean"),
    )
    bs = bs.with_columns(
        (pl.col("down_share_z") > 1.5).cast(pl.Int32).alias("c1"),
        (pl.col("down_share_z") > pl.col("down_share_z").shift(20)).cast(pl.Int32).alias("c2"),
        ((pl.col("ret_20") > 0) & (pl.col("cmf_10_mean") < 0)).cast(pl.Int32).alias("c3"),
    )
    bs = bs.with_columns(
        (pl.col("c1") + pl.col("c2") + pl.col("c3")).alias("dist_score")
    ).drop(["c1", "c2", "c3", "ds_trend_proxy", "ret_20", "cmf_10_mean"])
    return bs.filter(pl.col("dist_score").is_not_null())


def live_exits(clusters: pl.DataFrame, prices: dict[str, pl.DataFrame],
               params: PriceParams = PriceParams()) -> pl.DataFrame:
    """Distribution scores for clusters active at the latest eval month."""
    latest = clusters["as_of_date"].max()
    active = clusters.filter(pl.col("as_of_date") == latest)
    rows = []
    for rec in active.iter_rows(named=True):
        frames = [prices[f"{c}|{i}"] for c, i in zip(rec["cusips"], rec["issuers"])
                  if f"{c}|{i}" in prices]
        if len(frames) < max(2, int(0.5 * rec["n_stocks"])):
            continue
        ds = distribution_score(frames, params)
        if ds.height == 0:
            continue
        rows.append(ds.select(
            "date", "down_share_z", "dist_score"
        ).with_columns(
            pl.lit(rec["cluster_id"]).alias("cluster_id"),
            pl.lit(latest).alias("as_of_date"),
        ))
    if not rows:
        return pl.DataFrame()
    return pl.concat(rows).sort("date", "cluster_id")


def _to_date(s: str):
    from datetime import date as _d

    parts = str(s).split("-")
    return _d(int(parts[0]), int(parts[1]), int(parts[2]))


def build_prices(clusters: pl.DataFrame, start: str, end: str) -> dict[str, pl.DataFrame]:
    """Fetch prices for every issuer appearing in any cluster; keyed 'cusip|issuer'."""
    mapper = TickerMapper()
    pairs = clusters.explode(["cusips", "issuers"]).select(
        "cusips", "issuers"
    ).unique().sort("issuers")
    prices: dict[str, pl.DataFrame] = {}
    total = pairs.height
    for i, rec in enumerate(pairs.iter_rows(named=True)):
        issuer = rec["issuers"]
        key = f"{rec['cusips']}|{issuer}"
        ticker = mapper.match(issuer)
        if not ticker:
            continue
        try:
            df = fetch_daily(ticker, start, end)
        except Exception:
            continue
        if df is None or df.height < 100:
            continue
        prices[key] = add_features(df, PriceParams())
        if (i + 1) % 25 == 0:
            print(f"  prices {i + 1}/{total} issuers, {len(prices)} fetched")
    return prices


def main() -> None:
    ap = argparse.ArgumentParser(description="Price radar: early warning + exits")
    ap.add_argument("--mode", choices=["run", "event-study", "exits"], default="run")
    ap.add_argument("--start", default="2019-06-01")
    ap.add_argument("--end", default="2026-12-31")
    args = ap.parse_args()

    clusters = pl.read_parquet(OUTPUT_DIR / "monthly_clusters.parquet")
    OUTPUT_DIR.mkdir(exist_ok=True)

    if args.mode in ("run", "event-study"):
        print("building ticker map + fetching prices...")
        prices = build_prices(clusters, args.start, args.end)
        print(f"fetched {len(prices)} cluster stocks")

        import polars.selectors as cs  # noqa: F401

        all_dates = sorted({d for f in prices.values() for d in f["date"].to_list()})
        print(f"event study on {all_dates and len(all_dates)} trading days...")
        es = event_study(clusters, prices, all_dates)
        if es.height:
            es.write_parquet(OUTPUT_DIR / "price_event_study.parquet")
            n_conf = es["price_confirmed"].sum()
            leads = es["lead_days"].drop_nulls()
            print(f"event study: {es.height} first-detections, "
                  f"{n_conf} price-confirmed ({100.0 * n_conf / es.height:.0f}%)")
            if leads.len():
                print(f"median lead time vs 13F eval: {leads.median():.0f} days "
                      f"(mean {leads.mean():.0f})")
            print(es.sort("es_window_vol_z", descending=True).head(12))

    if args.mode in ("run", "exits"):
        if args.mode == "exits":
            print("building ticker map + fetching prices...")
            prices = build_prices(clusters, args.start, args.end)
            print(f"fetched {len(prices)} cluster stocks")
        lx = live_exits(clusters, prices)
        if lx.height:
            lx.write_parquet(OUTPUT_DIR / "price_exits.parquet")
            latest = lx.filter(pl.col("date") == lx["date"].max())
            flagged = latest.filter(pl.col("dist_score") >= PriceParams().dist_flag_threshold)
            print(f"live exits: {latest.height} active clusters scored on {lx['date'].max()}, "
                  f"{flagged.height} flagged dist_score >= {PriceParams().dist_flag_threshold}")
            print(latest.sort("dist_score", descending=True))


if __name__ == "__main__":
    main()

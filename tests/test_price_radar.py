"""Proofs for the price-based early-warning and exit layer."""

import math
from datetime import date, timedelta

import polars as pl
import pytest

from price_radar import (
    PriceParams,
    TickerMapper,
    add_features,
    basket_series,
    distribution_score,
    event_study,
    fetch_daily,
)


def _trading_days(n: int, start: date = date(2024, 1, 1)) -> list[date]:
    days, d = [], start
    while len(days) < n:
        if d.weekday() < 5:
            days.append(d)
        d += timedelta(days=1)
    return days


def _next_trading_day(d: date) -> date:
    d += timedelta(days=1)
    while d.weekday() >= 5:
        d += timedelta(days=1)
    return d


def _ohlc(days: list[date], prices: list[float], volumes: list[float],
          up_mask: list[bool] | None = None) -> pl.DataFrame:
    highs = [p * 1.01 for p in prices]
    lows = [p * 0.99 for p in prices]
    return pl.DataFrame({
        "date": days,
        "open": prices,
        "high": highs,
        "low": lows,
        "close": prices,
        "adjclose": prices,
        "volume": volumes,
    })


def _base_series(n: int, price: float = 100.0, vol: float = 1_000_000.0):
    days = _trading_days(n)
    return days, [price] * n, [vol] * n


def test_features_no_lookahead():
    """Features on day k must be byte-identical whether or not later data exists."""
    days, prices, vols = _base_series(260)
    full = add_features(_ohlc(days, prices, vols))
    k = 200
    truncated = add_features(_ohlc(days[:k + 1], prices[:k + 1], vols[:k + 1]))
    cols = ["date", "vol_z", "amihud_z", "down_share", "cmf_10"]
    a = full.filter(pl.col("date") <= days[k]).select(cols)
    b = truncated.select(cols)
    assert a.equals(b), "features at day k changed when future rows were removed"


def test_accumulation_footprint_detected():
    """4x volume with rising price for a month -> high vol_z, positive return."""
    n_quiet, n_burst = 200, 30
    days, prices, vols = _base_series(n_quiet + n_burst)
    for i in range(n_burst):
        prices[n_quiet + i] = 100.0 * (1.0 + 0.004 * (i + 1))
        vols[n_quiet + i] = 4_000_000.0
    f = add_features(_ohlc(days, prices, vols))
    burst = f.tail(n_burst)
    assert burst["vol_z"].max() > 2.0
    assert burst["ret"].sum() > 0.05


def test_distribution_detected():
    """Heavy volume concentrated on down days -> down_share spikes, price falls."""
    n_quiet, n_dist = 220, 15
    days, prices, vols = _base_series(n_quiet + n_dist)
    for i in range(n_dist):
        prices[n_quiet + i] = 100.0 * (1.0 - 0.005 * (i + 1))
        vols[n_quiet + i] = 5_000_000.0
    f = add_features(_ohlc(days, prices, vols))
    tail = f.tail(n_dist)
    assert tail["down_share"].max() > 0.8
    assert tail["ret"].sum() < -0.05
    ds = distribution_score([f], PriceParams(down_share_baseline=120))
    assert ds.height > 0
    assert ds["dist_score"].max() >= 1


def test_event_study_window_ends_at_t_minus_1():
    """The event-study basket stats must ignore data from T onward (T-1 firewall)."""
    params = PriceParams(event_window_days=40, control_baskets=12)
    days, prices, vols = _base_series(160)
    f = add_features(_ohlc(days, prices, vols))

    clusters = pl.DataFrame({
        "as_of_date": ["2024-08-30"], "first_detected_date": ["2024-08-30"],
        "cluster_id": ["CLU-T"], "n_stocks": [2],
        "cusips": [["000000001", "000000002"]],
        "issuers": [["TEST STOCK", "TEST STOCK B"]],
        "mean_burst_z": [3.0], "total_funds": [10], "density": [0.5], "strength": [0.5],
    })
    all_dates = days + [_next_trading_day(days[-1])]
    t_asof = str(all_dates[-1])
    clusters = pl.DataFrame({
        "as_of_date": [t_asof], "first_detected_date": [t_asof],
        "cluster_id": ["CLU-T"], "n_stocks": [2],
        "cusips": [["000000001", "000000002"]],
        "issuers": [["TEST STOCK", "TEST STOCK B"]],
        "mean_burst_z": [3.0], "total_funds": [10], "density": [0.5], "strength": [0.5],
    })
    px = {"000000001|TEST STOCK": f, "000000002|TEST STOCK B": f}
    es_full = event_study(clusters, px, all_dates, params)

    fut_days = all_dates + [
        _next_trading_day(all_dates[-1]),
        _next_trading_day(_next_trading_day(all_dates[-1])),
    ]
    fut_prices = prices + [999.0] * (len(fut_days) - len(prices))
    fut_vols = vols + [99_000_000.0] * (len(fut_days) - len(vols))
    f_fut = add_features(_ohlc(fut_days, fut_prices, fut_vols))
    es_fut = event_study(
        clusters,
        {"000000001|TEST STOCK": f_fut, "000000002|TEST STOCK B": f_fut},
        fut_days, params,
    )
    assert es_full.height == 1 and es_fut.height == 1
    cols = ["window_vol_z", "window_amihud_z", "window_cum_ret", "window_down_share"]
    assert es_full.select(cols).equals(es_fut.select(cols))


def test_basket_series_is_equal_weight_mean():
    days = _trading_days(90)
    a = add_features(_ohlc(days, [100.0] * 90, [1_000_000.0] * 90))
    b = add_features(_ohlc(days, [50.0] * 90, [3_000_000.0] * 90))
    bs = basket_series([a, b], PriceParams())
    assert bs.height == 90
    k = 80
    assert a["vol_z"][k] is not None and b["vol_z"][k] is not None
    assert bs["vol_z"][k] == pytest.approx(
        (a["vol_z"][k] + b["vol_z"][k]) / 2
    )


def test_ticker_map_matches_and_rejects():
    mapper = TickerMapper()
    assert mapper.match("NVIDIA CORP") == "NVDA"
    assert mapper.match("Adobe Inc.") == "ADBE"
    assert mapper.match("ADVANCED MICRO DEVICES INC") == "AMD"
    assert mapper.match("Zqxwv Nothing Corp") is None
    hit = mapper.match("AT&T INC")
    assert hit is not None and not hit.endswith(("-PC", "-PA", "-PB"))


def test_fetch_daily_cache_roundtrip(tmp_path):
    df = _ohlc(_trading_days(30), [100.0] * 30, [1000.0] * 30)
    (tmp_path / "TESTT.csv").write_text(df.write_csv())
    cached = fetch_daily("TESTT", "2024-01-01", "2024-02-15", cache_dir=tmp_path)
    assert cached is not None and cached.height == 30
    assert cached["date"].to_list() == sorted(cached["date"].to_list())

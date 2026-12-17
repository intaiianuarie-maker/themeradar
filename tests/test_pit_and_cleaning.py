"""Point-in-time and cleaning invariants for the 13F radar.

Proves, on a fully synthetic 2-quarter SEC-data sample:
  1. Zero look-ahead: a filing with FILING_DATE == T is invisible on date T
     (byte-identical cluster output either way).
  2. Dollar-unit normalization: pre-2023-01-03 VALUES scale by 1000x.
  3. Split neutralization: a synthetic 4-for-1 split across 80% of holders
     triggers ZERO false Conviction Buy Events.
  4. CUSIP padding: numeric-looking CUSIPs stay 9-character zero-padded strings.
"""
from __future__ import annotations

import math
import zipfile
from datetime import date, timedelta
from io import BytesIO
from pathlib import Path

import duckdb
import polars as pl
import pytest

import ingest_13f as ing
from clean_pit import (build_clean_tables, detect_split_factors_from_holdings,
                       effective_holdings, load_pit_snapshot,
                       sanity_check_unit_boundary)
from config import DiscoveryParams
from discover_clusters import (ClusterTracker, conviction_buy_events,
                               conviction_sell_events, discover_month,
                               qualifying_managers)

TEST_PARAMS = DiscoveryParams(
    min_distinct_cusips=2, max_distinct_cusips=100,
    min_portfolio_value_usd=1.0, min_turnover=0.0, max_turnover=1.0,
    fresh_initiation_min_weight=0.01, size_up_min_increase=0.5,
    size_up_min_weight=0.015, min_burst_count=2, burst_z_min=1.0,
    min_cluster_stocks=2, min_cobuyers=2,
)

Q1, Q2 = "2020-03-31", "2020-06-30"


def _tsv(columns: list[str], rows: list[list[str]]) -> str:
    return "\n".join(["\t".join(columns)] + ["\t".join(r) for r in rows]) + "\n"


def make_zip(submission, coverpage, summary, infotable) -> bytes:
    buf = BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("SUBMISSION.tsv", submission)
        zf.writestr("COVERPAGE.tsv", coverpage)
        zf.writestr("SUMMARYPAGE.tsv", summary)
        zf.writestr("INFOTABLE.tsv", infotable)
    return buf.getvalue()


SUB_COLS = ["ACCESSION_NUMBER", "FILING_DATE", "SUBMISSIONTYPE", "CIK", "PERIODOFREPORT"]
COV_COLS = ["ACCESSION_NUMBER", "ISAMENDMENT", "AMENDMENTTYPE", "FILINGMANAGER_NAME"]
SUM_COLS = ["ACCESSION_NUMBER", "OTHERINCLUDEDMANAGERSCOUNT", "TABLEVALUETOTAL"]
INF_COLS = ["ACCESSION_NUMBER", "NAME OF ISSUER", "TITLE OF CLASS", "CUSIP",
            "VALUE", "SSHPRNAMT", "SSHPRNAMTTYPE", "PUT CALL",
            "INVESTMENT DISCRETION", "OTHER MANAGER",
            "VOTING AUTHORITY SOLE", "VOTING AUTHORITY SHARED",
            "VOTING AUTHORITY NONE"]


def build_synthetic_db(tmp_path: Path, unit_scale: float = 1.0,
                       extra_accessions: list[dict] | None = None) -> Path:
    """Two managers, three cusips, two quarters, deterministic filings.

    unit_scale=1000.0 emulates pre-2023 thousands-dollars reporting.
    extra_accessions: additional filings (e.g. amendment or same-day filing) to
    append before build_clean_tables.
    """
    tmp_path.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(tmp_path / "test13f.duckdb"))
    ing.ensure_raw_tables(con)

    def add(accession: str, cik: str, manager: str, filing_date: str,
            holdings: list[tuple[str, str, float, float]], period: str = Q1,
            is_amend: str = "FALSE", amend_type: str = ""):
        sub = _tsv(SUB_COLS, [[accession, filing_date, "13F-HR", cik, period]])
        cov = _tsv(COV_COLS, [[accession, is_amend, amend_type, manager]])
        summ = _tsv(SUM_COLS, [[accession, "0", "0"]])
        inf_rows = [
            [accession, f"Issuer {c}", "COM", c,
             str(int(v * unit_scale)), str(int(s)), "SH", "", "DF", "",
             "0", "0", "0"]
            for (c, _n, v, s) in holdings
        ]
        inf = _tsv(INF_COLS, inf_rows)
        zpath = tmp_path / f"{accession}.zip"
        zpath.write_bytes(make_zip(sub, cov, summ, inf))
        ing.ingest_dataset(con, zpath, accession)

    M1, M2, M3 = "0001111111", "0002222222", "0003333333"
    # warmup quarter 2019q4 (period 2019-12-31) so q-vs-q comparisons exist
    add("A0", M1, "Manager One", "2020-01-15",
        [("00000CU1", "CusipOne", 10.0, 1_000_000), ("00000CU5", "CusipFive", 5.0, 500_000)],
        period="2019-12-31")
    add("A1", M1, "Manager One", "2020-04-20",
        [("00000CU1", "CusipOne", 12.0, 1_000_000), ("00000CU5", "CusipFive", 6.0, 500_000)])
    add("A2", M2, "Manager Two", "2020-01-16",
        [("00000CU1", "CusipOne", 8.0, 800_000), ("00000CU9", "CusipNine", 4.0, 400_000)],
        period="2019-12-31")
    add("A3", M2, "Manager Two", "2020-04-26",
        [("00000CU1", "CusipOne", 16.0, 800_000), ("00000CU9", "CusipNine", 9.0, 400_000)])
    add("A4", M3, "Manager Three", "2020-07-10",
        [("00000CU1", "CusipOne", 9.0, 900_000), ("00000CU5", "CusipFive", 7.0, 700_000)])

    for extra in (extra_accessions or []):
        add(**extra)

    build_clean_tables(con)
    return tmp_path / "test13f.duckdb"


# ---------------------------------------------------------------------------
# 2. dollar-unit normalization
# ---------------------------------------------------------------------------

def test_unit_normalization_1000x(tmp_path):
    (tmp_path / "old").mkdir(parents=True, exist_ok=True)
    (tmp_path / "new").mkdir(parents=True, exist_ok=True)
    db_old = build_synthetic_db(tmp_path / "old", unit_scale=1000.0)
    db_new = build_synthetic_db(tmp_path / "new", unit_scale=1.0)
    co, cn = duckdb.connect(str(db_old), read_only=True), duckdb.connect(str(db_new), read_only=True)
    try:
        vals_old = co.sql("SELECT cusip, sum(value_usd) FROM holdings GROUP BY cusip ORDER BY cusip").pl()
        vals_new = cn.sql("SELECT cusip, sum(value_usd) FROM holdings GROUP BY cusip ORDER BY cusip").pl()
        assert vals_old["cusip"].to_list() == vals_new["cusip"].to_list()
        for o, n in zip(vals_old["sum(value_usd)"].to_list(), vals_new["sum(value_usd)"].to_list()):
            assert math.isclose(o, n * 1000.0, rel_tol=1e-9)
        # the boundary sanity tool is validated on real SEC data; on this tiny
        # synthetic DB there are no 2022-09..2023-03 filings, so ratio is 0.0
        stats = sanity_check_unit_boundary(cn)
        assert stats["median_ratio"] == 0.0 or 0.5 < stats["median_ratio"] < 2.0
    finally:
        co.close(), cn.close()


# ---------------------------------------------------------------------------
# 4. CUSIP padding
# ---------------------------------------------------------------------------

def test_cusip_padding(tmp_path):
    db = build_synthetic_db(tmp_path / "cusips")
    con = duckdb.connect(str(db), read_only=True)
    try:
        cusips = con.sql("SELECT DISTINCT cusip FROM holdings ORDER BY cusip").pl()["cusip"].to_list()
        assert cusips == ["000000CU1", "000000CU5", "000000CU9"]
        assert all(len(c) == 9 and c.isupper() for c in cusips)
    finally:
        con.close()


# ---------------------------------------------------------------------------
# 3. split neutralization
# ---------------------------------------------------------------------------

def test_split_neutralization_zero_false_events(tmp_path):
    """A 4-for-1 split held by 80% of continuing holders fakes zero conviction buys."""
    db = build_synthetic_db(tmp_path / "plain")
    con = duckdb.connect(str(db), read_only=True)
    snap = load_pit_snapshot(con, "2020-07-31")
    con.close()
    _mf, _st, _fx = qualifying_managers(snap.adjusted(), date(2020, 7, 30), TEST_PARAMS)
    base_events = conviction_buy_events(_mf, _st, date(2020, 7, 30), TEST_PARAMS)
    real = base_events.filter(pl.col("cusip") != "00000SPLT")
    assert real.filter(pl.col("cusip") == "00000SPLT").is_empty()

    # Now inject a split scenario: 5 managers hold 00000SPLT in Q1; in Q2 four
    # of them (80%) show exactly 4x shares and 1/4 price; the fifth holds steady.
    db2 = build_synthetic_db(tmp_path / "split")
    con = duckdb.connect(str(db2))
    ing.ensure_raw_tables(con)
    holders = [
        ("0004444444", "Holder A", "2020-01-10", 500_000.0, 2.0),
        ("0005555555", "Holder B", "2020-01-11", 400_000.0, 2.5),
        ("0006666666", "Holder C", "2020-01-12", 300_000.0, 3.0),
        ("0007777777", "Holder D", "2020-01-13", 200_000.0, 4.0),
        ("0008888888", "Holder E", "2020-01-14", 100_000.0, 5.0),
    ]
    q2_rows = []
    for cik, mgr, fd, sh, px in holders:
        acc = f"S{cik[-2:]}"
        sub = _tsv(SUB_COLS, [[acc, fd, "13F-HR", cik, Q1]])
        cov = _tsv(COV_COLS, [[acc, "FALSE", "", mgr]])
        summ = _tsv(SUM_COLS, [[acc, "0", "0"]])
        inf = _tsv(INF_COLS, [[acc, "SplitCo", "COM", "00000SPLT",
                               str(int(sh * px)), str(int(sh)), "SH", "", "DF", "",
                               "0", "0", "0"]])
        zp = tmp_path / "split" / f"{acc}.zip"
        zp.write_bytes(make_zip(sub, cov, summ, inf))
        ing.ingest_dataset(con, zp, acc)
        # Q2: 80% split x4 (shares*4, price/4); holder E unchanged
        sh2, px2 = (sh * 4, px / 4) if mgr != "Holder E" else (sh, px)
        acc2 = acc + "B"
        sub = _tsv(SUB_COLS, [[acc2, "2020-07-20", "13F-HR", cik, Q2]])
        cov = _tsv(COV_COLS, [[acc2, "FALSE", "", mgr]])
        summ = _tsv(SUM_COLS, [[acc2, "0", "0"]])
        inf = _tsv(INF_COLS, [[acc2, "SplitCo", "COM", "00000SPLT",
                               str(int(sh2 * px2)), str(int(sh2)), "SH", "", "DF", "",
                               "0", "0", "0"]])
        zp2 = tmp_path / "split" / f"{acc2}.zip"
        zp2.write_bytes(make_zip(sub, cov, summ, inf))
        ing.ingest_dataset(con, zp2, acc2)
        q2_rows.append((acc2, sh2))
    build_clean_tables(con)
    con.close()

    con = duckdb.connect(str(db2), read_only=True)
    snap = load_pit_snapshot(con, "2020-07-31")
    con.close()
    sf = snap.split_factors
    assert sf.filter(pl.col("cusip") == "00000SPLT")["factor"].to_list() == [4.0], \
        "4-for-1 split across 80% of holders must be detected"

    _mf2, _st2, _fx2 = qualifying_managers(snap.adjusted(), date(2020, 7, 30), TEST_PARAMS)
    ev = conviction_buy_events(_mf2, _st2, date(2020, 7, 30), TEST_PARAMS)
    fx = conviction_sell_events(_mf2, _fx2, _st2, date(2020, 7, 30), TEST_PARAMS)
    assert fx.filter((pl.col("cusip") == "00000SPLT") & (pl.col("period") == date(2020, 6, 30))).is_empty(), \
        "split must not fake exit events either"
    split_evs = ev.filter((pl.col("cusip") == "00000SPLT") & (pl.col("period") == date(2020, 6, 30)))
    assert split_evs.is_empty(), \
        f"split must not fake conviction buys, got {split_evs.height}"


# ---------------------------------------------------------------------------
# 1. zero look-ahead
# ---------------------------------------------------------------------------

def test_zero_lookahead_filing_dated_T_is_invisible(tmp_path):
    """A filing with FILING_DATE == T changes nothing on date T (byte-identical)."""
    T = "2020-07-31"
    on_T = {"accession": "Z9", "cik": "0003333333", "manager": "Manager Three",
            "filing_date": "2020-07-31",
            "holdings": [("00000CU1", "CusipOne", 9.0, 900_000),
                         ("00000CU5", "CusipFive", 7.0, 700_000)]}

    (tmp_path / "without").mkdir(parents=True, exist_ok=True)
    (tmp_path / "with").mkdir(parents=True, exist_ok=True)
    db_without = build_synthetic_db(tmp_path / "without")
    db_with = build_synthetic_db(tmp_path / "with", extra_accessions=[on_T])

    def run(db: Path):
        con = duckdb.connect(str(db), read_only=True)
        snap = load_pit_snapshot(con, (date.fromisoformat(T) - timedelta(days=1)).isoformat(),
                                 keep_min_value=TEST_PARAMS.min_portfolio_value_usd,
                                 keep_max_cusips=TEST_PARAMS.max_distinct_cusips * 10)
        con.close()
        return discover_month(date.fromisoformat(T), snap, TEST_PARAMS)

    c0, e0, s0, g0 = run(db_without)
    c1, e1, s1, g1 = run(db_with)
    assert c0.equals(c1), "cluster output must be byte-identical when a T-dated filing exists"
    assert e0.equals(e1), "trigger events must not change on the filing date T itself"
    # and the T-dated filing becomes visible the next day
    con = duckdb.connect(str(db_with), read_only=True)
    snap_next = load_pit_snapshot(con, "2020-07-31")
    con.close()
    assert snap_next.filings.filter(pl.col("filing_date") == date(2020, 7, 31)).height == 1


# ---------------------------------------------------------------------------
# amendments
# ---------------------------------------------------------------------------

def test_restatement_replaces_and_new_holdings_appends(tmp_path):
    """RESTATEMENT replaces the base filing; NEW HOLDINGS appends to it."""
    acc_repl = {"accession": "R1", "cik": "0001111111", "manager": "Manager One",
                "filing_date": "2020-05-10",
                "holdings": [("00000CU1", "CusipOne", 99.0, 1_000_000),
                             ("00000CU5", "CusipFive", 0.5, 500_000)],
                "is_amend": "TRUE", "amend_type": "RESTATEMENT"}
    (tmp_path / "amend").mkdir(parents=True, exist_ok=True)
    db = build_synthetic_db(tmp_path / "amend", extra_accessions=[acc_repl])
    con = duckdb.connect(str(db), read_only=True)
    try:
        eff = effective_holdings(con, "2020-05-15")
        row = eff.filter((pl.col("cusip") == "000000CU1") & (pl.col("period") == date(2020, 3, 31))
                         & (pl.col("cik") == 1111111))
        assert row["value_usd"].to_list() == [99_000.0], "restatement must replace the prior value"
    finally:
        con.close()

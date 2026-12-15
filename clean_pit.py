"""Point-in-time cleaning layer: raw TSVs -> clean, T-1-firewalled holdings.

Key invariants:
  - Dollar-unit normalization at the 2023-01-03 SEC cutoff.
  - CUSIP is always an uppercase, zero-padded 9-character string.
  - Equity-only filter: PUTCALL empty AND SSHPRNAMTTYPE == 'SH'.
  - Amendment scope: RESTATEMENT replaces, NEW HOLDINGS appends.
  - visibility is keyed on FILING_DATE only (never PERIODOFREPORT).
  - Automatic stock-split neutralization executed inside DuckDB.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date

import duckdb
import polars as pl

from config import UNIT_CUTOFF

LOG = logging.getLogger(__name__)

SPLIT_RATIO_TOL = 0.02
SPLIT_HOLDER_THRESHOLD = 0.70
CLEAN_MULTIPLES = [2, 3, 4, 5, 10, 20]

PLAUSIBLE_NAME = (
    "nameofissuer IS NOT NULL AND length(trim(nameofissuer)) >= 4 "
    "AND regexp_full_match(ltrim(nameofissuer), '[A-Za-z][A-Za-z0-9&.,()'' /-]*')"
)


# ---------------------------------------------------------------------------
# clean table construction
# ---------------------------------------------------------------------------

def build_clean_tables(con: duckdb.DuckDBPyConnection) -> None:
    """Build filing_index and holdings from the raw tables (idempotent)."""
    con.execute("SET threads = 2")

    con.execute("DROP TABLE IF EXISTS filing_index")
    con.execute("""
        CREATE TABLE filing_index AS
        WITH sub AS (
            SELECT
                accession,
                min(cik) AS cik_raw,
                min(filing_date) AS filing_date_raw,
                min(period) AS period_raw
            FROM raw_submissions
            WHERE accession IS NOT NULL AND accession <> ''
            GROUP BY accession
        ),
        cov AS (
            SELECT
                accession,
                min(manager_name) AS manager_name,
                max(is_amendment) AS is_amendment_raw,
                min(amendment_type) AS amendment_type_raw
            FROM raw_coverpage
            WHERE accession IS NOT NULL AND accession <> ''
            GROUP BY accession
        )
        SELECT
            s.accession,
            lpad(coalesce(s.cik_raw, ''), 10, '0') AS cik_padded,
            try_cast(replace(s.cik_raw, '^0+', '') AS BIGINT) AS cik,
            trim(c.manager_name) AS manager_name,
            coalesce(
                try_strptime(s.filing_date_raw, '%d-%b-%Y'),
                try_strptime(s.filing_date_raw, '%Y-%m-%d'),
                try_strptime(s.filing_date_raw, '%m/%d/%Y')
            )::DATE AS filing_date,
            coalesce(
                try_strptime(s.period_raw, '%d-%b-%Y'),
                try_strptime(s.period_raw, '%Y-%m-%d'),
                try_strptime(s.period_raw, '%m/%d/%Y')
            )::DATE AS period,
            (upper(coalesce(c.is_amendment_raw, '')) IN ('Y', 'YES', 'TRUE', 'T', '1')) AS is_amendment,
            upper(coalesce(c.amendment_type_raw, '')) AS amendment_type,
            upper(coalesce(c.amendment_type_raw, '')) LIKE '%RESTATEMENT%' AS is_restatement,
            upper(coalesce(c.amendment_type_raw, '')) LIKE '%NEW HOLDING%' AS is_new_holdings
        FROM sub s
        JOIN cov c USING (accession)
        WHERE coalesce(
                try_strptime(s.filing_date_raw, '%d-%b-%Y'),
                try_strptime(s.filing_date_raw, '%Y-%m-%d'),
                try_strptime(s.filing_date_raw, '%m/%d/%Y')
              ) IS NOT NULL
          AND coalesce(
                try_strptime(s.period_raw, '%d-%b-%Y'),
                try_strptime(s.period_raw, '%Y-%m-%d'),
                try_strptime(s.period_raw, '%m/%d/%Y')
              ) IS NOT NULL
    """)

    con.execute("DROP TABLE IF EXISTS holdings")
    con.execute(f"""
        CREATE TABLE holdings AS
        WITH it AS (
            SELECT
                accession,
                upper(lpad(trim(cusip), 9, '0')) AS cusip,
                nameofissuer,
                titleofclass,
                try_cast(value AS DOUBLE) AS value_raw,
                try_cast(shares AS DOUBLE) AS shares_raw,
                upper(coalesce(putcall, '')) AS putcall,
                upper(coalesce(sshprnamttype, '')) AS sshprnamttype
            FROM raw_infotable
            WHERE cusip IS NOT NULL AND length(trim(cusip)) >= 6
        ),
        unit_norm AS (
            SELECT
                it.accession,
                it.cusip,
                min(it.nameofissuer) AS nameofissuer,
                min(it.titleofclass) AS titleofclass,
                CASE WHEN f.filing_date < DATE '{UNIT_CUTOFF.isoformat()}'
                     THEN it.value_raw * 1000.0 ELSE it.value_raw END AS value_usd,
                it.shares_raw AS shares,
                it.putcall,
                it.sshprnamttype
            FROM it
            JOIN filing_index f USING (accession)
            WHERE it.putcall = ''
              AND it.sshprnamttype = 'SH'
            GROUP BY it.accession, it.cusip, f.filing_date,
                     it.value_raw, it.shares_raw, it.putcall, it.sshprnamttype
        )
        SELECT
            accession,
            cusip,
            min(nameofissuer) AS nameofissuer,
            min(titleofclass) AS titleofclass,
            sum(value_usd) AS value_usd,
            sum(shares) AS shares
        FROM unit_norm
        GROUP BY accession, cusip
    """)


def _has_col(con: duckdb.DuckDBPyConnection, table: str, col: str) -> bool:
    cols = [r[0] for r in con.execute(
        f"SELECT column_name FROM information_schema.columns WHERE table_name = '{table}'"
    ).fetchall()]
    return col in cols


def sanity_check_unit_boundary(con: duckdb.DuckDBPyConnection) -> dict[str, float]:
    """Median implied-price ratio across the 2023-01-03 unit-change boundary.

    A value anywhere near 1000x would mean the unit normalization is wrong.
    """
    q = f"""
        WITH px AS (
            SELECT
                CASE WHEN f.filing_date < DATE '{UNIT_CUTOFF.isoformat()}'
                     THEN 'pre' ELSE 'post' END AS side,
                h.value_usd / NULLIF(h.shares, 0) AS price
            FROM holdings h
            JOIN filing_index f USING (accession)
            WHERE h.shares > 0 AND f.filing_date BETWEEN DATE '2022-09-01' AND DATE '2023-03-31'
        )
        SELECT
            (SELECT median(price) FROM px WHERE side = 'post') /
            NULLIF((SELECT median(price) FROM px WHERE side = 'pre'), 0) AS median_ratio
    """
    row = con.sql(q).fetchall()
    ratio = float(row[0][0] or 0.0)
    stats = {"median_ratio": ratio, "unit_ok": 1.0 if 0.5 < ratio < 2.0 else 0.0}
    LOG.info("unit-boundary sanity check: %s", stats)
    return stats


# ---------------------------------------------------------------------------
# point-in-time snapshot
# ---------------------------------------------------------------------------

def visible_filings(con: duckdb.DuckDBPyConnection, as_of_date: str) -> pl.DataFrame:
    """All filings with FILING_DATE <= as_of_date (the strict T-1 firewall)."""
    return con.sql(f"""
        SELECT accession, cik, manager_name, filing_date, period,
               is_amendment, amendment_type, is_restatement, is_new_holdings
        FROM filing_index
        WHERE filing_date <= DATE '{as_of_date}'
        ORDER BY cik, period, filing_date
    """).pl()


def filing_scope(
    con: duckdb.DuckDBPyConnection, as_of_date: str, period_floor: str | None
) -> pl.DataFrame:
    """Effective accession per (cik, period) as of as_of_date.

    RESTATEMENT amendments replace the prior filing; NEW HOLDINGS amendments
    are additive on top of the base filing (only when filed on/after it).
    """
    floor_clause = f"AND f.period >= DATE '{period_floor}'" if period_floor else ""
    q = f"""
        WITH ordered AS (
            SELECT
                accession, cik, period, filing_date,
                is_restatement, is_new_holdings,
                max(is_restatement) OVER (PARTITION BY cik, period) AS rest_exists,
                row_number() OVER (
                    PARTITION BY cik, period
                    ORDER BY is_restatement DESC, filing_date DESC, accession DESC
                ) AS rn_rest
            FROM filing_index f
            WHERE f.filing_date <= DATE '{as_of_date}' {floor_clause}
        )
        SELECT accession, cik, period FROM ordered
        WHERE (rest_exists AND is_restatement AND rn_rest = 1)
           OR (NOT rest_exists)
    """
    return con.sql(q).pl()


def effective_holdings(
    con: duckdb.DuckDBPyConnection, as_of_date: str, period_floor: str | None = None,
    keep_min_value: float | None = None, keep_max_cusips: int | None = None,
) -> pl.DataFrame:
    """Effective PIT holdings per (cik, period, cusip), aggregated across managers.

    `public_date` is the latest FILING_DATE that contributed to the state.
    Optional pruning keeps only manager-quarters plausibly qualifying under
    Step 1 (plus their prior quarters) — a pure memory optimization that
    provably cannot remove any qualifying manager or its q-1 comparison frame.
    """
    scope = filing_scope(con, as_of_date, period_floor)
    con.register("scope_view", scope)
    q = f"""
        WITH eff AS (
            SELECT
                h.cusip,
                s.cik,
                s.period,
                max(f.filing_date) AS public_date,
                sum(h.value_usd) AS value_usd,
                sum(h.shares) AS shares
            FROM holdings h
            JOIN filing_index f ON f.accession = h.accession
            JOIN scope_view s ON s.accession = h.accession
            WHERE f.filing_date <= DATE '{as_of_date}'
            GROUP BY h.cusip, s.cik, s.period
        )
        SELECT * FROM eff
    """
    if keep_min_value is not None and keep_max_cusips is not None:
        q = f"""
            WITH eff2 AS ({q}),
            pair AS (
                SELECT cik, period, count(*) AS n, sum(value_usd) AS tv
                FROM eff2 GROUP BY cik, period
            ),
            keep0 AS (
                SELECT cik, period FROM pair
                WHERE tv >= {keep_min_value} AND n <= {keep_max_cusips}
            ),
            keep AS (
                SELECT cik, period FROM keep0
                UNION
                SELECT p.cik, p.period FROM pair p
                WHERE EXISTS (
                    SELECT 1 FROM keep0 k
                    WHERE k.cik = p.cik
                      AND k.period BETWEEN p.period + INTERVAL 60 DAY
                                       AND p.period + INTERVAL 120 DAY
                )
            )
            SELECT e.* FROM eff2 e
            WHERE EXISTS (SELECT 1 FROM keep k WHERE k.cik = e.cik AND k.period = e.period)
        """
    return con.sql(q).pl()


def detect_split_factors_from_holdings(
    con: duckdb.DuckDBPyConnection, eff: pl.DataFrame
) -> pl.DataFrame:
    """Split detection inside DuckDB (bounded memory, spills to disk).

    A split is detected for (cusip, period) when >= 70% of continuing holders
    show a clean integer share multiple (within +/-2%) AND the median implied
    price drops by ~1/k.
    """
    schema = {"cusip": pl.Utf8, "period": pl.Date, "factor": pl.Float64}
    if eff.is_empty():
        return pl.DataFrame(schema=schema)
    con.register("eff_split_view", eff)
    con.execute("CREATE OR REPLACE TEMP TABLE eff_split AS SELECT * FROM eff_split_view")
    con.unregister("eff_split_view")

    parts = []
    for k in CLEAN_MULTIPLES:
        q = f"""
            WITH j AS (
                SELECT
                    cur.cusip AS cusip,
                    cur.period AS period,
                    cur.shares / prev.shares AS ratio,
                    (cur.value_usd / cur.shares) / (prev.value_usd / prev.shares)
                        AS price_ratio
                FROM eff_split cur
                JOIN eff_split prev
                    ON prev.cusip = cur.cusip
                   AND prev.cik = cur.cik
                   AND date_diff('month', prev.period, cur.period) = 3
                WHERE cur.shares > 0 AND prev.shares > 0
            ),
            agg AS (
                SELECT cusip, period,
                       count(*) AS n_holders,
                       median(price_ratio) AS med_price_ratio,
                       sum(CASE WHEN ratio BETWEEN {k * (1 - SPLIT_RATIO_TOL)}
                                                AND {k * (1 + SPLIT_RATIO_TOL)}
                                THEN 1 ELSE 0 END) AS n_k
                FROM j
                GROUP BY cusip, period
            )
            SELECT cusip, period, {float(k)} AS factor
            FROM agg
            WHERE n_k / n_holders >= {SPLIT_HOLDER_THRESHOLD}
              AND abs(med_price_ratio - {1.0 / k}) <= {SPLIT_RATIO_TOL}
        """
        parts.append(con.sql(q).pl())

    con.execute("DROP TABLE IF EXISTS eff_split")
    parts = [p for p in parts if not p.is_empty()]
    if not parts:
        return pl.DataFrame(schema=schema)
    out = pl.concat(parts, how="vertical")
    return (
        out.with_columns(pl.col("factor").abs())
        .unique(subset=["cusip", "period"], keep="first")
        .sort("cusip", "period")
    )


def detect_split_factors(con: duckdb.DuckDBPyConnection, as_of_date: str) -> pl.DataFrame:
    eff = effective_holdings(con, as_of_date)
    return detect_split_factors_from_holdings(con, eff)


@dataclass
class PitSnapshot:
    """Everything the radar may look at on date T (built from as_of = T - 1)."""

    as_of_date: str
    filings: pl.DataFrame
    effective: pl.DataFrame
    split_factors: pl.DataFrame
    issuer_map: pl.DataFrame | None = None
    manager_names: pl.DataFrame | None = None

    def adjusted(self) -> pl.DataFrame:
        """Effective holdings with split-neutralized share counts (adj_shares)."""
        df = self.effective
        if self.split_factors.is_empty():
            return df.with_columns(pl.col("shares").alias("adj_shares"))
        sf = self.split_factors.select(
            "cusip", "period", pl.col("factor").alias("_f")
        )
        return (
            df.join(sf, on=["cusip", "period"], how="left")
            .with_columns(
                (pl.col("shares") / pl.col("_f").fill_null(1.0)).alias("adj_shares")
            )
            .drop("_f")
        )


def issuer_names(con: duckdb.DuckDBPyConnection) -> pl.DataFrame:
    """cusip -> most common plausible issuer name (filer junk suppressed)."""
    return con.sql(f"""
        WITH plausible AS (
            SELECT cusip, nameofissuer, count(*) AS n
            FROM holdings
            WHERE {PLAUSIBLE_NAME}
            GROUP BY cusip, nameofissuer
        ),
        ranked AS (
            SELECT cusip, nameofissuer,
                   row_number() OVER (PARTITION BY cusip ORDER BY n DESC, nameofissuer) AS rn
            FROM plausible
        )
        SELECT cusip, nameofissuer FROM ranked WHERE rn = 1
        UNION ALL
        SELECT cusip, nameofissuer FROM (
            SELECT cusip, nameofissuer,
                   row_number() OVER (PARTITION BY cusip ORDER BY count(*) DESC) AS rn
            FROM holdings
            WHERE cusip NOT IN (SELECT DISTINCT cusip FROM ranked)
            GROUP BY cusip, nameofissuer
        ) WHERE rn = 1
    """).pl()


def load_pit_snapshot(
    con: duckdb.DuckDBPyConnection, as_of_date: str, lookback_days: int = 550,
    keep_min_value: float | None = None, keep_max_cusips: int | None = None,
) -> PitSnapshot:
    """Build the complete T-1 snapshot for analysis date as_of_date + 1."""
    floor_date = date.fromisoformat(as_of_date)
    year = floor_date.year
    q_month = ((floor_date.month - 1) // 3) * 3 + 1 - 21  # ~7 quarters back
    while q_month <= 0:
        q_month += 12
        year -= 1
    floor = date(year, q_month, 1)

    con.execute("SET memory_limit='2500MB'; SET threads=2; SET temp_directory='data/tmp'")

    filings = visible_filings(con, as_of_date)
    effective = effective_holdings(
        con, as_of_date, period_floor=floor.isoformat(),
        keep_min_value=keep_min_value, keep_max_cusips=keep_max_cusips,
    )
    slim = effective.select("cusip", "cik", "period", "value_usd", "shares")
    splits = detect_split_factors_from_holdings(con, slim)
    del slim
    issuer_map = issuer_names(con)
    manager_names = (
        filings.sort("filing_date")
        .group_by("cik").agg(pl.col("manager_name").last().alias("manager_name"))
    )
    return PitSnapshot(as_of_date=as_of_date, filings=filings, effective=effective,
                       split_factors=splits, issuer_map=issuer_map,
                       manager_names=manager_names)

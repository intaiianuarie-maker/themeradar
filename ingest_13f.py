"""SEC EDGAR Form 13F data-set ingestion.

Downloads the free quarterly ZIP archives, extracts the four TSVs, and loads
them into DuckDB raw tables (raw_submissions / raw_coverpage /
raw_summarypage / raw_infotable), each stamped with a dataset_id.

Formats handled:
  - 2019-2023 calendar-quarter archives:  {y}q{q}_form13f   (e.g. 2020q1_form13f)
  - 2024+ shifted 3-month posting windows: 01mar2024-31may2024_form13f
"""
from __future__ import annotations

import io
import logging
import time
import zipfile
from datetime import date
from pathlib import Path

import duckdb
import polars as pl
import requests

from config import (CACHE_DIR, DATA_DIR, DUCKDB_PATH, SEC_DATASETS_URL,
                    SEC_MAX_RPS, SEC_USER_AGENT, SEC_ZIP_URL)

LOG = logging.getLogger(__name__)

RAW_TABLES = {
    "SUBMISSION.tsv": "raw_submissions",
    "COVERPAGE.tsv": "raw_coverpage",
    "SUMMARYPAGE.tsv": "raw_summarypage",
    "INFOTABLE.tsv": "raw_infotable",
}

_MONTH_ABBR = ["jan", "feb", "mar", "apr", "may", "jun",
               "jul", "aug", "sep", "oct", "nov", "dec"]


def _normalize_col(c: str) -> str:
    return "".join(ch for ch in c.upper() if ch.isalnum()).lower()


_COL_ALIASES = {
    "accessionnumber": "accession",
    "cik": "cik",
    "companyname": "company_name",
    "periodofreport": "period",
    "reportcalendarorquarter": "report_period",
    "filingdate": "filing_date",
    "accepteddate": "accepted_date",
    "isamendment": "is_amendment",
    "amendmenttype": "amendment_type",
    "amendmentnumber": "amendment_number",
    "filedadminterim": "filed_as_interim",
    "thirteenthffilenumber": "file_number",
    "13ffilenumber": "file_number",
    "nameofissuer": "nameofissuer",
    "titleofclass": "titleofclass",
    "cusip": "cusip",
    "value": "value",
    "quantityofprincipalamount": "principal_amt",
    "sshprnamt": "shares",
    "sshprnamttype": "sshprnamttype",
    "putcall": "putcall",
    "investmentdiscretion": "discretion",
    "othermanager": "other_manager",
    "votingauthoritysole": "vote_sole",
    "votingauthorityshared": "vote_shared",
    "votingauthoritynone": "vote_none",
    "nameoffilingmanager": "manager_name",
    "filingmanager_name": "manager_name",
    "votingauthsole": "vote_sole",
    "votingauthshared": "vote_shared",
    "votingauthnone": "vote_none",
    "reporttype": "report_type",
    "infotableid": "infotable_id",
    "otherinclude2footnotes": "other_incl_footnotes",
    "includefootnotes": "other_incl_footnotes",
    "stateofcountryofincorporation": "state_country",
    "addressname1": "addr1",
    "addressname2": "addr2",
    "addresscity": "city",
    "addressstate": "state",
    "addresszipcode": "zip",
    "citystatecountry": "city_state_country",
}

_RAW_COLUMNS = {
    "raw_submissions": ["accession", "cik", "period", "filing_date"],
    "raw_coverpage": ["accession", "manager_name", "is_amendment", "amendment_type"],
    "raw_summarypage": ["accession", "other_incl_footnotes", "total_value"],
    "raw_infotable": ["accession", "nameofissuer", "titleofclass", "cusip", "value",
                      "principal_amt", "shares", "sshprnamttype", "putcall",
                      "discretion", "other_manager", "vote_sole", "vote_shared",
                      "vote_none"],
}


def candidate_dataset_ids(first_year: int = 2019) -> list[str]:
    """All plausible dataset ids from first_year through the current posting window."""
    ids: list[str] = []
    today = date.today()
    for y in range(first_year, 2024):
        for q in range(1, 5):
            ids.append(f"{y}q{q}_form13f")
    # 2024+ windows: Jan-Feb (01jan..29feb), Mar-May, Jun-Aug, Sep-Nov, Dec-Feb(1)
    starts = [(1, 1, 2, 29), (3, 1, 5, 31), (6, 1, 8, 31), (9, 1, 11, 30), (12, 1, 2, 28)]
    y = 2024
    while y <= today.year:
        for (sm, sd, em, ed) in starts:
            end_year = y + 1 if sm == 12 else y
            if date(end_year, em, ed) > today and sm != 12:
                break
            sid = f"01{_MONTH_ABBR[sm-1]}{y}"
            eid = f"{ed:02d}{_MONTH_ABBR[em-1]}{end_year}"
            if date(y, sm, sd) <= today:
                ids.append(f"{sid}-{eid}_form13f")
        y += 1
    return ids


def discover_dataset_ids() -> list[str]:
    """Parse the SEC data-sets page for ZIP links; fall back to candidates."""
    ids: list[str] = []
    try:
        r = requests.get(SEC_DATASETS_URL, headers={"User-Agent": SEC_USER_AGENT}, timeout=60)
        r.raise_for_status()
        import re
        found = re.findall(r"([0-9]{4}q[0-9]_form13f|[0-9]{2}[a-z]{3}[0-9]{4}-[0-9]{2}[a-z]{3}[0-9]{4}_form13f)", r.text)
        seen: set[str] = set()
        ids = [f for f in found if not (f in seen or seen.add(f))]
    except Exception as exc:  # page parse failure -> use generated candidates
        LOG.warning("dataset page parse failed (%s); using generated candidates", exc)
    if not ids:
        ids = candidate_dataset_ids()
    return ids


def _session() -> requests.Session:
    s = requests.Session()
    s.headers.update({"User-Agent": SEC_USER_AGENT})
    return s


def download_dataset(session: requests.Session, dataset_id: str) -> Path | None:
    """Download (or reuse cached) dataset ZIP. Returns the zip path or None on 404."""
    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    zip_path = CACHE_DIR / f"{dataset_id}.zip"
    if zip_path.exists() and zip_path.stat().st_size > 0:
        return zip_path
    url = SEC_ZIP_URL.format(dataset_id=dataset_id)
    time.sleep(1.0 / SEC_MAX_RPS)
    resp = session.get(url, timeout=300)
    if resp.status_code == 404:
        return None
    resp.raise_for_status()
    tmp = zip_path.with_suffix(".tmp")
    tmp.write_bytes(resp.content)
    tmp.rename(zip_path)
    LOG.info("downloaded %s (%.1f MB)", dataset_id, len(resp.content) / 1e6)
    return zip_path


def _read_tsv(zipf: zipfile.ZipFile, name: str) -> "pl.DataFrame | None":
    """Read a TSV from the archive into Polars (Arrow bulk-insert path)."""
    with zipf.open(name) as fh:
        raw = io.BytesIO(fh.read())
    df = pl.read_csv(raw, separator="\t", has_header=True, truncate_ragged_lines=True,
                     infer_schema=False, encoding="utf8-lossy")
    return df.rename({c: _normalize_col(c) for c in df.columns})


def ensure_schema(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("""
        CREATE TABLE IF NOT EXISTS ingest_log (
            dataset_id VARCHAR PRIMARY KEY, rows_infotable BIGINT, ingested_at TIMESTAMP DEFAULT now()
        )
    """)


def ingest_dataset(con: duckdb.DuckDBPyConnection, zip_path: Path, dataset_id: str) -> int:
    """Load one ZIP's four TSVs into the raw tables with explicit column lists."""
    already = con.execute(
        "SELECT count(*) FROM ingest_log WHERE dataset_id = ?", [dataset_id]
    ).fetchall()[0][0]
    if already:
        LOG.info("skip %s (already ingested)", dataset_id)
        return 0

    loaded = 0
    with zipfile.ZipFile(zip_path) as zipf:
        for tsv_name, table in RAW_TABLES.items():
            matches = [n for n in zipf.namelist() if n.upper().endswith(tsv_name.upper())]
            if not matches:
                continue
            df = _read_tsv(zipf, matches[0])
            if df.is_empty():
                continue
            df = df.rename({c: _COL_ALIASES.get(c, c) for c in df.columns})
            allowed = set(_RAW_COLUMNS[table])
            keep = [c for c in df.columns if c in allowed]
            if not keep:
                continue
            df = df.select(keep).with_columns(pl.lit(dataset_id).alias("dataset_id"))
            con.register("_df_view", df)
            con.execute(
                f"""INSERT INTO {table} ({", ".join(f'"{c}"' for c in keep)}, dataset_id)
                    SELECT {", ".join(f'"{c}"' for c in keep)}, dataset_id FROM _df_view"""
            )
            con.unregister("_df_view")
            loaded += df.height
    con.execute("INSERT OR REPLACE INTO ingest_log (dataset_id, rows_infotable) VALUES (?, ?)",
                [dataset_id, loaded])
    LOG.info("ingested %s: %d rows", dataset_id, loaded)
    return loaded


def ensure_raw_tables(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("""CREATE TABLE IF NOT EXISTS raw_submissions (
        dataset_id VARCHAR, accession VARCHAR, cik VARCHAR, period VARCHAR, filing_date VARCHAR)""")
    con.execute("""
        CREATE TABLE IF NOT EXISTS raw_coverpage (
            dataset_id VARCHAR, accession VARCHAR, manager_name VARCHAR,
            is_amendment VARCHAR, amendment_type VARCHAR
        )
    """)
    con.execute("""CREATE TABLE IF NOT EXISTS raw_summarypage (
        dataset_id VARCHAR, accession VARCHAR, other_incl_footnotes VARCHAR, total_value VARCHAR)""")
    con.execute("""
        CREATE TABLE IF NOT EXISTS raw_infotable (
            dataset_id VARCHAR, accession VARCHAR, nameofissuer VARCHAR, titleofclass VARCHAR,
            cusip VARCHAR, value VARCHAR, principal_amt VARCHAR, shares VARCHAR,
            sshprnamttype VARCHAR, putcall VARCHAR, discretion VARCHAR, other_manager VARCHAR,
            vote_sole VARCHAR, vote_shared VARCHAR, vote_none VARCHAR
        )
    """)
    ensure_schema(con)


def ingest_all(db_path: Path = DUCKDB_PATH, dataset_ids: list[str] | None = None) -> list[str]:
    """Ingest every available dataset into DuckDB; returns the list ingested now."""
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(db_path))
    ensure_raw_tables(con)
    done_now: list[str] = []
    session = _session()
    try:
        ids = dataset_ids or discover_dataset_ids()
        for dataset_id in ids:
            zip_path = download_dataset(session, dataset_id)
            if zip_path is None:
                LOG.info("dataset %s not available (404)", dataset_id)
                continue
            try:
                if ingest_dataset(con, zip_path, dataset_id):
                    done_now.append(dataset_id)
            except Exception:
                LOG.exception("failed to ingest %s", dataset_id)
        ingested = [r[0] for r in con.execute(
            "SELECT dataset_id FROM ingest_log ORDER BY dataset_id").fetchall()]
        LOG.info("ingested total: %s", ingested)
    finally:
        con.close()
    return done_now


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    ingest_all()


if __name__ == "__main__":
    main()

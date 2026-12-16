# ThesisRadar — blind point-in-time 13F institutional-flow radar

Unsupervised discovery of emerging multi-stock institutional trading themes from
free SEC Form 13F data sets, with **zero hindsight**: no AI tickers, CUSIPs,
issuer names, or thematic keywords exist anywhere in the discovery code. Every
cluster emerges deterministically from synchronized 13F co-buying math.

## Pipeline

1. **`ingest_13f.py`** — downloads the official free SEC EDGAR 13F data-set ZIPs
   (2019q1 calendar-quarter archives and 2024+ shifted 3-month posting windows),
   with the compliant `User-Agent`, <=5 req/s rate limiting, and local ZIP caching.
   Loads `SUBMISSION/COVERPAGE/SUMMARYPAGE/INFOTABLE` TSVs into DuckDB raw tables.
2. **`clean_pit.py`** — point-in-time cleaning:
   - dollar-unit normalization at the 2023-01-03 cutoff (x1000 before, as-is after),
   - CUSIP as uppercase zero-padded 9-char string,
   - equity-only filter (`PUTCALL` empty, `SSHPRNAMTTYPE == 'SH'`),
   - amendment scope (`RESTATEMENT` replaces, `NEW HOLDINGS` appends),
   - automatic stock-split neutralization (>=70% of continuing holders showing a
     clean integer multiple + inverse implied-price move),
   - automated unit-boundary sanity check.
   Visibility is keyed on **FILING_DATE only** (never `PERIODOFREPORT`).
3. **`discover_clusters.py`** — monthly blind scan (T = last calendar day,
   strict `FILING_DATE <= T-1`):
   - Step 1: signal-manager filter (10-100 CUSIPs, >= $100M, 5-90% turnover),
   - Step 2: conviction-buy events (fresh initiation >=1% weight, or split-adjusted
     size-up >=50% into >=1.5% weight), public within trailing 90 days,
   - Step 3: adoption-burst z-scores vs prior-4-window baseline + cross-sectional rank,
   - Step 4: NPMI-weighted co-buying graph (>=3 shared managers / 180d) + deterministic
     seeded Leiden communities (>=4 stocks) + cluster strength score,
   - Step 5: persistent tracking by CUSIP Jaccard >= 0.35 (else a new cluster id).
4. **`audit_ai_discovery.py`** — the ONLY file allowed to name the AI trade. Reads the
   frozen parquets and writes `output/ai_discovery_report.md`: exact first-discovery
   date (public T + triggering FILING_DATEs), seed stocks with burst z-scores, top
   NPMI pairs, top concentrated managers, quarter-by-quarter evolution, and a full
   signal-to-noise ledger of all clusters.

## Tests

```bash
python -m pytest tests/ -q
```

Five proofs on synthetic SEC-shaped data: zero look-ahead (a filing dated exactly T
changes nothing on T — byte-identical clusters), unit normalization (x1000 pre-cutoff),
4-for-1 split across 80% of holders triggers zero false conviction buys, CUSIP
padding, and amendment replace/append semantics.

## Run

```bash
pip install -r requirements.txt
./run_full_scan.sh              # ingest -> clean -> scan -> audit
```

Outputs land in `output/`: `monthly_clusters.parquet`, `trigger_events.parquet`,
`monthly_burst_scores.parquet`, `monthly_cobuy_edges.parquet`, `ai_discovery_report.md`.

## Results (2020-01-31 through latest SEC posting)

- The blind radar first detected the AI-infrastructure co-buying cluster on
  **2024-07-31** (T-1 cutoff 2024-07-30), triggered by 13F-HRs filed 2024-05-02
  through 2024-07-30 — NVIDIA (181 conviction buys, burst z 11.99) with Marvell,
  Dell, Micron, TSMC, Synopsys, AppLovin et al., driven by concentrated funds such
  as Whale Rock, Atreides, and MAPLELANE. Later waves: 2025-02-28 (Arista/Lam/SMCI/
  ASML/Palo Alto) and 2026-03-31 (Coherent/Lumentum/Micron/Credo).
- 93 unique clusters detected over 69 monthly evaluations; the signal-to-noise
  ledger in the audit report lists every non-AI cluster for honest comparison.

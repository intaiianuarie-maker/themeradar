# AI Trade Discovery Audit (post-hoc)

Blind run: 72 monthly evaluations, 118 total clusters detected.

## Primary AI cluster: `CLU-0067`

- **First detected (public as_of_date T): 2023-08-31** (visibility cutoff T-1 = 2023-08-30)
- Underlying SEC **FILING_DATEs that triggered it:** 2023-07-10, 2023-07-11, 2023-07-12, 2023-07-13, 2023-07-17, 2023-07-19, 2023-07-20, 2023-07-21, 2023-07-24, 2023-07-25, 2023-07-26, 2023-07-28, 2023-07-31, 2023-08-02, 2023-08-03, 2023-08-04, 2023-08-07, 2023-08-08, 2023-08-09, 2023-08-10, 2023-08-11, 2023-08-14, 2023-08-15
- PERIODOFREPORT quarters represented: 2022-12-31, 2023-03-31, 2023-06-30
- Peak strength: 0.741; peak unique concentrated funds: 134
- Active months: 2; crowding peak (max unique funds) on: 2023-08-31

## Seed stocks on the first detection date

| CUSIP | Issuer | Conviction buys (trailing 90d) | Burst Z-Score |
|---|---|---|---|
| 67066G104 | NVIDIA CORPORATION | 65 | 2.20 |
| 595112103 | MICRON TECHNOLOGY INC | 16 | 2.77 |
| 68389X105 | ORACLE CORP | 14 | 2.90 |
| G29183103 | EATON CORP PLC | 11 | 3.85 |
| 45687V106 | INGERSOLL RAND INC | 5 | 2.11 |

## Top co-buying stock pairs on the first detection date (NPMI edge weight)

| Stock A | Stock B | NPMI |
|---|---|---|
| INGERSOLL RAND INC (45687V106) | ORACLE CORP (68389X105) | 0.4377 |
| ORACLE CORP (68389X105) | EATON CORP PLC (G29183103) | 0.2459 |
| MICRON TECHNOLOGY INC (595112103) | NVIDIA CORPORATION (67066G104) | 0.1895 |
| NVIDIA CORPORATION (67066G104) | ORACLE CORP (68389X105) | 0.1870 |
| MICRON TECHNOLOGY INC (595112103) | ORACLE CORP (68389X105) | 0.1475 |
| NVIDIA CORPORATION (67066G104) | EATON CORP PLC (G29183103) | 0.0000 |
| INGERSOLL RAND INC (45687V106) | MICRON TECHNOLOGY INC (595112103) | 0.0000 |
| INGERSOLL RAND INC (45687V106) | EATON CORP PLC (G29183103) | 0.0000 |
| MICRON TECHNOLOGY INC (595112103) | EATON CORP PLC (G29183103) | 0.0000 |
| INGERSOLL RAND INC (45687V106) | NVIDIA CORPORATION (67066G104) | 0.0000 |

## Top 10 triggering concentrated managers

| CIK | Manager | # conviction buys in cluster seeds | Max portfolio weight |
|---|---|---|---|
| 1928502 | None | 4 | 2.80% |
| 1856103 | None | 3 | 6.35% |
| 1720980 | None | 3 | 5.60% |
| 1840129 | None | 2 | 29.28% |
| 1599822 | None | 2 | 18.89% |
| 1611519 | None | 2 | 10.95% |
| 1656456 | None | 2 | 8.01% |
| 1652062 | None | 2 | 6.75% |
| 1592746 | None | 2 | 6.60% |
| 1621855 | None | 2 | 6.14% |

## Quarter-by-quarter evolution

| Month (T) | # stocks | unique funds | mean burst z | strength | constituents (new in bold) |
|---|---|---|---|---|---|
| 2023-08-31 | 5 | 134 | 2.77 | 0.741 | **INGERSOLL RAND INC (45687V106)**, **MICRON TECHNOLOGY INC (595112103)**, **NVIDIA CORPORATION (67066G104)**, **ORACLE CORP (68389X105)**, **EATON CORP PLC (G29183103)** |
| 2023-09-30 | 5 | 134 | 2.77 | 0.741 | INGERSOLL RAND INC (45687V106), MICRON TECHNOLOGY INC (595112103), NVIDIA CORPORATION (67066G104), ORACLE CORP (68389X105), EATON CORP PLC (G29183103) |


## Exit-signal dashboard for `CLU-0067` (last 2 months)

| Month (T) | funds | dfunds | new | early exits | exit ratio | median holding age (mo) | flags | exit score |
|---|---|---|---|---|---|---|---|---|
| 2023-08-31 | 94 | +0 | 94 | 64 | 40.5% | 0.0 | early_selling | 1 |
| 2023-09-30 | 94 | +0 | 0 | 63 | 40.1% | 1.0 | early_selling | 1 |


## All post-hoc AI-screen-passing clusters

| cluster_id | first detected | active months | peak funds | AI name share | sample constituents |
|---|---|---|---|---|---|
| CLU-0067 | 2023-08-31 | 2 | 134 | 80% | INGERSOLL RAND INC, MICRON TECHNOLOGY INC, NVIDIA CORPORATION, ORACLE CORP, EATON CORP PLC |

## Signal-to-noise audit

**Total clusters detected 2020-2026: 118** (of which 1 passed the post-hoc AI name screen).

Top 10 non-AI clusters by peak strength:

| cluster_id | first detected | active months | peak strength | post-hoc theme | sample constituents |
|---|---|---|---|---|---|
| CLU-0110 | 2026-02-28 | 3 | 1.000 | unclassified | SELECT SECTOR SPDR TR, SELECT SECTOR SPDR TR, SELECT SECTOR SPDR TR, SELECT SECTOR SPDR TR |
| CLU-0051 | 2022-04-30 | 6 | 0.989 | unclassified | SCHWAB STRATEGIC TR, SCHWAB STRATEGIC TR, SCHWAB STRATEGIC TR, SCHWAB STRATEGIC TR |
| CLU-0077 | 2024-05-31 | 2 | 0.940 | unclassified | BLACKROCK ETF TRUST II, BLACKROCK ETF TRUST, ISHARES TR, ISHARES TR |
| CLU-0064 | 2022-11-30 | 3 | 0.933 | unclassified | PALO ALTO NETWORKS INC, PINTEREST INC, TESLA INC, WORKDAY INC |
| CLU-0004 | 2020-02-29 | 3 | 0.925 | unclassified | ANIXTER INTL INC, ARQULE INC, HEALTHPEAK PROPERTIES INC, RA PHARMACEUTICALS INC |
| CLU-0049 | 2021-11-30 | 3 | 0.900 | unclassified | ALCOA CORP, GXO LOGISTICS INCORPORATED, MODERNA INC, NVIDIA CORPORATION |
| CLU-0021 | 2020-08-31 | 2 | 0.900 | unclassified | BROOKFIELD ASSET MGMT INC, EMERSON ELEC CO, MOODYS CORP, RTX CORPORATION |
| CLU-0106 | 2025-11-30 | 3 | 0.878 | unclassified | CERIDIAN HCM HLDG INC, ELECTRONIC ARTS INC, HANESBRANDS INC, NORFOLK SOUTHN CORP |
| CLU-0101 | 2025-08-31 | 2 | 0.878 | unclassified | FAIR ISAAC CORP, IQVIA HLDGS INC, JAMES HARDIE INDS PLC, UNITEDHEALTH GROUP INC |
| CLU-0109 | 2026-02-28 | 3 | 0.872 | unclassified | AMICUS THERAPEUTICS INC, AVIDITY BIOSCIENCES INC, CSG SYS INTL INC, CERIDIAN HCM HLDG INC |

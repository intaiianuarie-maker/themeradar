#!/usr/bin/env bash
# Full pipeline: ingest SEC 13F datasets -> clean PIT tables -> blind discovery scan -> post-hoc audit
set -uo pipefail
cd "$(dirname "$0")"
mkdir -p output logs data/tmp

python -u ingest_13f.py          > output/ingest.log    2>&1
python -u - <<'EOF'              > output/clean.log     2>&1
import logging, duckdb
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
from discover_clusters import ensure_clean_tables
ensure_clean_tables()
EOF
python -u discover_clusters.py   > output/discovery.log 2>&1
python -u audit_ai_discovery.py  > output/audit.log     2>&1
echo "PIPELINE COMPLETE $(date -Is)" > output/scan_done.txt

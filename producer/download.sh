#!/usr/bin/env bash
set -euo pipefail
DATE="${1:-2026-10-10}"
BASE="https://aws-public-blockchain.s3.us-east-2.amazonaws.com"
cd "$(dirname "$0")/.."
mkdir -p data

KEY=$(curl -s "$BASE/?list-type=2&prefix=v1.0/eth/token_transfers/date=$DATE/" \
      | grep -o '<Key>[^<]*\.parquet</Key>' | sed -e 's#<Key>##' -e 's#</Key>##' | head -1)
if [ -z "$KEY" ]; then echo "no file for $DATE" >&2; exit 1; fi

echo "downloading $BASE/$KEY"
curl -fL -C - -o "data/token_transfers_$DATE.parquet" "$BASE/$KEY"
echo "saved data/token_transfers_$DATE.parquet"

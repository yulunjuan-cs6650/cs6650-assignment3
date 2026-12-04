#!/usr/bin/env bash
# Creates the SkiTrak schema on RDS. Run on an EC2 instance in skitrak-sg
# (RDS has no public access, so a laptop cannot reach it directly).
#
#   export PGHOST=skitrak-db.xxxx.us-east-1.rds.amazonaws.com
#   export PGPASSWORD=...            # master password; never commit it
#   ./setup.sh            # create schema
#   ./setup.sh reset      # empty the tables before a load test
#   ./setup.sh seed       # load 1M synthetic rows to test query plans
set -euo pipefail
cd "$(dirname "$0")"

export PGUSER="${PGUSER:-postgres}"
export PGDATABASE="${PGDATABASE:-skitrak}"
: "${PGHOST:?set PGHOST to the RDS endpoint}"
: "${PGPASSWORD:?set PGPASSWORD}"

if ! command -v psql >/dev/null; then
  sudo dnf install -y postgresql16 || sudo dnf install -y postgresql15
fi

case "${1:-schema}" in
  schema) psql -v ON_ERROR_STOP=1 -f schema.sql ;;
  reset)  psql -v ON_ERROR_STOP=1 -f reset.sql ;;
  seed)   psql -v ON_ERROR_STOP=1 -v n="${2:-1000000}" -f seed_test_data.sql ;;
  *) echo "usage: $0 [schema|reset|seed [rows]]"; exit 1 ;;
esac

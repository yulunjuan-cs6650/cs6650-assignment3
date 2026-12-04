#!/bin/bash
# Starts / stops all monitors for one test run. Run on the consumer EC2 instance: it reads the
# RabbitMQ and database settings from ~/consumer.env (written by deploy-consumer.sh).
#
#   ./monitor.sh start <runLabel>     # before the client starts
#   ./monitor.sh stop                 # after the client printed the metrics
#
# Writes to ~/results/: <label>-db.csv, <label>-consumer.csv, <label>-queue.csv,
# <label>-consumer-host-vmstat.log, <label>-consumer-host-net.csv
# Copy them back with scp and plot with: python plot_run.py <results-dir> <label>
set -eu
DIR="$(cd "$(dirname "$0")" && pwd)"
OUTDIR="${OUTDIR:-$HOME/results}"
PIDS="$OUTDIR/.monitor-pids"

case "${1:-}" in
  start)
    LABEL="${2:?usage: monitor.sh start <runLabel>}"
    set -a; . "$HOME/consumer.env"; set +a
    export PGHOST="$DB_HOST" PGPORT="$DB_PORT" PGDATABASE="$DB_NAME" PGUSER="$DB_USER" PGPASSWORD="$DB_PASS"
    command -v psql > /dev/null || sudo dnf install -y postgresql16 || sudo dnf install -y postgresql15
    mkdir -p "$OUTDIR"
    cd "$OUTDIR"
    [ -f "$PIDS" ] && { echo "Monitors already running (see $PIDS); run '$0 stop' first"; exit 1; }

    nohup "$DIR/db_monitor.sh" "$LABEL-db.csv" 5 > "$LABEL-db-monitor.log" 2>&1 &
    echo $! >> "$PIDS"
    nohup python3 "$DIR/consumer_monitor.py" localhost "$LABEL-consumer.csv" 5 > "$LABEL-consumer-monitor.log" 2>&1 &
    echo $! >> "$PIDS"
    nohup python3 "$DIR/queue_monitor.py" "$RABBIT_HOST" "$RABBIT_USER" "$RABBIT_PASS" 5 "$LABEL-queue.csv" \
      > "$LABEL-queue-monitor.log" 2>&1 &
    echo $! >> "$PIDS"
    nohup "$DIR/system_monitor.sh" "$LABEL-consumer-host" > /dev/null 2>&1 &
    echo $! >> "$PIDS"
    sleep 6
    echo "Monitors started for '$LABEL' in $OUTDIR:"
    for f in "$LABEL"-*.csv; do echo "  $f: $(($(wc -l < "$f") - 1)) samples"; done
    ;;
  stop)
    [ -f "$PIDS" ] || { echo "No monitors running"; exit 0; }
    while read -r pid; do kill "$pid" 2>/dev/null || true; done < "$PIDS"
    rm -f "$PIDS"
    echo "Monitors stopped. Files in $OUTDIR"
    ;;
  *)
    echo "usage: $0 start <runLabel> | stop"
    exit 1
    ;;
esac

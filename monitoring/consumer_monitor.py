#!/usr/bin/env python3
"""Polls the consumer's GET /health every few seconds and writes the write-behind stats to a CSV.

Usage: python3 consumer_monitor.py <consumer-host> <out.csv> [interval_sec]
Columns: processed and persisted counts (cumulative; plot_run.py turns them into rates), queue and
buffer depth, persist-lag p99 of the last 5 s interval, cumulative batch-latency and persist-lag
percentiles, retries, dead-lettered rows, circuit-breaker state, Hikari pool usage, JVM heap.
"""
import csv
import json
import sys
import time
import urllib.request
from datetime import datetime, timezone

COLUMNS = ["time", "status", "swipesProcessed", "queueDepth", "consumerThreads", "persisted", "batches",
           "retries", "deadLettered", "bufferDepth", "breaker", "breakerOpened",
           "persistP99LastIntervalMs", "batchP50Ms", "batchP95Ms", "batchP99Ms",
           "persistP50Ms", "persistP95Ms", "persistP99Ms",
           "poolActive", "poolIdle", "poolWaiting", "heapUsedMb", "heapMaxMb"]


def flatten(h):
    db = h["db"]
    return {
        "status": h["status"], "swipesProcessed": h["swipesProcessed"], "queueDepth": h["queueDepth"],
        "consumerThreads": h["consumerThreads"], "persisted": db["persisted"], "batches": db["batches"],
        "retries": db["retries"], "deadLettered": db["deadLettered"], "bufferDepth": db["bufferDepth"],
        "breaker": db["breaker"], "breakerOpened": db["breakerOpened"],
        "persistP99LastIntervalMs": h["persistP99LastIntervalMs"],
        "batchP50Ms": db["batchLatencyMs"]["p50"], "batchP95Ms": db["batchLatencyMs"]["p95"],
        "batchP99Ms": db["batchLatencyMs"]["p99"],
        "persistP50Ms": db["persistLagMs"]["p50"], "persistP95Ms": db["persistLagMs"]["p95"],
        "persistP99Ms": db["persistLagMs"]["p99"],
        "poolActive": db["pool"]["active"], "poolIdle": db["pool"]["idle"], "poolWaiting": db["pool"]["waiting"],
        "heapUsedMb": h["jvm"]["heapUsedMb"], "heapMaxMb": h["jvm"]["heapMaxMb"],
    }


def main():
    host, out = sys.argv[1], sys.argv[2]
    interval = float(sys.argv[3]) if len(sys.argv) > 3 else 5
    url = f"http://{host}:8081/health"
    with open(out, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=COLUMNS)
        writer.writeheader()
        print(f"Writing {out} every {interval:g}s from {url} (Ctrl+C to stop)")
        while True:
            now = datetime.now(timezone.utc).isoformat(timespec="seconds")
            try:
                # /health answers 503 (with the same JSON) when RabbitMQ is down; record it anyway
                try:
                    with urllib.request.urlopen(url, timeout=5) as resp:
                        body = resp.read()
                except urllib.error.HTTPError as e:
                    body = e.read()
                writer.writerow({"time": now, **flatten(json.loads(body))})
                f.flush()
            except Exception as e:
                print(f"{now} poll failed: {e}", file=sys.stderr)
            time.sleep(interval)


if __name__ == "__main__":
    main()

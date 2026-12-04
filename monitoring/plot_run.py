#!/usr/bin/env python3
"""Plots one test run from the monitor CSVs and prints the summary numbers for the report.

Usage: python plot_run.py <results-dir> <runLabel>
Reads (each optional): <label>-queue.csv (queue_monitor.py), <label>-consumer.csv (consumer_monitor.py),
<label>-db.csv (db_monitor.sh). Writes <label>-dashboard.png and <label>-summary.txt next to them.

Every panel shows one measure on one axis (no dual axes); the only two-series panels compare
values of the same unit (ingest vs persist rate, total vs active connections).
"""
import csv
import os
import sys
from collections import defaultdict
from datetime import datetime

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.ticker import MaxNLocator  # noqa: E402

# Reference palette (light mode): surface, text, recessive grid, categorical slots 1-2
SURFACE, TEXT, TEXT_2, GRID = "#fcfcfb", "#0b0b0b", "#52514e", "#e4e3de"
BLUE, ORANGE = "#2a78d6", "#eb6834"


def parse_time(s):
    return datetime.fromisoformat(s.replace("Z", "+00:00"))


def read_csv(path):
    if not os.path.exists(path):
        return []
    with open(path, newline="") as f:
        return [r for r in csv.DictReader(f) if r.get("time") and r["time"] != "time"]


def rates(times, values):
    """Per-second rate between consecutive samples of a cumulative counter."""
    out_t, out_v = [], []
    for i in range(1, len(times)):
        dt = times[i] - times[i - 1]
        if dt > 0:
            out_t.append(times[i])
            out_v.append(max(0.0, (values[i] - values[i - 1]) / dt))
    return out_t, out_v


def stats(values):
    if not values:
        return "n/a"
    return f"avg {sum(values) / len(values):,.1f}, peak {max(values):,.1f}"


def style(ax, title):
    ax.set_facecolor(SURFACE)
    ax.set_title(title, loc="left", fontsize=10, color=TEXT, pad=6)
    ax.grid(True, color=GRID, linewidth=0.6)
    ax.set_axisbelow(True)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color(GRID)
    ax.tick_params(colors=TEXT_2, labelsize=8)
    ax.margins(x=0.01)


def line(ax, t, v, color=BLUE, label=None, integer=False):
    if t:
        ax.plot(t, v, color=color, linewidth=1.5, label=label)
    else:
        ax.text(0.5, 0.5, "no data", transform=ax.transAxes, ha="center", color=TEXT_2, fontsize=9)
    if integer:  # counts: no 0.5 ticks
        ax.yaxis.set_major_locator(MaxNLocator(integer=True))


def label_ends(ax, series):
    """Direct labels at the line ends (text ink; the line beside each carries identity), plus the
    legend. Labels whose ends are close are pushed apart so they never collide."""
    series = [(lbl, t, v) for lbl, t, v in series if t]
    if len(series) < 2:
        return
    ax.legend(fontsize=8, frameon=False, loc="upper left", labelcolor=TEXT_2)
    lo, hi = ax.get_ylim()
    ends = sorted(series, key=lambda s: s[2][-1])
    offsets = [0] * len(ends)
    for i in range(1, len(ends)):
        if abs(ends[i][2][-1] - ends[i - 1][2][-1]) < 0.06 * (hi - lo):
            offsets[i] = offsets[i - 1] + 9  # points
    for (lbl, t, v), dy in zip(ends, offsets):
        ax.annotate(lbl, (t[-1], v[-1]), xytext=(4, dy - (offsets[-1] / 2 if offsets[-1] else 0)),
                    textcoords="offset points", fontsize=8, color=TEXT_2, va="center")
    ax.margins(x=0.10)  # room on the right for the labels


def main():
    rdir, label = sys.argv[1], sys.argv[2]
    queue = read_csv(os.path.join(rdir, f"{label}-queue.csv"))
    cons = read_csv(os.path.join(rdir, f"{label}-consumer.csv"))
    db = read_csv(os.path.join(rdir, f"{label}-db.csv"))
    starts = [parse_time(rows[0]["time"]) for rows in (queue, cons, db) if rows]
    if not starts:
        sys.exit(f"No monitor CSVs for '{label}' in {rdir}")
    t0 = min(starts)

    def secs(rows):
        return [(parse_time(r["time"]) - t0).total_seconds() for r in rows]

    def col(rows, name, cast=float):
        return [cast(r[name]) for r in rows]

    lines = [f"Run '{label}' - monitor samples: queue {len(queue)}, consumer {len(cons)}, db {len(db)}"]

    # RabbitMQ: sum the 10 resort queues per sample time
    q_t, q_depth, q_pub = [], [], []
    if queue:
        agg = defaultdict(lambda: [0, 0.0])
        for r in queue:
            a = agg[r["time"]]
            a[0] += int(r["depth"])
            a[1] += float(r["publishRate"])
        for k in sorted(agg, key=parse_time):
            q_t.append((parse_time(k) - t0).total_seconds())
            q_depth.append(agg[k][0])
            q_pub.append(agg[k][1])
        active_pub = [p for p in q_pub if p > 0]
        lines.append(f"Ingest (RabbitMQ publish) msg/s: {stats(active_pub)}")
        lines.append(f"Queue depth (10 queues): {stats(q_depth)}")

    c_t = secs(cons)
    p_t, p_rate = rates(c_t, col(cons, "persisted")) if cons else ([], [])
    if cons:
        last = cons[-1]
        active = [v for v in p_rate if v > 0]
        lines += [
            f"Persisted rows/s (DB writes, active samples): {stats(active)}",
            f"Write-behind buffer depth: {stats(col(cons, 'bufferDepth'))}",
            f"Persist lag p99 per 5 s interval (ms): {stats(col(cons, 'persistP99LastIntervalMs'))}",
            f"Persist lag cumulative p50/p95/p99 (ms): {last['persistP50Ms']} / {last['persistP95Ms']} / "
            f"{last['persistP99Ms']}",
            f"Batch latency cumulative p50/p95/p99 (ms): {last['batchP50Ms']} / {last['batchP95Ms']} / "
            f"{last['batchP99Ms']}",
            f"Persisted total {int(last['persisted']):,}, batches {last['batches']}, retries {last['retries']}, "
            f"dead-lettered {last['deadLettered']}, breaker opened {last['breakerOpened']}x",
            f"Consumer heap used (MB): min {min(col(cons, 'heapUsedMb')):.0f}, max {max(col(cons, 'heapUsedMb')):.0f}, "
            f"last {last['heapUsedMb']} of max {last['heapMaxMb']}",
            f"Hikari pool (consumer): active max {max(col(cons, 'poolActive')):.0f}, "
            f"waiting max {max(col(cons, 'poolWaiting')):.0f}",
        ]

    d_t = secs(db)
    if db:
        tx_t, tx = rates(d_t, [a + b for a, b in zip(col(db, "xact_commit"), col(db, "xact_rollback"))])
        ins_t, ins = rates(d_t, col(db, "tup_inserted"))
        wal_t, wal = rates(d_t, [b / 1e6 for b in col(db, "wal_bytes")])
        rd_t, rd = rates(d_t, col(db, "blks_read"))
        hits, reads = col(db, "blks_hit"), col(db, "blks_read")
        hr_t, hr = [], []
        for i in range(1, len(db)):
            dh, dr = hits[i] - hits[i - 1], reads[i] - reads[i - 1]
            if dh + dr > 0:
                hr_t.append(d_t[i])
                hr.append(100.0 * dh / (dh + dr))
        total_h, total_r = hits[-1] - hits[0], reads[-1] - reads[0]
        size = col(db, "db_size_bytes")
        lines += [
            f"DB transactions/s: {stats([v for v in tx if v > 1])}",
            f"DB rows inserted/s: {stats([v for v in ins if v > 0])}",
            f"DB buffer-pool hit ratio over the run: "
            f"{100.0 * total_h / (total_h + total_r):.2f}%" if total_h + total_r else "DB buffer-pool hit ratio: n/a",
            f"DB disk blocks read/s (8 KB): {stats(rd)}",
            f"DB WAL written MB/s: {stats([v for v in wal if v > 0])}",
            f"DB connections: total max {max(col(db, 'conn_total')):.0f}, active max {max(col(db, 'conn_active')):.0f}",
            f"DB lock waits: sessions waiting max {max(col(db, 'lock_waiting')):.0f}, "
            f"longest wait {max(col(db, 'max_lock_wait_ms')):.0f} ms, deadlocks {col(db, 'deadlocks')[-1] - col(db, 'deadlocks')[0]:.0f}",
            f"DB size: {size[0] / 1e6:,.0f} MB -> {size[-1] / 1e6:,.0f} MB",
        ]

    fig, axes = plt.subplots(4, 3, figsize=(15, 13), sharex=True, facecolor=SURFACE)
    fig.suptitle(f"Run {label}", x=0.01, ha="left", fontsize=13, color=TEXT)
    a = axes.flat

    style(a[0], "Ingest vs persisted rate (msg/s)")
    line(a[0], q_t, q_pub, BLUE, "ingest")
    line(a[0], p_t, p_rate, ORANGE, "persisted")
    label_ends(a[0], [("ingest", q_t, q_pub), ("persisted", p_t, p_rate)])
    style(a[1], "RabbitMQ queue depth (messages)")
    line(a[1], q_t, q_depth, integer=True)
    style(a[2], "Write-behind buffer depth (rows)")
    line(a[2], c_t, col(cons, "bufferDepth") if cons else [], integer=True)

    style(a[3], "Persist lag p99 per 5 s (ms)")
    line(a[3], c_t, col(cons, "persistP99LastIntervalMs") if cons else [])
    style(a[4], "Consumer JVM heap used (MB)")
    line(a[4], c_t, col(cons, "heapUsedMb") if cons else [])
    style(a[5], "Consumer DB pool: active connections")
    line(a[5], c_t, col(cons, "poolActive") if cons else [], integer=True)

    style(a[6], "DB transactions/s")
    line(a[6], *(rates(d_t, [x + y for x, y in zip(col(db, "xact_commit"), col(db, "xact_rollback"))]) if db else ([], [])))
    style(a[7], "DB rows inserted/s")
    line(a[7], *(rates(d_t, col(db, "tup_inserted")) if db else ([], [])))
    style(a[8], "DB buffer-pool hit ratio (%)")
    if db:
        line(a[8], hr_t, hr)
    else:
        line(a[8], [], [])

    style(a[9], "DB client connections")
    conn_total = col(db, "conn_total") if db else []
    conn_active = col(db, "conn_active") if db else []
    line(a[9], d_t, conn_total, BLUE, "total", integer=True)
    line(a[9], d_t, conn_active, ORANGE, "active", integer=True)
    label_ends(a[9], [("total", d_t, conn_total), ("active", d_t, conn_active)])
    style(a[10], "DB WAL written (MB/s)")
    line(a[10], *(rates(d_t, [b / 1e6 for b in col(db, "wal_bytes")]) if db else ([], [])))
    style(a[11], "DB size (MB)")
    line(a[11], d_t, [b / 1e6 for b in col(db, "db_size_bytes")] if db else [])

    for ax in axes[-1]:
        ax.set_xlabel("seconds from start", fontsize=8, color=TEXT_2)
    fig.tight_layout(rect=(0, 0, 1, 0.97))
    png = os.path.join(rdir, f"{label}-dashboard.png")
    fig.savefig(png, dpi=110, facecolor=SURFACE)

    summary = "\n".join(lines)
    with open(os.path.join(rdir, f"{label}-summary.txt"), "w") as f:
        f.write(summary + "\n")
    print(summary)
    print(f"\nWrote {png}")


if __name__ == "__main__":
    main()

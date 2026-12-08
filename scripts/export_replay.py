"""Export a small, sanitized replay dataset for the dashboard REPLAY mode (no cluster needed).

  python scripts/export_replay.py --run-id test-01

Input  : data/experiments/<run>/features.jsonl.gz (read-only, never modified)
Output : results/replay/<run>.features.csv.gz  - selected series, values rounded (avg, max, last)
         results/replay/<run>.replay.json      - run metadata, source hash, series list
Only container names, metric names and numeric values are exported (no hosts, IPs or credentials).
"""
from __future__ import annotations

import argparse
import csv
import gzip
import hashlib
import io
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DOCKER_METRICS = {"up", "cpu_pct", "cpu_limit_pct", "mem_mb", "mem_pct", "net_rx_kbps", "net_tx_kbps"}
KEEP = {
    "hdfs": {"live_datanodes", "dead_datanodes", "stale_datanodes", "under_replicated_blocks", "missing_blocks",
             "capacity_used_pct", "files_total", "blocks_total", "total_load", "nn_live", "nn_last_contact_s",
             "write_kbps", "read_kbps", "endpoint_up"},
    "yarn": {"active_nodes", "lost_nodes", "unhealthy_nodes", "apps_running", "allocated_mb", "available_mb", "endpoint_up"},
    "spark": {"alive_workers", "registered_workers", "cores_total", "cores_used", "memory_used_mb", "active_apps",
              "executors", "heartbeat_age_s", "endpoint_up"},
    "kafka": {"lag", "produce_rate", "consume_rate", "end_offset_total", "endpoint_up", "topics"},
    "collector": {"cycle_ms", "failed_targets", "events"},
}


def r3(v):
    return "" if v is None else f"{float(v):.3f}".rstrip("0").rstrip(".")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-id", default="test-01")
    a = ap.parse_args()
    src = ROOT / "data" / "experiments" / a.run_id / "features.jsonl.gz"
    out_dir = ROOT / "results" / "replay"
    out_dir.mkdir(parents=True, exist_ok=True)
    rows, series = [], set()
    for line in gzip.open(src, "rt", encoding="utf-8"):
        f = json.loads(line)
        s, m = f["source"], f["metric"]
        if s == "test":
            continue
        if (s == "docker" and m in DOCKER_METRICS) or m in KEEP.get(s, ()):
            rows.append([str(f["window_start"])[:19].replace(" ", "T") + "Z", s, f["entity"], m, f["unit"],
                         r3(f["avg"]), r3(f["max"]), r3(f["min"]), r3(f["last"])])
            series.add((s, f["entity"], m))
    rows.sort()
    buf = io.StringIO()
    w = csv.writer(buf, lineterminator="\n")
    w.writerow(["window_start", "source", "entity", "metric", "unit", "avg", "max", "min", "last"])
    w.writerows(rows)
    out = out_dir / f"{a.run_id}.features.csv.gz"
    with gzip.GzipFile(out, "wb", mtime=0) as fh:      # mtime=0: reproducible bytes
        fh.write(buf.getvalue().encode())
    meta = {"run_id": a.run_id, "source_file": f"data/experiments/{a.run_id}/features.jsonl.gz",
            "source_sha256": hashlib.sha256(src.read_bytes()).hexdigest(), "rows": len(rows), "series": len(series),
            "windows": len({r[0] for r in rows}), "first_window": rows[0][0], "last_window": rows[-1][0],
            "note": "historical recorded data; values rounded to 3 decimals; subset of series for the dashboard"}
    (out_dir / f"{a.run_id}.replay.json").write_text(json.dumps(meta, indent=2), encoding="utf-8")
    print(json.dumps(meta), f"{out.stat().st_size / 1024:.0f} KB")


if __name__ == "__main__":
    main()

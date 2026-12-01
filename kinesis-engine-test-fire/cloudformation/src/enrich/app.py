"""EventBridge Pipe enrichment: reduce one batch of raw rows to 50 ms partial frames.

The pipe hands this function a list of Kinesis records (data is base64 JSON). Rows are grouped
by (burn_id, floor(t * 1000 / BUCKET_MS)). Each group becomes one partial frame with the same
fields as the Flink Frame.java: means of every metric, flow_rate_max_lpm = max flow_rate_lpm,
n = rows in this batch, ts = newest producer ts. The list we return is what the pipe writes to the frames stream, one record per
element.

One bucket can be split across batches (3 shards, parallel batches), so frames here are
partial. The poll Lambda merges partials that share a bucket by n-weighted mean.
records_total and late are left at 0; there is no state in a pipe, so poll computes them.
"""
import base64
import json
import math
import os
import time

BUCKET_MS = int(os.environ.get("BUCKET_MS", "50"))
METRICS = ("thrust_n", "predicted_thrust_n", "burn_rate_kg_s", "chamber_temp_c",
           "chamber_pressure_bar", "flow_rate_lpm")
ROUND = {"t": 3, "thrust_n": 1, "predicted_thrust_n": 1, "burn_rate_kg_s": 4,
         "chamber_temp_c": 1, "chamber_pressure_bar": 2, "flow_rate_lpm": 1}
FLOW_MAX = "flow_rate_max_lpm"  # max of flow_rate_lpm over the bucket (merged by max, not mean)


def decode(rec):
    """Return the row dict from one pipe record, or None if it is not a telemetry row."""
    data = rec.get("data") if isinstance(rec, dict) else None
    if isinstance(data, dict):
        row = data
    elif isinstance(data, str):
        try:
            row = json.loads(base64.b64decode(data))
        except (ValueError, TypeError):
            return None
    else:
        return None
    if not isinstance(row, dict) or "t" not in row or "burn_id" not in row:
        return None
    try:
        float(row["t"])
        for k in METRICS:
            float(row.get(k, 0))
    except (TypeError, ValueError):
        return None
    return row


def bucket_of(t, bucket_ms=BUCKET_MS):
    return int(math.floor(float(t) * 1000.0 / bucket_ms))


def reduce_rows(rows, now=None, bucket_ms=BUCKET_MS):
    """Group rows into partial frames, oldest bucket first."""
    now = time.time() if now is None else now
    groups = {}
    for r in rows:
        key = (str(r["burn_id"]), bucket_of(r["t"], bucket_ms))
        g = groups.get(key)
        if g is None:
            g = groups[key] = {"engine_id": r.get("engine_id"), "n": 0, "t": 0.0, "ts": 0.0,
                               "tmin": math.inf, "tmax": -math.inf, FLOW_MAX: -math.inf,
                               **{k: 0.0 for k in METRICS}}
        t = float(r["t"])
        g["n"] += 1
        g["t"] += t
        g["tmin"], g["tmax"] = min(g["tmin"], t), max(g["tmax"], t)
        g["ts"] = max(g["ts"], float(r.get("ts", 0)))
        for k in METRICS:
            g[k] += float(r.get(k, 0))
        g[FLOW_MAX] = max(g[FLOW_MAX], float(r.get("flow_rate_lpm", 0)))
    frames = []
    for (burn_id, idx), g in sorted(groups.items(), key=lambda kv: (kv[0][0], kv[0][1])):
        n = g["n"]
        # t is NOT rounded here: poll re-derives the bucket from t, and a rounded mean of rows
        # near a bucket edge (0.0496 -> 0.050) would land in the next bucket. Clamping the mean
        # to [min t, max t] keeps floor(t * 1000 / bucket_ms) equal to this group's bucket.
        t_mean = min(max(g["t"] / n, g["tmin"]), g["tmax"])
        f = {"burn_id": burn_id, "engine_id": g["engine_id"], "t": t_mean, "ts": g["ts"]}
        for k in METRICS:
            f[k] = round(g[k] / n, ROUND[k])
        f[FLOW_MAX] = round(g[FLOW_MAX], 1)
        f.update(n=n, records_total=0, late=0, bucket_ms=bucket_ms, flink_ts=now)
        frames.append(f)
    return frames


def handler(event, context):
    records = event if isinstance(event, list) else []
    rows = [r for r in (decode(rec) for rec in records) if r is not None]
    frames = reduce_rows(rows)
    print(json.dumps({"event": "enrich", "records": len(records), "rows": len(rows),
                      "frames": len(frames)}))
    return frames

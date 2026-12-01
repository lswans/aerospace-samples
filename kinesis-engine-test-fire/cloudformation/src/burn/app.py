"""Burn Lambda: POST /burn starts a seeded 2000 Hz test fire.

The API call returns at once (202) and invokes this same function asynchronously with
{"action": "burn"}. The async run replays the 20,000-row seed into the raw Kinesis stream in
real time: 200 rows every 100 ms, PutRecords in chunks of 500, 64 partition keys.
Row shape matches api/src/app.py run_seeded_burn: seed row + burn_id, engine_id, ts, seq.
"""
import gzip
import json
import os
import time
import uuid
from concurrent.futures import ThreadPoolExecutor

import boto3

STREAM = os.environ.get("STREAM", "")
SEED_FILE = os.path.join(os.path.dirname(__file__), "seed", "burn-2000hz.json.gz")
TICK_S, PARTITIONS, PUT_MAX, PUT_RETRIES = 0.1, 64, 500, 5
ENGINE_ID = "GSU-RX-1"

_kin = None
_lam = None
_seed = None


def kin():
    global _kin
    if _kin is None:
        _kin = boto3.client("kinesis")
    return _kin


def lam():
    global _lam
    if _lam is None:
        _lam = boto3.client("lambda")
    return _lam


def load_seed():
    global _seed
    if _seed is None:
        with gzip.open(SEED_FILE, "rt") as f:
            _seed = json.load(f)
    return _seed


def put_all(records):
    """PutRecords with retry of throttled entries. Returns (sent, failed)."""
    pending, sent = records, 0
    for attempt in range(PUT_RETRIES + 1):
        r = kin().put_records(StreamName=STREAM, Records=pending)
        failed = [rec for rec, res in zip(pending, r["Records"]) if "ErrorCode" in res]
        sent += len(pending) - len(failed)
        if not failed:
            return sent, 0
        pending = failed
        time.sleep(0.05 * (2 ** attempt))
    return sent, len(pending)


def build_records(rows, start, burn_id, now):
    out = []
    for j, row in enumerate(rows, start=start):
        rec = dict(row, burn_id=burn_id, engine_id=ENGINE_ID, ts=now, seq=j)
        out.append({"Data": json.dumps(rec, separators=(",", ":")).encode(),
                    "PartitionKey": str(j % PARTITIONS)})
    return out


def run_seeded_burn(burn_id, sleep=time.sleep, clock=time.time):
    """Replay the seeded burn in real time. Rows are stamped with ts when sent."""
    seed = load_seed()
    hz, rows = seed["hz"], seed["rows"]
    per_tick = int(hz * TICK_S)
    start, futures = clock(), []
    with ThreadPoolExecutor(max_workers=8) as pool:
        for tick, i in enumerate(range(0, len(rows), per_tick)):
            sleep(max(0.0, start + tick * TICK_S - clock()))
            recs = build_records(rows[i:i + per_tick], i, burn_id, clock())
            for k in range(0, len(recs), PUT_MAX):
                futures.append(pool.submit(put_all, recs[k:k + PUT_MAX]))
        results = [f.result() for f in futures]
    sent, failed = sum(r[0] for r in results), sum(r[1] for r in results)
    summary = {"event": "burn_summary", "burn_id": burn_id, "rows": len(rows), "sent": sent,
               "failed": failed, "hz": hz, "wall_s": round(clock() - start, 3)}
    print(json.dumps(summary))
    return summary


def respond(code, body):
    return {"statusCode": code, "headers": {"Content-Type": "application/json"},
            "body": json.dumps(body)}


def handler(event, context):
    if event.get("action") == "burn":
        burn_id = str(event.get("burn_id", ""))[:16]
        if not burn_id.isalnum():
            raise ValueError("bad burn_id")
        return run_seeded_burn(burn_id)
    if not str(event.get("rawPath", "")).endswith("/burn"):
        return respond(404, {"error": "not found"})
    burn_id = uuid.uuid4().hex[:8]
    lam().invoke(FunctionName=context.invoked_function_arn, InvocationType="Event",
                 Payload=json.dumps({"action": "burn", "burn_id": burn_id}))
    seed = load_seed()
    return respond(202, {"burn_id": burn_id, "duration_s": seed["duration_s"], "hz": seed["hz"],
                         "rows": len(seed["rows"]), "source": "kinesis-pipe"})

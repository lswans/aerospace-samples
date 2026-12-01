"""Poll Lambda: POST /poll {iterators} -> {rows, iterators, latency_ms, server_time, source}.

Reads partial frames from the frames stream and merges partials that share
(burn_id, floor(t * 1000 / bucket_ms)) by n-weighted mean (flow_rate_max_lpm: max of maxes).

A bucket's partials come from different pipe batches (one per shard), so they can arrive
in different polls. The poll Lambda is stateless, so the merge state rides in the
`iterators` object the page sends back each time:

    {"shards":  {shard_id: shard_iterator},
     "pending": [partial frame sums not yet sent to the page],
     "burns":   {burn_id: {"total": rows counted, "late": late rows, "last": last sent bucket}}}

A bucket is sent once HOLD_MS has passed since its first partial arrived. records_total is
the running sum of n per burn, computed here (the Flink variant keeps it in Flink state).
A partial that arrives after its bucket was sent is added to records_total and late but
does not change a frame already on the page, which matches FrameAssembler.java.
"""
import base64
import json
import math
import os
import time

import boto3
from botocore.exceptions import ClientError

STREAM = os.environ.get("FRAMES_STREAM", "")
HOLD_MS = int(os.environ.get("HOLD_MS", "1500"))
SOURCE = "kinesis-pipe"
METRICS = ("thrust_n", "predicted_thrust_n", "burn_rate_kg_s", "chamber_temp_c",
           "chamber_pressure_bar", "flow_rate_lpm")
ROUND = {"t": 3, "thrust_n": 1, "predicted_thrust_n": 1, "burn_rate_kg_s": 4,
         "chamber_temp_c": 1, "chamber_pressure_bar": 2, "flow_rate_lpm": 1}
FLOW_MAX = "flow_rate_max_lpm"  # max of flow_rate_lpm over the bucket (merged by max, not mean)
MAX_SHARDS, MAX_PENDING, MAX_BURNS = 16, 4000, 20

_kin = None


def kin():
    global _kin
    if _kin is None:
        _kin = boto3.client("kinesis")
    return _kin


class BadRequest(ValueError):
    pass


# ---------- merge (pure, unit tested) ----------

def key_of(f):
    bucket_ms = int(f.get("bucket_ms") or 50)
    return str(f["burn_id"]), int(math.floor(float(f["t"]) * 1000.0 / bucket_ms))


def to_sums(f, now):
    n = int(f["n"])
    s = {"burn_id": str(f["burn_id"]), "engine_id": f.get("engine_id"),
         "bucket_ms": int(f.get("bucket_ms") or 50), "n": n, "t": float(f["t"]) * n,
         "ts": float(f.get("ts", 0)), "flink_ts": float(f.get("flink_ts", 0)), "rx": now}
    for k in METRICS:
        s[k] = float(f.get(k, 0)) * n
    s[FLOW_MAX] = float(f.get(FLOW_MAX, f.get("flow_rate_lpm", 0)))
    s["idx"] = key_of(f)[1]
    return s


def add_sums(a, b):
    a["n"] += b["n"]
    a["t"] += b["t"]
    a["ts"] = max(a["ts"], b["ts"])
    a["flink_ts"] = max(a["flink_ts"], b["flink_ts"])
    a["rx"] = min(a["rx"], b["rx"])
    for k in METRICS:
        a[k] += b[k]
    a[FLOW_MAX] = max(a[FLOW_MAX], b[FLOW_MAX])


def to_frame(s, records_total, late):
    n = s["n"]
    f = {"burn_id": s["burn_id"], "engine_id": s["engine_id"], "t": round(s["t"] / n, ROUND["t"]),
         "ts": s["ts"]}
    for k in METRICS:
        f[k] = round(s[k] / n, ROUND[k])
    f[FLOW_MAX] = round(s[FLOW_MAX], 1)
    f.update(n=n, records_total=records_total, late=late, bucket_ms=s["bucket_ms"],
             flink_ts=s["flink_ts"])
    return f


def merge(state, partials, now, hold_ms=None):
    """Fold new partial frames into state; return (frames ready for the page, new state)."""
    hold_ms = HOLD_MS if hold_ms is None else hold_ms
    pending = {(p["burn_id"], p["idx"]): p for p in state.get("pending", [])}
    burns = state.get("burns", {})
    for f in partials:
        burn_id, idx = key_of(f)
        b = burns.setdefault(burn_id, {"total": 0, "late": 0, "last": -1})
        if idx <= b["last"]:
            b["total"] += int(f["n"])
            b["late"] += int(f["n"])
            continue
        s = to_sums(f, now)
        if (burn_id, idx) in pending:
            add_sums(pending[(burn_id, idx)], s)
        else:
            pending[(burn_id, idx)] = s
    # Per burn, send every bucket up to the newest one whose hold has expired.
    ripe = {}
    for (burn_id, idx), s in pending.items():
        if (now - s["rx"]) * 1000.0 >= hold_ms:
            ripe[burn_id] = max(ripe.get(burn_id, -1), idx)
    out = []
    for burn_id in sorted(ripe):
        b = burns[burn_id]
        for key in sorted(k for k in pending if k[0] == burn_id and k[1] <= ripe[burn_id]):
            s = pending.pop(key)
            b["total"] += s["n"]
            b["last"] = key[1]
            out.append(to_frame(s, b["total"], b["late"]))
    # Keep only the newest burns so the state the page carries stays small.
    if len(burns) > MAX_BURNS:
        burns = {k: burns[k] for k in list(burns)[-MAX_BURNS:]}
    kept = [p for p in pending.values() if p["burn_id"] in burns][-MAX_PENDING:]
    return out, {"pending": kept, "burns": burns}


# ---------- input validation ----------

def _num(v):
    if isinstance(v, bool) or not isinstance(v, (int, float)) or not math.isfinite(v):
        raise BadRequest("bad number in iterators")
    return v


def clean_state(it):
    """Validate the client-held state. It is untrusted input, so check type and size."""
    if it is None:
        return {"shards": None, "pending": [], "burns": {}}
    if not isinstance(it, dict):
        raise BadRequest("iterators must be an object")
    shards = it.get("shards")
    if shards is not None:
        if not isinstance(shards, dict) or len(shards) > MAX_SHARDS or not all(
                isinstance(k, str) and isinstance(v, str) and len(k) < 64 and len(v) < 2048
                for k, v in shards.items()):
            raise BadRequest("bad shards")
    pending = it.get("pending") or []
    burns = it.get("burns") or {}
    if not isinstance(pending, list) or len(pending) > MAX_PENDING:
        raise BadRequest("bad pending")
    if not isinstance(burns, dict) or len(burns) > MAX_BURNS:
        raise BadRequest("bad burns")
    clean_p = []
    for p in pending:
        if not isinstance(p, dict) or not isinstance(p.get("burn_id"), str):
            raise BadRequest("bad pending item")
        q = {"burn_id": p["burn_id"][:64], "engine_id": str(p.get("engine_id") or "")[:64]}
        for k in ("n", "t", "ts", "flink_ts", "rx", "idx", "bucket_ms", FLOW_MAX, *METRICS):
            q[k] = _num(p.get(k))
        if q["n"] < 1 or q["bucket_ms"] < 1:
            raise BadRequest("bad pending item")
        q["n"], q["idx"], q["bucket_ms"] = int(q["n"]), int(q["idx"]), int(q["bucket_ms"])
        clean_p.append(q)
    clean_b = {}
    for k, v in burns.items():
        if not isinstance(k, str) or not isinstance(v, dict):
            raise BadRequest("bad burns item")
        clean_b[k[:64]] = {f: int(_num(v.get(f, 0))) for f in ("total", "late", "last")}
    return {"shards": shards, "pending": clean_p, "burns": clean_b}


# ---------- Kinesis ----------

def fresh_iterators():
    shards = kin().list_shards(StreamName=STREAM)["Shards"]
    return {s["ShardId"]: kin().get_shard_iterator(
        StreamName=STREAM, ShardId=s["ShardId"], ShardIteratorType="LATEST")["ShardIterator"]
        for s in shards}


def read_partials(shards):
    fresh = shards is None
    if fresh:
        shards = fresh_iterators()
    partials, nxt = [], {}
    for shard, it in shards.items():
        try:
            r = kin().get_records(ShardIterator=it, Limit=1000)
        except kin().exceptions.ExpiredIteratorException:
            if fresh:
                raise
            return read_partials(None)
        except kin().exceptions.ProvisionedThroughputExceededException:
            # Kinesis allows 5 GetRecords calls per second per shard, shared by every open
            # page (each polls 2.5 times/s). Over that, keep the iterator and retry next poll.
            nxt[shard] = it
            continue
        except ClientError as e:
            if e.response.get("Error", {}).get("Code") == "InvalidArgumentException" and not fresh:
                raise BadRequest("invalid shard iterator") from e  # forged or corrupted by the client
            raise
        nxt[shard] = r.get("NextShardIterator") or it
        for rec in r["Records"]:
            try:
                f = json.loads(rec["Data"])
                if isinstance(f, dict) and "burn_id" in f and int(f.get("n", 0)) > 0:
                    partials.append(f)
            except (ValueError, TypeError):
                continue
    return partials, nxt


def poll(iterators, now=None):
    state = clean_state(iterators)
    partials, shards = read_partials(state["shards"])
    now = time.time() if now is None else now
    frames, new_state = merge(state, partials, now)
    frames.sort(key=lambda f: (f["burn_id"], f["t"]))
    latency = round((time.time() - max(f["ts"] for f in frames)) * 1000) if frames else None
    new_state["shards"] = shards
    return {"rows": frames, "iterators": new_state, "latency_ms": latency,
            "server_time": time.time(), "source": SOURCE}


def respond(code, body):
    return {"statusCode": code, "headers": {"Content-Type": "application/json"},
            "body": json.dumps(body, separators=(",", ":"))}


def handler(event, context):
    if not str(event.get("rawPath", "")).endswith("/poll"):
        return respond(404, {"error": "not found"})
    try:
        raw = event.get("body") or "{}"
        if event.get("isBase64Encoded"):
            raw = base64.b64decode(raw)
        body = json.loads(raw)
        if not isinstance(body, dict):
            raise BadRequest("body must be a JSON object")
        return respond(200, poll(body.get("iterators")))
    except (BadRequest, ValueError) as e:
        return respond(400, {"error": str(e)[:200]})
    except ClientError as e:  # any other Kinesis error: a JSON answer, not a bare 500
        code = str(e.response.get("Error", {}).get("Code", "ClientError"))[:64]
        print(json.dumps({"event": "poll_kinesis_error", "code": code}))
        return respond(400, {"error": "kinesis request failed", "code": code})

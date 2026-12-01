"""Local stand-in for the whole stack, for testing the page with no AWS calls.

Runs the REAL burn row builder, enrichment and poll code against in-memory streams:
  POST /burn  -> replays the 20,000-row seed in real time into a fake 3-shard raw stream
  fake pipe   -> per shard, batches up to 1000 rows or 1 s, calls src/enrich handler,
                 writes the partial frames to a fake 1-shard frames stream
  POST /poll  -> src/poll handler reading the fake frames stream
Also serves src/site/www and a config.js pointing at itself. Binds to 127.0.0.1 only.

    python tests/mock_api.py 8721
"""
import base64
import hashlib
import importlib.util
import json
import os
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

HERE = os.path.dirname(os.path.abspath(__file__))
SRC = os.path.join(HERE, "..", "src")
WWW = os.path.join(SRC, "site", "www")
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")


def load(name):
    spec = importlib.util.spec_from_file_location(f"{name}_app", os.path.join(SRC, name, "app.py"))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


burn, enrich, poll = load("burn"), load("enrich"), load("poll")
SHARDS, BATCH, WINDOW_S = 3, 1000, 1.0


class FramesStream:
    """Enough of the Kinesis API for src/poll."""
    class exceptions:
        class ExpiredIteratorException(Exception):
            pass

        class ProvisionedThroughputExceededException(Exception):
            pass

    def __init__(self):
        self.records, self.lock = [], threading.Lock()

    def put(self, frames):
        with self.lock:
            self.records += [json.dumps(f).encode() for f in frames]

    def list_shards(self, StreamName):
        return {"Shards": [{"ShardId": "shardId-fake-0"}]}

    def get_shard_iterator(self, StreamName, ShardId, ShardIteratorType):
        with self.lock:
            return {"ShardIterator": f"pos-{len(self.records)}"}

    def get_records(self, ShardIterator, Limit):
        start = int(ShardIterator.split("-")[1])
        with self.lock:
            recs = self.records[start:start + Limit]
        return {"Records": [{"Data": d} for d in recs], "NextShardIterator": f"pos-{start + len(recs)}"}


frames_stream = FramesStream()
poll._kin = frames_stream
poll.STREAM = "frames"
raw_shards = [[] for _ in range(SHARDS)]
raw_lock = threading.Lock()


class RawStream:
    """PutRecords into the fake raw stream, routed to shards by partition key hash."""
    def put_records(self, StreamName, Records):
        with raw_lock:
            for r in Records:
                shard = int(hashlib.md5(r["PartitionKey"].encode()).hexdigest(), 16) % SHARDS
                raw_shards[shard].append({"partitionKey": r["PartitionKey"], "eventSource": "aws:kinesis",
                                          "data": base64.b64encode(r["Data"]).decode()})
        return {"Records": [{"SequenceNumber": "1"} for _ in Records]}


burn._kin = RawStream()
burn.STREAM = "raw"


def pipe_worker(shard):
    """One pipe poller per shard: batch up to BATCH records or WINDOW_S, then enrich."""
    while True:
        time.sleep(WINDOW_S)
        with raw_lock:
            batch, raw_shards[shard][:] = raw_shards[shard][:BATCH], raw_shards[shard][BATCH:]
        if batch:
            frames_stream.put(enrich.reduce_rows(
                [r for r in (enrich.decode(x) for x in batch) if r is not None]))


for s in range(SHARDS):
    threading.Thread(target=pipe_worker, args=(s,), daemon=True).start()


class H(BaseHTTPRequestHandler):
    def _send(self, code, body, ctype="application/json"):
        data = body if isinstance(body, bytes) else json.dumps(body).encode()
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        name = self.path.split("?")[0].lstrip("/") or "index.html"
        if name == "config.js":
            api = f"http://127.0.0.1:{self.server.server_port}"
            cfg = {"apiUrl": api, "variant": "kinesis-pipe", "region": "local-mock", "flowLimitLpm": 1000}
            return self._send(200, f"window.ROCKET_CONFIG = {json.dumps(cfg)};\n".encode(), "application/javascript")
        if name not in {"index.html", "app.js", "styles.css"}:
            return self._send(404, {"error": "not found"})
        ctype = {"html": "text/html", "js": "application/javascript", "css": "text/css"}[name.rsplit(".", 1)[1]]
        with open(os.path.join(WWW, name), "rb") as f:
            self._send(200, f.read(), ctype)

    def do_POST(self):
        body = self.rfile.read(int(self.headers.get("Content-Length", 0))).decode() or "{}"
        if self.path == "/burn":
            burn_id = f"mock{int(time.time())}"
            threading.Thread(target=burn.run_seeded_burn, args=(burn_id,), daemon=True).start()
            return self._send(202, {"burn_id": burn_id, "duration_s": 10.0, "hz": 2000, "rows": 20000,
                                    "source": "kinesis-pipe"})
        r = poll.handler({"rawPath": self.path, "body": body}, None)
        self._send(r["statusCode"], r["body"].encode())

    def log_message(self, *a):
        pass


if __name__ == "__main__":
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 8721
    ThreadingHTTPServer(("127.0.0.1", port), H).serve_forever()

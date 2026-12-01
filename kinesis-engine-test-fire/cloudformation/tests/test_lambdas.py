"""Unit tests for the four Lambdas, with in-memory fakes. No AWS calls.

    python -m pytest tests/ -q      (needs boto3 importable; it is never called)
"""
import base64
import gzip
import hashlib
import importlib.util
import json
import os
import random
import sys
import unittest
from unittest import mock

HERE = os.path.dirname(os.path.abspath(__file__))
SRC = os.path.join(HERE, "..", "src")
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")


def load(name):
    spec = importlib.util.spec_from_file_location(f"{name}_app", os.path.join(SRC, name, "app.py"))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


burn = load("burn")
enrich = load("enrich")
poll = load("poll")
site = load("site")
archive = load("archive")
from botocore.exceptions import ClientError  # noqa: E402  (ships with boto3)

with gzip.open(os.path.join(SRC, "burn", "seed", "burn-2000hz.json.gz"), "rt") as f:
    SEED = json.load(f)
METRICS = enrich.METRICS
FLOW_LIMIT_LPM = 1000.0


def raw_rows(burn_id="b1", ts0=1000.0):
    """The rows exactly as the burn Lambda writes them."""
    return [dict(r, burn_id=burn_id, engine_id="GSU-RX-1", ts=ts0 + (j // 200) * 0.1, seq=j)
            for j, r in enumerate(SEED["rows"])]


def pipe_record(row, pk):
    return {"kinesisSchemaVersion": "1.0", "partitionKey": pk, "eventSource": "aws:kinesis",
            "data": base64.b64encode(json.dumps(row).encode()).decode()}


def shard_of(pk, shards=3):
    return int(hashlib.md5(pk.encode()).hexdigest(), 16) % shards


def pipe_batches(rows, rng, shards=3, max_batch=1000):
    """Split rows the way a 3-shard stream + pipe would: per shard, then random batch sizes."""
    per_shard = [[] for _ in range(shards)]
    for row in rows:
        pk = str(row["seq"] % 64)
        per_shard[shard_of(pk, shards)].append(pipe_record(row, pk))
    batches = []
    for recs in per_shard:
        i = 0
        while i < len(recs):
            n = rng.randint(1, max_batch)
            batches.append(recs[i:i + n])
            i += n
    rng.shuffle(batches)
    return batches


def direct_means(rows, bucket_ms=50):
    out = {}
    for r in rows:
        out.setdefault(int(r["t"] * 1000 // bucket_ms), []).append(r)
    return {k: {m: sum(x[m] for x in v) / len(v) for m in METRICS}
            | {"n": len(v), "flow_max": max(x["flow_rate_lpm"] for x in v)}
            for k, v in out.items()}


class EnrichMergeTest(unittest.TestCase):
    def test_20000_shuffled_rows_merge_to_200_full_frames(self):
        rng = random.Random(7)
        rows = raw_rows()
        rng.shuffle(rows)
        partials = []
        for batch in pipe_batches(rows, rng):
            partials += enrich.handler(batch, None)
        self.assertGreater(len(partials), 200, "batches must split buckets for this test to mean anything")
        rng.shuffle(partials)
        frames, state = poll.merge({}, partials, now=0.0)
        self.assertEqual(frames, [])                      # still inside the hold window
        frames, state = poll.merge(state, [], now=10.0)
        self.assertEqual(len(frames), 200)
        self.assertEqual(sum(f["n"] for f in frames), 20000)
        self.assertTrue(all(f["n"] == 100 for f in frames))
        self.assertEqual(frames[-1]["records_total"], 20000)
        self.assertEqual(max(f["n"] * 1000 // f["bucket_ms"] for f in frames), 2000)
        self.assertEqual([f["t"] for f in frames], sorted(f["t"] for f in frames))
        self.assertEqual(state["pending"], [])
        want = direct_means(rows)
        for f in frames:
            w = want[int(f["t"] * 1000 // 50)]
            self.assertEqual(f["n"], w["n"])
            self.assertAlmostEqual(f["thrust_n"], w["thrust_n"], delta=0.11)
            self.assertAlmostEqual(f["chamber_temp_c"], w["chamber_temp_c"], delta=0.11)
            self.assertAlmostEqual(f["burn_rate_kg_s"], w["burn_rate_kg_s"], delta=0.0002)
            self.assertAlmostEqual(f["chamber_pressure_bar"], w["chamber_pressure_bar"], delta=0.011)
            self.assertAlmostEqual(f["flow_rate_lpm"], w["flow_rate_lpm"], delta=0.11)
            self.assertEqual(f["flow_rate_max_lpm"], w["flow_max"])
        self.assertEqual(set(frames[0]), {"burn_id", "engine_id", "t", "ts", "thrust_n",
                                          "predicted_thrust_n", "burn_rate_kg_s", "chamber_temp_c",
                                          "chamber_pressure_bar", "flow_rate_lpm", "flow_rate_max_lpm",
                                          "n", "records_total", "late", "bucket_ms", "flink_ts"})
        over = [f for f in frames if f["flow_rate_max_lpm"] > FLOW_LIMIT_LPM]
        self.assertGreater(len(over), 0, "the seeded burn must trip the flow alarm")
        self.assertTrue(all(4.5 < f["t"] < 5.5 for f in over))
        self.assertGreater(max(f["flow_rate_max_lpm"] for f in frames), FLOW_LIMIT_LPM)

    def test_partials_across_many_polls_never_duplicate_a_bucket(self):
        rng = random.Random(11)
        rows = raw_rows()
        # Real-time-ish: each 100 ms tick's rows arrive at the pipe in that tick.
        partials_by_time = []
        for tick in range(100):
            chunk = rows[tick * 200:(tick + 1) * 200]
            for batch in pipe_batches(chunk, rng, max_batch=80):
                partials_by_time.append((tick * 0.1 + rng.uniform(0, 1.0), enrich.handler(batch, None)))
        partials_by_time.sort(key=lambda x: x[0])
        state, out, now, i = {}, [], 0.0, 0
        while now < 20.0:
            now += 0.4
            new = []
            while i < len(partials_by_time) and partials_by_time[i][0] <= now:
                new += partials_by_time[i][1]
                i += 1
            frames, state = poll.merge(state, new, now)
            state = json.loads(json.dumps(state))  # round-trip like the page does
            state = poll.clean_state(state)
            out += frames
        keys = [(f["burn_id"], int(f["t"] * 1000 // 50)) for f in out]
        self.assertEqual(len(keys), len(set(keys)))
        b = state["burns"]["b1"]
        self.assertEqual(b["total"], 20000)
        self.assertEqual(sum(f["n"] for f in out) + b["late"], 20000)
        self.assertEqual(b["late"], 0, "1.5 s hold should cover a 1 s pipe batching window")
        self.assertEqual(max(f["records_total"] for f in out), 20000)
        self.assertEqual(len(out), 200)
        self.assertTrue(all(f["n"] == 100 for f in out))

    def test_flow_max_is_max_of_maxes_and_flow_mean_is_weighted(self):
        a = {"burn_id": "b", "t": 0.010, "n": 1, "bucket_ms": 50, "ts": 1, **{m: 10.0 for m in METRICS},
             "flow_rate_lpm": 900.0, "flow_rate_max_lpm": 1200.0}
        b = {"burn_id": "b", "t": 0.040, "n": 3, "bucket_ms": 50, "ts": 2, **{m: 20.0 for m in METRICS},
             "flow_rate_lpm": 980.0, "flow_rate_max_lpm": 1010.0}
        _, st = poll.merge({}, [a, b], now=0)
        st = poll.clean_state(json.loads(json.dumps(st)))   # pending state round-trips the page
        frames, _ = poll.merge(st, [], now=5)
        self.assertEqual(frames[0]["flow_rate_lpm"], 960.0)
        self.assertEqual(frames[0]["flow_rate_max_lpm"], 1200.0)

    def test_enrich_flow_max(self):
        rows = [dict(burn_id="b", t=0.001 * i, flow_rate_lpm=v, **{m: 0 for m in METRICS if m != "flow_rate_lpm"})
                for i, v in enumerate([990.0, 1005.5, 999.0])]
        f, = enrich.reduce_rows(rows, now=0)
        self.assertEqual(f["flow_rate_max_lpm"], 1005.5)
        self.assertEqual(f["flow_rate_lpm"], 998.2)

    def test_late_partial_counts_but_does_not_resend(self):
        f1 = {"burn_id": "b", "t": 0.01, "n": 3, "bucket_ms": 50, "ts": 1, **{m: 1.0 for m in METRICS}}
        frames, st = poll.merge({}, [f1], now=0)
        frames, st = poll.merge(st, [], now=5)
        self.assertEqual(len(frames), 1)
        frames, st = poll.merge(st, [dict(f1, n=2)], now=6)
        self.assertEqual(frames, [])
        self.assertEqual(st["burns"]["b"], {"total": 5, "late": 2, "last": 0})

    def test_weighted_mean(self):
        a = {"burn_id": "b", "t": 0.010, "n": 1, "bucket_ms": 50, "ts": 1, **{m: 10.0 for m in METRICS}}
        b = {"burn_id": "b", "t": 0.040, "n": 3, "bucket_ms": 50, "ts": 2, **{m: 20.0 for m in METRICS}}
        _, st = poll.merge({}, [a, b], now=0)
        frames, _ = poll.merge(st, [], now=5)
        self.assertEqual(frames[0]["thrust_n"], 17.5)
        self.assertAlmostEqual(frames[0]["t"], 0.0325, delta=0.0006)  # page t is rounded to ms
        self.assertEqual(frames[0]["ts"], 2)

    def test_enrich_skips_junk(self):
        junk = [{"data": "not-base64!!"}, {"data": base64.b64encode(b"[1,2]").decode()}, "x", {}]
        good = pipe_record(raw_rows()[0], "0")
        self.assertEqual(len(enrich.handler(junk + [good], None)), 1)
        self.assertEqual(enrich.handler({"not": "a list"}, None), [])


class SeedTest(unittest.TestCase):
    def test_seed_flow_crosses_1000_lpm_around_5_s(self):
        rows = SEED["rows"]
        self.assertEqual(len(rows), 20000)
        self.assertTrue(all("flow_rate_lpm" in r for r in rows))
        self.assertGreater(max(r["flow_rate_lpm"] for r in rows), FLOW_LIMIT_LPM)
        over = [r["t"] for r in rows if r["flow_rate_lpm"] > FLOW_LIMIT_LPM]
        self.assertTrue(4.55 < min(over) and max(over) < 5.45, (min(over), max(over)))
        # The 50 ms frame means cross once: one contiguous block of buckets.
        means = [sum(r["flow_rate_lpm"] for r in rows[b * 100:(b + 1) * 100]) / 100 for b in range(200)]
        idx = [b for b, m in enumerate(means) if m > FLOW_LIMIT_LPM]
        self.assertEqual(idx, list(range(idx[0], idx[-1] + 1)))
        self.assertTrue(all(r["flow_rate_lpm"] < 50 for r in rows if r["t"] >= 8.0))

    def test_seed_file_matches_generator(self):
        spec = importlib.util.spec_from_file_location("make_seed", os.path.join(HERE, "..", "tools", "make_seed.py"))
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        self.assertEqual(mod.build(), SEED)


class FakeKinesis:
    class exceptions:
        class ExpiredIteratorException(Exception):
            pass

        class ProvisionedThroughputExceededException(Exception):
            pass

    def __init__(self, records=None):
        self.records = records or []
        self.pos = 0
        self.puts = []

    def list_shards(self, StreamName):
        return {"Shards": [{"ShardId": "shardId-fake-0"}]}

    def get_shard_iterator(self, StreamName, ShardId, ShardIteratorType):
        assert ShardIteratorType == "LATEST"
        return {"ShardIterator": f"it-{self.pos}"}

    def get_records(self, ShardIterator, Limit):
        start = int(ShardIterator.split("-")[1])
        recs = self.records[start:start + Limit]
        return {"Records": [{"Data": json.dumps(r).encode()} for r in recs],
                "NextShardIterator": f"it-{start + len(recs)}"}

    def put_records(self, StreamName, Records):
        self.puts.append(Records)
        return {"Records": [{"SequenceNumber": "1"} for _ in Records]}


class PollHandlerTest(unittest.TestCase):
    def test_handler_round_trip(self):
        partials = enrich.reduce_rows(raw_rows()[:400], now=1.0)
        fake = FakeKinesis(partials)
        with mock.patch.object(poll, "_kin", fake), mock.patch.object(poll, "HOLD_MS", 0):
            r1 = poll.handler({"rawPath": "/poll", "body": json.dumps({"iterators": None})}, None)
            body = json.loads(r1["body"])
            self.assertEqual(r1["statusCode"], 200)
            self.assertEqual(set(body), {"rows", "iterators", "latency_ms", "server_time", "source"})
            r2 = poll.handler({"rawPath": "/poll", "body": json.dumps({"iterators": body["iterators"]})}, None)
            body2 = json.loads(r2["body"])
        got = body["rows"] + body2["rows"]
        self.assertEqual(sum(f["n"] for f in got), 400)
        self.assertEqual(len(got), 4)

    def test_rejects_bad_state(self):
        for bad in ([1], {"pending": "x"}, {"shards": {"a": 1}}, {"pending": [{"burn_id": "b", "n": "1"}]},
                    {"pending": [{"burn_id": "b", **{k: float("nan") for k in ("n", "t")}}]}):
            r = poll.handler({"rawPath": "/poll", "body": json.dumps({"iterators": bad})}, None)
            self.assertEqual(r["statusCode"], 400, bad)
        self.assertEqual(poll.handler({"rawPath": "/poll", "body": "{"}, None)["statusCode"], 400)
        self.assertEqual(poll.handler({"rawPath": "/nope"}, None)["statusCode"], 404)


class BurnTest(unittest.TestCase):
    def test_seeded_burn_sends_20000_rows_on_64_keys(self):
        fake, clock = FakeKinesis(), [100.0]

        def sleep(s):
            clock[0] += s

        with mock.patch.object(burn, "_kin", fake), mock.patch.object(burn, "STREAM", "raw"):
            summary = burn.run_seeded_burn("abc123", sleep=sleep, clock=lambda: clock[0])
        recs = [r for batch in fake.puts for r in batch]
        self.assertEqual(summary["sent"], 20000)
        self.assertEqual(summary["failed"], 0)
        self.assertEqual(len(recs), 20000)
        self.assertTrue(all(len(b) <= 500 for b in fake.puts))
        self.assertEqual(len({r["PartitionKey"] for r in recs}), 64)
        row = json.loads(recs[0]["Data"])
        self.assertEqual(set(row), {"t", "thrust_n", "predicted_thrust_n", "burn_rate_kg_s",
                                    "chamber_temp_c", "chamber_pressure_bar", "flow_rate_lpm", "burn_id", "engine_id",
                                    "ts", "seq"})
        self.assertGreater(max(json.loads(r["Data"])["flow_rate_lpm"] for r in recs), FLOW_LIMIT_LPM)
        self.assertAlmostEqual(clock[0] - 100.0, 9.9, places=6)   # 100 ticks of 100 ms, real time

    def test_api_dispatches_async(self):
        lam = mock.Mock()
        ctx = mock.Mock(invoked_function_arn="arn:aws:lambda:us-east-1:ACCOUNT:function:f")
        with mock.patch.object(burn, "_lam", lam):
            r = burn.handler({"rawPath": "/burn", "body": "{}"}, ctx)
        self.assertEqual(r["statusCode"], 202)
        kwargs = lam.invoke.call_args.kwargs
        self.assertEqual(kwargs["InvocationType"], "Event")
        self.assertEqual(json.loads(kwargs["Payload"])["burn_id"], json.loads(r["body"])["burn_id"])

    def test_bad_burn_id(self):
        with self.assertRaises(ValueError):
            burn.handler({"action": "burn", "burn_id": "../x"}, None)


class PollKinesisErrorTest(unittest.TestCase):
    def client_error(self, code):
        return ClientError({"Error": {"Code": code, "Message": "x"}}, "GetRecords")

    def test_invalid_iterator_is_400_json(self):
        fake = FakeKinesis()
        fake.get_records = mock.Mock(side_effect=self.client_error("InvalidArgumentException"))
        with mock.patch.object(poll, "_kin", fake):
            r = poll.handler({"rawPath": "/poll", "body": json.dumps(
                {"iterators": {"shards": {"shardId-0": "forged"}}})}, None)
        self.assertEqual(r["statusCode"], 400)
        self.assertEqual(r["headers"]["Content-Type"], "application/json")
        self.assertEqual(json.loads(r["body"]), {"error": "invalid shard iterator"})

    def test_other_client_error_is_400_json(self):
        fake = FakeKinesis()
        fake.list_shards = mock.Mock(side_effect=self.client_error("AccessDeniedException"))
        with mock.patch.object(poll, "_kin", fake):
            r = poll.handler({"rawPath": "/poll", "body": json.dumps({"iterators": None})}, None)
        self.assertEqual(r["statusCode"], 400)
        self.assertEqual(json.loads(r["body"]), {"error": "kinesis request failed",
                                                 "code": "AccessDeniedException"})

    def test_throughput_exceeded_keeps_iterator(self):
        fake = FakeKinesis()
        fake.get_records = mock.Mock(side_effect=FakeKinesis.exceptions.ProvisionedThroughputExceededException())
        with mock.patch.object(poll, "_kin", fake):
            r = poll.handler({"rawPath": "/poll", "body": json.dumps(
                {"iterators": {"shards": {"shardId-0": "it-7"}}})}, None)
        self.assertEqual(r["statusCode"], 200)
        self.assertEqual(json.loads(r["body"])["iterators"]["shards"], {"shardId-0": "it-7"})


class NoSuchBucket(Exception):
    pass


def fake_s3():
    s3 = mock.Mock()
    s3.exceptions.NoSuchBucket = NoSuchBucket
    return s3


def cfn_event(kind, logical, **props):
    return {"RequestType": kind, "ResponseURL": "https://example.invalid/cb", "StackId": "s",
            "RequestId": "r", "LogicalResourceId": logical, "ResourceProperties": props}


def run_custom_resource(mod, ev, s3, remaining_ms=lambda: 300000):
    """Run a custom-resource handler with fake S3, a fake response URL and a fake clock."""
    sent = []

    class Resp:
        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def read(self):
            return b""

    def urlopen(req, timeout):
        sent.append(json.loads(req.data))
        return Resp()

    ctx = mock.Mock(log_stream_name="ls")
    ctx.get_remaining_time_in_millis.side_effect = remaining_ms
    with mock.patch.object(mod, "_s3", s3), mock.patch.object(mod.urllib.request, "urlopen", urlopen):
        mod.handler(ev, ctx)
    return sent


def countdown(start_ms, step_ms):
    """A Lambda clock that loses step_ms every time it is read."""
    left = [start_ms + step_ms]

    def read():
        left[0] -= step_ms
        return left[0]
    return read


class ArchiveTest(unittest.TestCase):
    def event(self, kind, flag):
        return cfn_event(kind, "ArchiveCleanup", Bucket="arch", DeleteArchiveOnTeardown=flag)

    def test_kept_by_default(self):
        for kind in ("Create", "Update", "Delete"):
            s3 = fake_s3()
            sent = run_custom_resource(archive, self.event(kind, "false"), s3)
            self.assertEqual(sent[0]["Status"], "SUCCESS")
            self.assertEqual(s3.method_calls, [], kind)

    def test_create_and_update_never_touch_s3_even_when_true(self):
        for kind in ("Create", "Update"):
            s3 = fake_s3()
            sent = run_custom_resource(archive, self.event(kind, "true"), s3)
            self.assertEqual(sent[0]["Status"], "SUCCESS")
            self.assertEqual(s3.method_calls, [], kind)

    def test_deleted_when_asked(self):
        s3 = fake_s3()
        s3.get_paginator.return_value.paginate.return_value = [
            {"Versions": [{"Key": "a", "VersionId": "null"}], "DeleteMarkers": []}]
        sent = run_custom_resource(archive, self.event("Delete", "true"), s3)
        s3.delete_bucket.assert_called_once_with(Bucket="arch")
        self.assertEqual(sent[0]["Status"], "SUCCESS")
        self.assertEqual(sent[0]["Data"], {"Removed": 1})

    def test_stops_before_deadline_and_reports_failed(self):
        s3 = fake_s3()
        pages = [{"Versions": [{"Key": f"k{p}-{i}", "VersionId": "null"} for i in range(1000)]}
                 for p in range(50)]
        s3.get_paginator.return_value.paginate.return_value = pages
        # 120 s left at the start, 10 s per read: stops once fewer than 30 s remain.
        sent = run_custom_resource(archive, self.event("Delete", "true"), s3, countdown(120000, 10000))
        self.assertEqual(len(sent), 1)
        self.assertEqual(sent[0]["Status"], "FAILED")
        self.assertIn("OutOfTime", sent[0]["Reason"])
        self.assertIn("Lambda timeout", sent[0]["Reason"])
        self.assertLess(s3.delete_objects.call_count, 50)
        s3.delete_bucket.assert_not_called()

    def test_send_failure_does_not_raise(self):
        s3 = fake_s3()
        ctx = mock.Mock(log_stream_name="ls")
        ctx.get_remaining_time_in_millis.return_value = 300000
        with mock.patch.object(archive, "_s3", s3), \
                mock.patch.object(archive.urllib.request, "urlopen", side_effect=OSError("net down")):
            archive.handler(self.event("Delete", "false"), ctx)   # must return, not raise


def template_resource(name):
    """Text of one top-level resource block in template.yaml (no YAML library needed)."""
    with open(os.path.join(HERE, "..", "template.yaml")) as f:
        lines = f.read().split("\n")
    start = lines.index(f"  {name}:")
    end = next(i for i in range(start + 1, len(lines))
               if lines[i].startswith("  ") and not lines[i].startswith("   ") and lines[i].strip()
               or lines[i].startswith("Outputs:"))
    return "\n".join(lines[start:end])


class CustomResourceIamTest(unittest.TestCase):
    def test_site_role_touches_only_the_site_bucket(self):
        role = template_resource("SiteDeployerRole")
        self.assertIn("SiteBucket.Arn", role)
        self.assertNotIn("ArchiveBucket", role)
        self.assertNotIn("s3:DeleteBucket", role)

    def test_archive_role_touches_only_the_archive_bucket_and_only_when_asked(self):
        role = template_resource("ArchiveCleanupRole")
        self.assertNotIn("SiteBucket", role)
        self.assertIn("ArchiveBucket.Arn", role)
        # Every S3 statement sits inside an !If on DeleteArchive.
        blocks = role.split("- !If")
        self.assertEqual(len(blocks), 3)
        self.assertNotIn("s3:", blocks[0])
        for b in blocks[1:]:
            self.assertIn("- DeleteArchive", b)
            self.assertIn("AWS::NoValue", b)

    def test_each_custom_resource_uses_its_own_function(self):
        self.assertIn("ServiceToken: !GetAtt SiteDeployerFunction.Arn", template_resource("SiteContent"))
        self.assertIn("ServiceToken: !GetAtt ArchiveCleanupFunction.Arn", template_resource("ArchiveCleanup"))
        self.assertIn("Role: !GetAtt ArchiveCleanupRole.Arn", template_resource("ArchiveCleanupFunction"))
        self.assertIn("Role: !GetAtt SiteDeployerRole.Arn", template_resource("SiteDeployerFunction"))

    def test_burn_throttle(self):
        self.assertIn("POST /burn: { ThrottlingRateLimit: 0.2, ThrottlingBurstLimit: 1 }",
                      template_resource("ApiStage"))


class SiteTest(unittest.TestCase):
    def event(self, kind, **props):
        return cfn_event(kind, "SiteContent", **{"Bucket": "bkt", "ApiUrl": "https://api.example/",
                                                 "Variant": "kinesis-pipe", "Region": "us-east-1", **props})

    def run_handler(self, ev, s3, remaining_ms=lambda: 300000):
        if not isinstance(s3.exceptions.NoSuchBucket, type):
            s3.exceptions.NoSuchBucket = NoSuchBucket
        return run_custom_resource(site, ev, s3, remaining_ms)

    def test_delete_empties_only_the_site_bucket(self):
        s3 = fake_s3()
        s3.get_paginator.return_value.paginate.return_value = [
            {"Versions": [{"Key": "index.html", "VersionId": "null"}]}]
        sent = self.run_handler(self.event("Delete"), s3)
        self.assertEqual(sent[0]["Status"], "SUCCESS")
        s3.get_paginator.return_value.paginate.assert_called_once_with(Bucket="bkt")
        s3.delete_bucket.assert_not_called()

    def test_site_stops_before_deadline_and_reports_failed(self):
        s3 = fake_s3()
        s3.get_paginator.return_value.paginate.return_value = [
            {"Versions": [{"Key": f"k{i}", "VersionId": "null"} for i in range(1000)]} for _ in range(50)]
        sent = self.run_handler(self.event("Delete"), s3, countdown(60000, 10000))
        self.assertEqual(sent[0]["Status"], "FAILED")
        self.assertIn("Lambda timeout", sent[0]["Reason"])
        self.assertLess(s3.delete_objects.call_count, 50)

    def test_create_out_of_time_reports_failed(self):
        s3 = fake_s3()
        sent = self.run_handler(self.event("Create"), s3, lambda: 1000)
        self.assertEqual(sent[0]["Status"], "FAILED")
        s3.put_object.assert_not_called()

    def test_create_uploads_and_writes_config(self):
        s3 = mock.Mock()
        sent = self.run_handler(self.event("Create"), s3)
        self.assertEqual(sent[0]["Status"], "SUCCESS")
        keys = {c.kwargs["Key"]: c.kwargs for c in s3.put_object.call_args_list}
        self.assertEqual(set(keys), {"index.html", "app.js", "styles.css", "config.js"})
        cfg = keys["config.js"]["Body"].decode()
        self.assertIn('"apiUrl": "https://api.example"', cfg)
        self.assertIn('"variant": "kinesis-pipe"', cfg)
        self.assertEqual(keys["index.html"]["ContentType"], "text/html")

    def test_failure_is_reported(self):
        s3 = mock.Mock()
        s3.put_object.side_effect = RuntimeError("boom")
        sent = self.run_handler(self.event("Create"), s3)
        self.assertEqual(sent[0]["Status"], "FAILED")
        self.assertIn("boom", sent[0]["Reason"])


if __name__ == "__main__":
    unittest.main(verbosity=2)

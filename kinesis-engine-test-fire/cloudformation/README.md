# Rocket test stand: Kinesis + EventBridge Pipe variant

A one-stack CloudFormation demo. Press **Initiate Burn** on a web page and a recorded
10-second, 2,000 Hz static-fire burn (20,000 telemetry rows) streams through Amazon Kinesis.
An EventBridge Pipe reduces it to 50 ms frames and the page charts thrust, predicted thrust,
chamber temperature, burn rate, chamber pressure, propellant flow rate (L/min), total impulse,
burn time, latency, record count and peak record rate. A **FLOW HIGH** alarm fires when flow
crosses 1000 L/min. Firehose archives every raw row to S3.

This is a **demo / proof of concept**. It is not production, not flight software, and not
FedRAMP authorized. It has not yet been deployed to a live AWS account; it has been checked
with unit tests, local mocks and static scanners only.

**The telemetry is synthetic.** `tools/make_seed.py` generates all 20,000 rows from simple
formulas and a fixed random seed. They do not come from any real engine or test.
`python3 tools/make_seed.py` rewrites `src/burn/seed/burn-2000hz.json.gz` with the same rows.

New to AWS? Follow [WALKTHROUGH.md](WALKTHROUGH.md). It assumes no cloud experience.

## Architecture

```mermaid
flowchart LR
  page["Web page<br/>(CloudFront + private S3)"] -- "POST /burn" --> api["HTTP API<br/>(throttled, no auth)"]
  api --> burn["Burn Lambda<br/>replays 20,000 rows<br/>at 2,000 rows/s"]
  burn -- "PutRecords<br/>64 partition keys" --> raw[("Kinesis raw stream<br/>3 shards, KMS")]
  raw --> pipe["EventBridge Pipe<br/>LATEST, 1 s batch window"]
  pipe <--> enrich["Enrichment Lambda<br/>batch -> 50 ms partial frames"]
  pipe --> frames[("Kinesis frames stream<br/>1 shard, KMS")]
  raw --> fh["Firehose"] --> s3[("S3 archive<br/>gzip, 30-day expiry")]
  page -- "POST /poll" --> api
  api --> poll["Poll Lambda<br/>merges partials by n-weighted mean"]
  poll --> frames
```

## How the 50 ms frames are built

1. The pipe reads each raw shard separately, so one 50 ms bucket of rows is usually split
   across up to 3 batches (one per shard), and sometimes across two batches of one shard.
2. The enrichment Lambda groups each batch by `(burn_id, floor(t * 1000 / 50))` and returns
   one **partial** frame per group: the mean of each metric and `n`, the number of rows.
   Field names match the Flink `Frame.java` (`burn_id, engine_id, t, ts, thrust_n,
   predicted_thrust_n, burn_rate_kg_s, chamber_temp_c, chamber_pressure_bar, flow_rate_lpm,
   flow_rate_max_lpm, n, records_total, late, bucket_ms, flink_ts`). `flow_rate_max_lpm` is
   the largest raw `flow_rate_lpm` in the bucket.
3. The pipe writes the partials to the frames stream.
4. The poll Lambda merges partials with the same bucket by n-weighted mean and holds each
   bucket for 1.5 s after its first partial arrives, so the parts from all shards land
   before it is sent. A partial that arrives later still counts toward `records_total` and
   `late` but does not change a frame already sent. `flow_rate_max_lpm` merges as the max of
   the partial maxes, not a mean.

## Propellant flow and the FLOW HIGH alarm

Each seed row has `flow_rate_lpm`: synthetic propellant flow in liters per minute, about
900 L/min at full throttle with a surge centred on t = 5.0 s. The surge peaks near
1,190 L/min and keeps the 50 ms frames above 1000 L/min from about t = 4.6 s to 5.35 s.

The page shows a **Flow rate** readout in L/min and a **Propellant flow (L/min)** chart with a
dashed line at the limit. The engine drawing has a propellant tank feeding LOX and RP-1 tubes
into the injector. Stripes move along the tubes at a speed proportional to flow, and the tubes
turn red when a frame in the newest batch peaks over the limit. With the OS setting
"reduce motion" the stripes are solid and still.

When any frame's `flow_rate_max_lpm` exceeds the limit, a red banner reads
`FLOW HIGH: <peak> L/min at t=<s>` (`role="alert"`) with the number of alarm frames and the
time of the first crossing, and the status turns red. It stays up after the burn and clears
when the next burn starts. The limit is `flowLimitLpm` in `config.js`; if it is missing or not
a positive number the page uses 1000.

**Honest note on flow rate.** 1000 L/min of mixed LOX/RP-1 (about 1.0 kg/L) is roughly
17 kg/s, far above the 0.83 kg/s burn rate of a 1.8 kN engine. `flow_rate_lpm` is a
synthetic demo signal, not derived from burn rate; it exists to exercise the alarm path.

**records_total, compared with Flink.** A pipe has no state, so `records_total` is the running
sum of `n` per burn, computed by the poll Lambda. The poll Lambda is stateless too, so that
sum (and any buckets still on hold) rides in the `iterators` object the page sends back on
every poll. The Flink variant keeps the same count in Flink keyed state on the server. The
effect: here the count is per browser tab and resets on reload. In Flink, every viewer
sees the same server-side count.

## Deploy (summary)

```bash
ACCOUNT=$(aws sts get-caller-identity --query Account --output text)
REGION=$(aws configure get region || echo us-east-1)
BUCKET=rocket-pipe-artifacts-${ACCOUNT}-${REGION}
aws s3 mb s3://${BUCKET} --region ${REGION}
aws cloudformation package --template-file template.yaml --s3-bucket ${BUCKET} --output-template-file packaged.yaml
aws cloudformation deploy --template-file packaged.yaml --stack-name rocket-pipe --capabilities CAPABILITY_IAM --region ${REGION}
aws cloudformation describe-stacks --stack-name rocket-pipe --query "Stacks[0].Outputs" --output table --region ${REGION}
```

Every parameter has a default. The stack name must be 50 characters or fewer. Teardown and
costs are covered in the walkthrough. **The stack costs about USD 0.06 per hour while it
exists, even when idle.** Delete it when you are done.

| Parameter | Default | Meaning |
|---|---|---|
| `ShardCount` | 3 | Raw stream shards. 1,000 records/s each; the burn writes 2,000/s. |
| `ArchiveRetentionDays` | 30 | S3 lifecycle expiry for archived raw rows. |
| `DeleteArchiveOnTeardown` | false | `true` empties and deletes the archive bucket on stack delete. |
| `ReserveLambdaConcurrency` | false | `true` reserves burn 3 / poll 5. Fails on new accounts limited to 10 concurrent executions. |
| `SiteRevision` | 1 | Change it to recopy the site files on an update. |

## Security posture

- No credentials, account IDs, ARNs, or API URLs in the code. The page learns its API URL from
  `config.js`, which a custom resource writes at deploy time.
- One IAM role per function, scoped to the one stream, bucket, or log group it uses. The
  site-copy custom resource can touch only the site bucket. Archive cleanup is a separate
  function and role that can touch only the archive bucket, and it has S3 delete
  permissions only when `DeleteArchiveOnTeardown=true`. Both custom resources stop 30 s
  before their Lambda timeout and report FAILED with a reason, so CloudFormation never waits
  an hour for an answer. The pipe
  and Firehose trust policies check `aws:SourceAccount` and `aws:SourceArn`. The Lambda
  execution-role trust policies do not add those conditions: AWS does not document that
  Lambda supplies them when it assumes an execution role, and a condition that is never
  supplied would block the function from starting. The Lambda invoke permissions for the
  API do check `SourceAccount` and `SourceArn`.
- Streams use KMS (`alias/aws/kinesis`). Buckets use SSE-S3, block all public access, deny
  non-TLS requests, and enforce bucket-owner object ownership. The site bucket is readable
  only by this CloudFront distribution (origin access control).
- **The HTTP API has no authentication.** Anyone with the URL can start a burn. Throttles
  (burn 0.2 request/s with a burst of 1, so one burn per 5 s and at most about 2 burn
  Lambdas running at once; poll 10 request/s with a burst of 20) and CORS limited to the
  CloudFront domain bound the damage. CORS only stops other web pages, not scripts. On
  accounts with a 1,000 concurrency limit, `ReserveLambdaConcurrency=true` also caps the
  functions. Do not share the URL widely, and delete the stack after the demo.
- **Viewer limit.** The frames stream has one shard, and Kinesis allows 5 GetRecords calls
  per second per shard. Each open page polls 2.5 times per second, so two pages use the
  whole budget. Extra viewers (or a script hammering `/poll`) get throttled reads, which
  the poll Lambda retries on the next poll, so every page updates less smoothly. A bad or
  forged shard iterator gets a 400 JSON error, not a 500.

Scan results and the reasons for each accepted finding are in
[WALKTHROUGH.md](WALKTHROUGH.md#what-this-demo-does-not-cover).

## Layout

```
template.yaml            the whole stack
src/burn/                Burn Lambda + the 20,000-row seed
src/enrich/              Pipe enrichment Lambda
src/poll/                Poll Lambda (merge)
src/site/                Site-copy custom resource Lambda + www/ (the page)
src/archive/             Archive-cleanup custom resource Lambda
tools/make_seed.py       generates the synthetic 20,000-row seed
tests/test_lambdas.py    unit tests with fakes (python -m unittest tests/test_lambdas.py)
tests/mock_api.py        whole stack in memory on 127.0.0.1, runs the real Lambda code
tests/page_test.mjs      Playwright check of the page against the mock
```

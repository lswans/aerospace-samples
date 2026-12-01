# Walkthrough: stream a static-fire burn through AWS (Kinesis + EventBridge Pipe)

You will deploy a small cloud data path for one engine test, fire a recorded burn
through it, look at the raw data in two places, and then delete everything. Expect about
45 minutes, most of it waiting. You need an AWS account and a web browser. You do not need
to install anything.

> **Not yet live-deployed.** Nobody has deployed this template to AWS yet. Every "Expected"
> output below comes from the design and from local mocks (`tests/mock_api.py` runs the real
> Lambda code against in-memory streams). Your real outputs may differ. If a step fails, the
> [troubleshooting table](#troubleshooting) is the first place to look.

> **Demo, not production, not FedRAMP authorized.** This is a proof of concept for learning.
> It is not flight software, not a test-stand control system, and not suitable for ITAR or
> export-controlled data. The [gaps section](#what-this-demo-does-not-cover) lists what a
> mission environment would need.

## The services, in test-stand terms

| AWS service | What it does here | Test-stand analogy |
|---|---|---|
| CloudShell | A terminal in your browser, already signed in to your account | A control-room workstation that is already logged in |
| CloudFormation | Builds every resource from one file (`template.yaml`) and deletes them together | A build-to-print drawing package plus its work order |
| Lambda | Runs a short Python function when something calls it, then stops | A flight-software task that wakes on an interrupt |
| Kinesis Data Streams | Holds an ordered, time-stamped feed of records for 24 h | The data acquisition system's high-rate recorder |
| Shard | One fixed-capacity lane of a stream (1,000 records/s in) | One recorder channel with a fixed bandwidth |
| EventBridge Pipe | Reads one stream, calls a function on each batch, writes the result to another stream | A signal-conditioning harness between two buses |
| Enrichment Lambda | Averages each 50 ms of rows into one frame | A decimation filter: 2,000 Hz in, 20 Hz out |
| Firehose | Copies every raw record into S3 files once a minute | The tape recorder that dumps to the data vault |
| S3 | Stores files (the archive and the web page) | The data vault |
| API Gateway (HTTP API) | The two web addresses the page calls: `/burn` and `/poll` | The firing-console buttons |
| CloudFront | Serves the page over HTTPS from a private bucket | The display-wall repeater in the viewing room |
| IAM role | The exact permissions one component has | A badge that opens only the bays one tech needs |
| KMS | Encrypts the streams at rest | The safe holding the recorder's encryption keys |

## What happens when you press Initiate Burn

```mermaid
flowchart LR
  page["Web page"] -- "POST /burn" --> burn["Burn Lambda"]
  burn -- "2,000 rows/s" --> raw[("Kinesis raw stream, 3 shards")]
  raw --> pipe["EventBridge Pipe"] <--> enrich["Enrichment Lambda<br/>50 ms partial frames"]
  pipe --> frames[("Kinesis frames stream, 1 shard")]
  raw --> fh["Firehose"] --> s3[("S3 archive")]
  page -- "POST /poll every 0.4 s" --> poll["Poll Lambda<br/>merges partial frames"] --> frames
```

The burn is a recording: the same 20,000 rows (10 s at 2,000 Hz) every time, so you can
check that all 20,000 arrived. Because each raw shard is read separately, one 50 ms window of
rows is usually split across shards. The enrichment Lambda therefore makes *partial*
frames, and the poll Lambda adds them back together (weighted by row count `n`) before the
page draws them. That merge is the job a Flink application does in the sibling variant.

## Before you start: cost

**This stack is not free while it exists.** The AWS Free Tier "always free" offers do not cover
Kinesis Data Streams, Firehose, or EventBridge Pipes. Prices below are us-east-1 list prices
from the AWS pricing pages ([Kinesis](https://aws.amazon.com/kinesis/data-streams/pricing/),
[EventBridge](https://aws.amazon.com/eventbridge/pricing/),
[Firehose](https://aws.amazon.com/firehose/pricing/)), read on 2026-11-26. Check them
before you deploy, since prices change.

| Item | Rate | This stack |
|---|---|---|
| Kinesis shard-hours | USD 0.015 per shard-hour | 4 shards (3 raw + 1 frames) = **USD 0.06/hour, USD 1.44/day, about USD 43/month if left running** |
| Kinesis PUT payload units | USD 0.014 per million 25 KB units | 20,000 per burn, about USD 0.0003 |
| EventBridge Pipes | USD 0.40 per million requests (64 KB chunks) | A few hundred requests per burn, well under USD 0.001 |
| Firehose ingestion | Billed per GB ingested (see its pricing page for rounding rules) | Under a cent per burn |
| Lambda, HTTP API, CloudFront, S3, CloudWatch Logs | Per request or GB | Covered by free-tier allowances at demo volume |

A one-hour session with a few burns costs well under USD 0.25. New AWS accounts get
[Free Tier credits](https://aws.amazon.com/free/) that cover that. The charge that matters
is leaving the stack running: step 13 deletes it. Step 2 sets up an email alert in case
you forget.

To read the live shard price yourself (read-only, run in CloudShell after step 5):

```bash
aws pricing get-products --region us-east-1 --service-code AmazonKinesis --filters Type=TERM_MATCH,Field=regionCode,Value=${REGION} --output json | jq -r '.PriceList[] | fromjson | select(.product.attributes.usagetype | test("ShardHour")) | [.product.attributes.usagetype, (.terms.OnDemand[].priceDimensions[].pricePerUnit.USD)] | @tsv'
```

Expected: a few lines, one per shard-hour usage type. The provisioned shard-hour line
should read about `0.015`.

## Steps

All commands go in CloudShell. Copy each block whole, paste it, and press Enter. Text after
"Expected" shows what you should see. Values like account numbers will differ.

### 1. Sign in and open CloudShell

1. Sign in to the [AWS Management Console](https://console.aws.amazon.com/).
   Use an IAM user or IAM Identity Center user that can create IAM roles,
   not the root user.
2. In the region menu at the top right, choose **US East (N. Virginia) us-east-1**. Any
   region with Kinesis, EventBridge Pipes and Firehose works. Stay in one region throughout.
3. Click the terminal icon (**CloudShell**) in the top bar, next to the search box. Wait for
   a prompt that ends in `$`.

### 2. Set a budget alert (before you deploy anything)

A budget sends you an email when spending passes an amount you choose. It does not stop
or delete anything, so you still have to do step 13. AWS does not charge for budgets
without actions ([AWS Budgets FAQ](https://aws.amazon.com/aws-cost-management/aws-budgets/faqs/)).

1. In the console search box at the top, type **Budgets** and open **Budgets**
   (part of **Billing and Cost Management**).
2. Click **Create budget**.
3. Under **Budget setup**, choose **Use a template (simplified)**.
4. Under **Templates**, choose **Monthly cost budget**.
5. **Budget name**: `rocket-demo`. **Enter your budgeted amount**: `5` (USD).
6. **Email recipients**: your email address.
7. Click **Create budget**.

Expected: `rocket-demo` appears in the budgets list. AWS emails you when actual spend
reaches 85% and 100% of USD 5, and when it forecasts you will pass 100%.

Billing data updates a few times a day, so the email can arrive hours after the spend.
If you see an access-denied message, your user cannot see billing. Ask the account owner
to create the budget, or to turn on **IAM user and role access to Billing information**
in the account settings.

### 3. Check who you are signed in as

```bash
aws sts get-caller-identity
```

Expected (your numbers will differ):

```
{
    "UserId": "AIDA...",
    "Account": "<your 12-digit account ID>",
    "Arn": "arn:aws:iam::<account>:user/<your name>"
}
```

If you see an error, CloudShell is not signed in. Close and reopen it.

### 4. Get the project files

If the project is in a Git repository, clone it (replace the URL with the real one):

```bash
git clone https://github.com/YOUR-ORG/rocket-test-stand.git
cd rocket-test-stand/oss/kinesis-pipe
```

If you have a zip file instead: in CloudShell choose **Actions > Upload file**, pick the
zip, then run:

```bash
unzip -q rocket-test-stand.zip
cd rocket-test-stand/oss/kinesis-pipe
```

Check you are in the right folder:

```bash
ls
```

Expected: `README.md  WALKTHROUGH.md  src  template.yaml  tests  tools` (plus `evidence` if included).

### 5. Set three names you will reuse

```bash
ACCOUNT=$(aws sts get-caller-identity --query Account --output text)
REGION=$(aws configure get region || echo us-east-1)
STACK=rocket-pipe
BUCKET=rocket-pipe-artifacts-${ACCOUNT}-${REGION}
echo "${STACK} ${BUCKET} ${REGION}"
```

Expected: `rocket-pipe rocket-pipe-artifacts-<account>-us-east-1 us-east-1`

If CloudShell restarts (it times out after about 20 minutes idle), rerun this block.

### 6. Make a bucket for the packaged code

CloudFormation needs the Lambda code in S3 before it can build the functions.

```bash
aws s3 mb s3://${BUCKET} --region ${REGION}
```

Expected: `make_bucket: rocket-pipe-artifacts-<account>-us-east-1`

### 7. Package the template

This zips each `src/` folder, uploads it to that bucket, and writes `packaged.yaml`, a copy
of the template that points at the uploads.

```bash
aws cloudformation package --template-file template.yaml --s3-bucket ${BUCKET} --output-template-file packaged.yaml
```

Expected, last line:

```
Successfully packaged artifacts and wrote output template to file packaged.yaml.
```

### 8. Deploy the stack

Check that step 2's budget exists before you run this. From here on the stack costs money
every hour until step 13.

```bash
aws cloudformation deploy --template-file packaged.yaml --stack-name ${STACK} --capabilities CAPABILITY_IAM --region ${REGION}
```

`CAPABILITY_IAM` says you accept that the stack creates IAM roles. Expect 5 to 10
minutes. The CloudFront distribution is the slow part.

**Optional: reserve Lambda concurrency.** The API has no login, so anyone with its URL can
call it. By default nothing stops those calls from using all of your account's Lambda
concurrency (often only 10 on a new account). If your account limit is 1,000 (check
**Service Quotas > AWS Lambda > Concurrent executions**), deploy with
`--parameter-overrides ReserveLambdaConcurrency=true` added to the command above. That caps
the burn function at 3 and the poll function at 5. On an account limited to 10 it makes the
deploy fail, so leave it off there.

Expected:

```
Waiting for changeset to be created..
Waiting for stack create/update to complete
Successfully created/updated stack - rocket-pipe
```

To watch progress, open **CloudFormation > Stacks > rocket-pipe > Events** in the console.

### 9. Read the outputs

```bash
aws cloudformation describe-stacks --stack-name ${STACK} --region ${REGION} --query "Stacks[0].Outputs" --output table
```

Expected: a table with `SiteUrl` (`https://d....cloudfront.net`), `ApiUrl`,
`RawStreamName`, `FramesStreamName`, `PipeName`, `ArchiveBucketName`, `DeliveryStreamName`.

Save the names for later steps:

```bash
out() { aws cloudformation describe-stacks --stack-name ${STACK} --region ${REGION} --query "Stacks[0].Outputs[?OutputKey=='${1}'].OutputValue" --output text; }
SITE=$(out SiteUrl); RAW=$(out RawStreamName); ARCHIVE=$(out ArchiveBucketName)
echo "${SITE}"
```

### 10. Run a burn

1. Open the `SiteUrl` in a new browser tab. Status reads **Idle**.
2. Wait about one minute after the deploy finishes. The pipe takes that long to start
   reading the stream, and it starts at the newest data (`LATEST`), so a burn fired before
   it is ready will not show up.
3. Press **Initiate Burn**.

Expected within about 3 seconds: the plume lights and the charts start drawing. After about
13 seconds the status reads **Burn complete** and:

| Readout | Expected |
|---|---|
| Records | 20,000 (200 frames) |
| Peak rate | 2,000 rec/s (100 rows in a 50 ms frame) |
| Thrust plateau | about 1,800 N, falling to near 0 at 8 s |
| Chamber pressure plateau | about 35 bar |
| Burn time | 10.0 s |
| Total impulse | about 13,500 N·s |
| Flow rate plateau | about 900 L/min, peak about 1,190 L/min near 5 s (FLOW HIGH alarm) |
| End-to-end latency | about 2 to 4 s (1 s pipe batch window + 1.5 s merge hold + polling) |

About 8 seconds after you press the button (when the data reaches t = 4.6 s), a red
**FLOW HIGH** banner appears above the charts, for example
`FLOW HIGH: 1,190 L/min at t=5.08 s`, with the number of alarm frames and the time flow first
crossed 1000 L/min. The status text turns red and the propellant tubes in the engine drawing
flash red. The banner stays after the burn ends and clears when you start the next burn.
**This alarm is expected: the synthetic data includes a flow surge on purpose.** The
**Propellant flow (L/min)** chart shows the surge crossing the dashed 1000 L/min line, and the
**Flow rate** readout shows the newest frame's flow in liters per minute.

Note: 1000 L/min of mixed LOX/RP-1 (about 1.0 kg/L) is roughly
17 kg/s, far above the 0.83 kg/s burn rate of a 1.8 kN engine. `flow_rate_lpm` is a
synthetic demo signal, not derived from burn rate; it exists to exercise the alarm path.

Open **Live frames** to see each 50 ms frame and its row count. The button stays disabled
while a burn runs. The burn route accepts one request every 5 seconds (rate 0.2 per second,
burst 1), counted across everyone using the API. A second burn request within 5 seconds of
the last one, from any tab or script, is refused with HTTP 429 and the page shows
**API error**. Wait a few seconds and press again.

Only two or three pages should be open at once. Each open page polls 2.5 times per second,
and Kinesis allows 5 reads per second on the frames stream's one shard. A third page pushes
the reads over that limit, so all pages update less smoothly.

### 11. See the raw data in Kinesis

Count the rows the stream took in over the last 15 minutes:

```bash
aws cloudwatch get-metric-statistics --region ${REGION} --namespace AWS/Kinesis --metric-name IncomingRecords --dimensions Name=StreamName,Value=${RAW} --start-time $(date -u -d '-15 min' +%FT%TZ) --end-time $(date -u +%FT%TZ) --period 900 --statistics Sum --query "Datapoints[0].Sum"
```

Expected: `20000.0` per burn (metrics can lag by a minute or two).

To see individual rows, open **Kinesis > Data streams**, choose the stream named in
`RawStreamName`, open the **Data viewer** tab, pick a shard, choose **Trim horizon**,
and click **Get records**. Each record is one row: `t`, `thrust_n`, `chamber_temp_c`, and so on.

### 12. See the archived data in S3

Firehose writes a file about once a minute. Wait 2 minutes after the burn, then:

```bash
aws s3 ls s3://${ARCHIVE}/telemetry/ --recursive --region ${REGION}
```

Expected: one or more `.gz` files under `telemetry/YYYY/MM/DD/HH/`.

Count the rows and look at the first two:

```bash
mkdir -p /tmp/archive && aws s3 cp s3://${ARCHIVE}/telemetry/ /tmp/archive --recursive --quiet --region ${REGION}
find /tmp/archive -name '*.gz' -exec zcat {} + | wc -l
find /tmp/archive -name '*.gz' -exec zcat {} + | head -2
```

Expected: `20000` per burn so far (Firehose delivers at least once, so a retry can add a few
duplicates), then two JSON rows.

### 13. Tear down (do not skip)

Delete the stack, then wait for it to finish:

```bash
aws cloudformation delete-stack --stack-name ${STACK} --region ${REGION}
aws cloudformation wait stack-delete-complete --stack-name ${STACK} --region ${REGION}
echo deleted
```

Expected after 5 to 15 minutes: `deleted`.

By default the archive bucket is **kept** (`DeleteArchiveOnTeardown=false`) so data is not lost
by accident. Delete it and the packaging bucket when you no longer need them:

```bash
aws s3 rb s3://${ARCHIVE} --force --region ${REGION}
aws s3 rb s3://${BUCKET} --force --region ${REGION}
```

Expected: `remove_bucket: ...` for each.

To have the stack delete the archive itself, deploy with
`--parameter-overrides DeleteArchiveOnTeardown=true` in step 8. Only then does the
archive-cleanup function get permission to delete anything in the archive bucket.

Check nothing billable is left:

```bash
aws kinesis list-streams --region ${REGION} --query "StreamNames"
aws pipes list-pipes --region ${REGION} --query "Pipes[].Name"
```

Expected: neither list contains a name starting with `rocket-pipe`.

## Troubleshooting

| Symptom | Likely cause | Fix |
|---|---|---|
| `make_bucket failed ... BucketAlreadyExists` | Bucket names are global and someone has it | Add a suffix: `BUCKET=${BUCKET}-2`, rerun step 6 |
| `package` says `Unable to upload artifact` | Wrong region or the bucket is missing | Rerun step 5, then step 6 |
| `deploy` fails, `Requires capabilities : [CAPABILITY_IAM]` | Flag missing | Copy the step 8 command exactly |
| Stack `ROLLBACK_COMPLETE`, error about `ReservedConcurrentExecutions` | Account concurrency limit is 10 | Keep `ReserveLambdaConcurrency=false` (the default) |
| Stack error mentions the free plan or service not available | Account is on the AWS Free plan, which may restrict some services | Upgrade the account to the paid plan in **Billing**; credits still apply |
| Name too long errors on `Pipe` or `Delivery` | Stack name over 50 characters | Use a shorter `STACK` |
| Stack in `ROLLBACK_COMPLETE` | A resource failed; CloudFormation removed the rest | Read the first `CREATE_FAILED` event (step 8), fix, `delete-stack`, deploy again |
| Page says **No data (see troubleshooting)** | Burn fired before the pipe was reading, or the pipe is not `RUNNING` | Wait 1 minute; check `aws pipes describe-pipe --name ${STACK}-frames --region ${REGION} --query CurrentState` returns `"RUNNING"`, then burn again |
| Page says **API error**, browser console shows `429` | Throttle (burn: one request per 5 s, burst 1, shared by all users) | Wait 5 seconds, press once |
| Charts update in jumps instead of smoothly | More than two pages open; the frames shard allows 5 reads/s | Close the extra tabs |
| `delete-stack` ends `DELETE_FAILED` on `ArchiveCleanup` or `SiteContent`, reason mentions `OutOfTime` | The bucket held too many files to empty before the function's time limit | Run `delete-stack` again (it continues where it stopped), or empty the bucket with `aws s3 rm s3://<bucket> --recursive` first |
| Page says **API error**, console shows a CORS error | Page opened from a URL other than `SiteUrl` | Open the exact `SiteUrl` |
| Records stop short of 20,000 | Raw stream throttled or a partial arrived very late | Check the Burn Lambda log in CloudWatch for `"failed"` in `burn_summary`; raise `ShardCount` |
| Page shows old files after an update | Site copy runs only when its properties change | Deploy again with `--parameter-overrides SiteRevision=2` |
| No files in S3 after 2 minutes | Firehose buffers up to 60 s, then writes | Wait another minute. Check **Firehose > delivery stream > Monitoring** |
| `delete-stack` ends `DELETE_FAILED` | Usually a bucket that still has files | `aws s3 rm s3://<bucket> --recursive`, then delete the stack again |

## What this demo does not cover

Read as a skeptical aerospace or federal reviewer: could this run on a real mission system?
No. These are the specific gaps, checked against AWS's
[FedRAMP Rev5 secure configuration guidance](https://docs.aws.amazon.com/fedramp/latest/userguide/introduction.html).
That guidance is AWS point-in-time guidance, not legal or compliance advice, and service
capabilities change. Verify current AWS guidance before you build on this.

- **No authentication on the API.** Anyone with the URL can start burns and read frames.
  Throttling and CORS limit cost, not access. A mission system would put IAM (SigV4) or
  Cognito/OIDC on both routes, and AWS WAF on CloudFront (WAF is skipped here because its
  monthly minimum is about USD 5).
- **Single account, no organization guardrails.** No AWS Organizations, no SCPs, no
  centralized root access management. You deploy with whatever console role you have,
  probably broad admin. Production would deploy through a pipeline role, require MFA for
  people, and cap admin sessions (`aws:MultiFactorAuthAge <= 3600`).
- **No CloudTrail trail is created.** The default 90-day event history is all you get. Federal
  practice is an organization trail to a locked bucket, kept about 7 years.
- **AWS-managed keys, not customer-managed.** Streams use `alias/aws/kinesis`, buckets use
  SSE-S3, logs use CloudWatch default encryption. SC-28-style controls usually want
  customer-managed KMS keys with rotation and key policies you control.
- **Public endpoints, no VPC.** The Lambdas call AWS public endpoints. A private design
  would put the functions in private subnets with VPC endpoints for Kinesis, S3 and Logs.
  There are no EC2 instances, so IMDSv2, SSH and Session Manager do not apply here. Any
  added instance should require IMDSv2 and use Session Manager with no inbound ports.
- **Not checked by these scanners.** Lambda code signing, dead-letter queues, X-Ray
  tracing, S3 access logs and versioning, CloudFront access logs, a minimum TLS version on
  CloudFront (needs a custom domain and ACM certificate), and log-group KMS keys. Each is
  marked with a written reason in `template.yaml`.
- **Client-held merge state.** The page carries the running record count and buckets still on
  hold, and the server checks the shape and size of that object. A user can only fake their
  own display, but in a real system this state belongs on the server, as the Flink variant does.
- **Data handling.** The seed is synthetic. Do not put ITAR, EAR or other export-controlled
  technical data into this stack. It has none of the access, location or personnel controls
  that requires.
- **Reliability.** No alarms, no on-call path, one region, 24-hour stream retention, and
  `LATEST` start positions, so data sent while the pipe restarts is not framed (Firehose
  still archives it).

## How this was checked

Run from this folder before release. None of these touch AWS. The template has not been
deployed or validated against a live AWS account.

- `cfn-lint template.yaml`: clean.
- `checkov -f template.yaml`: no unexplained failures. Each skipped check has a written
  reason in the template.
- `python -m unittest tests/test_lambdas.py`: 31 tests. One shuffles all 20,000 rows,
  splits them into pipe batches over 3 shards, runs the real enrichment code, and merges
  them back into exactly 200 frames of 100 rows (20,000 total). Others check that the
  custom resources stop before their time limit and report FAILED, and that the site and
  archive roles each name only their own bucket.
- `python tools/make_seed.py /tmp/seed.json.gz`: regenerates the synthetic seed. Its
  20,000 rows match `src/burn/seed/burn-2000hz.json.gz` exactly after gunzip, and the seed has
  `flow_rate_lpm` crossing 1000 L/min around t = 5 s.
- `tests/mock_api.py` + `tests/page_test.mjs`: the real Lambda code wired to in-memory
  streams on 127.0.0.1, with Playwright driving the page. It shows 20,000 records, a peak of
  2,000 rec/s, a FLOW HIGH banner with a peak above 1000 L/min, a flow readout in L/min, the
  banner clearing on the next burn, still tube stripes under reduced motion, and no console
  errors. Screenshot: `evidence/flow-alarm.png`.
- `gitleaks` and a grep for 12-digit numbers and hard-coded API hosts: no hits.

"""CloudFormation custom resource for the Firehose archive bucket only.

Delete with DeleteArchiveOnTeardown "true": empty and delete the archive bucket.
Anything else (Create, Update, or Delete with "false"): do nothing, so the bucket and its
data stay (the bucket has DeletionPolicy Retain).

Its IAM role can touch only the archive bucket, and gets S3 delete permissions only when
the stack parameter DeleteArchiveOnTeardown is "true".

Always answers CloudFormation, even on error, so a stack never hangs for an hour. Work
stops MARGIN_MS before the Lambda timeout and the resource reports FAILED with a reason.
"""
import json
import urllib.request

import boto3

MARGIN_MS = 30000  # time kept back to send the response (its PUT has a 10 s timeout)
_s3 = None


def s3():
    global _s3
    if _s3 is None:
        _s3 = boto3.client("s3")
    return _s3


class OutOfTime(RuntimeError):
    pass


def check_time(context, done):
    """Raise OutOfTime if less than MARGIN_MS of the Lambda timeout is left."""
    left = context.get_remaining_time_in_millis()
    if left < MARGIN_MS:
        raise OutOfTime(f"stopped with {left} ms left before the Lambda timeout after {done} objects; "
                        "retry the stack delete, or empty the archive bucket by hand and retry")


def send(event, context, status, reason="", data=None):
    body = json.dumps({
        "Status": status,
        "Reason": (reason or "See CloudWatch log stream " + context.log_stream_name)[:1000],
        "PhysicalResourceId": event.get("PhysicalResourceId") or event["LogicalResourceId"],
        "StackId": event["StackId"], "RequestId": event["RequestId"],
        "LogicalResourceId": event["LogicalResourceId"], "Data": data or {},
    }).encode()
    if not event["ResponseURL"].startswith("https://"):
        raise ValueError("ResponseURL must be https")
    req = urllib.request.Request(event["ResponseURL"], data=body, method="PUT",
                                 headers={"Content-Type": "", "Content-Length": str(len(body))})
    with urllib.request.urlopen(req, timeout=10) as r:  # nosec B310 - https only, checked above
        r.read()


def empty_bucket(bucket, context):
    removed = 0
    paginator = s3().get_paginator("list_object_versions")
    for page in paginator.paginate(Bucket=bucket):
        items = [{"Key": o["Key"], "VersionId": o["VersionId"]}
                 for o in page.get("Versions", []) + page.get("DeleteMarkers", [])]
        for i in range(0, len(items), 1000):
            check_time(context, removed)
            s3().delete_objects(Bucket=bucket, Delete={"Objects": items[i:i + 1000], "Quiet": True})
            removed += len(items[i:i + 1000])
        check_time(context, removed)
    return removed


def handler(event, context):
    try:
        p = event.get("ResourceProperties", {})
        bucket, kind = p["Bucket"], event["RequestType"]
        data = {}
        if kind == "Delete" and str(p.get("DeleteArchiveOnTeardown", "false")).lower() == "true":
            try:
                data["Removed"] = empty_bucket(bucket, context)
                check_time(context, data["Removed"])
                s3().delete_bucket(Bucket=bucket)
            except s3().exceptions.NoSuchBucket:
                pass
        print(json.dumps({"event": "archive_cleanup", "type": kind, **data}))
        status, reason = "SUCCESS", ""
    except Exception as e:  # report every failure to CloudFormation
        print(json.dumps({"event": "archive_cleanup_error", "error": repr(e)}))
        status, reason, data = "FAILED", repr(e), {}
    try:
        send(event, context, status, reason=reason, data=data)
    except Exception as e:  # nothing more can be done; log it so the hang is explained
        print(json.dumps({"event": "archive_cleanup_send_error", "error": repr(e)}))

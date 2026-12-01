"""CloudFormation custom resource for the site bucket only.

Create/Update: copy ./www/* into the site bucket and write config.js with the API URL,
variant and region from the stack. Delete: empty the site bucket so CloudFormation can
delete it.

Its IAM role can touch only the site bucket. The archive bucket is handled by a separate
function and role (src/archive/).

Always answers CloudFormation, even on error, so a stack never hangs for an hour. Work
stops MARGIN_MS before the Lambda timeout and the resource reports FAILED with a reason.
"""
import json
import mimetypes
import os
import urllib.request

import boto3

WWW = os.path.join(os.path.dirname(__file__), "www")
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
                        "retry the stack operation, or empty the bucket by hand and retry")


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


def config_js(api_url, variant, region):
    cfg = {"apiUrl": api_url.rstrip("/"), "variant": variant, "region": region}
    return "window.ROCKET_CONFIG = " + json.dumps(cfg) + ";\n"


def upload_site(bucket, api_url, variant, region, context):
    count = 0
    for name in sorted(os.listdir(WWW)):
        path = os.path.join(WWW, name)
        if not os.path.isfile(path) or name == "config.js":
            continue
        check_time(context, count)
        ctype = mimetypes.guess_type(name)[0] or "application/octet-stream"
        with open(path, "rb") as f:
            s3().put_object(Bucket=bucket, Key=name, Body=f.read(), ContentType=ctype,
                            CacheControl="no-cache")
        count += 1
    check_time(context, count)
    s3().put_object(Bucket=bucket, Key="config.js", Body=config_js(api_url, variant, region).encode(),
                    ContentType="application/javascript", CacheControl="no-store")
    return count + 1


def empty_bucket(bucket, context):
    removed = 0
    paginator = s3().get_paginator("list_object_versions")
    try:
        for page in paginator.paginate(Bucket=bucket):
            items = [{"Key": o["Key"], "VersionId": o["VersionId"]}
                     for o in page.get("Versions", []) + page.get("DeleteMarkers", [])]
            for i in range(0, len(items), 1000):
                check_time(context, removed)
                s3().delete_objects(Bucket=bucket, Delete={"Objects": items[i:i + 1000], "Quiet": True})
                removed += len(items[i:i + 1000])
            check_time(context, removed)
    except s3().exceptions.NoSuchBucket:
        pass
    return removed


def handler(event, context):
    try:
        p = event.get("ResourceProperties", {})
        bucket, kind = p["Bucket"], event["RequestType"]
        data = {}
        if kind in ("Create", "Update"):
            data["Files"] = upload_site(bucket, p["ApiUrl"], p.get("Variant", ""), p.get("Region", ""), context)
        else:
            data["Removed"] = empty_bucket(bucket, context)
        print(json.dumps({"event": "custom_resource", "type": kind, **data}))
        status, reason = "SUCCESS", ""
    except Exception as e:  # report every failure to CloudFormation
        print(json.dumps({"event": "custom_resource_error", "error": repr(e)}))
        status, reason, data = "FAILED", repr(e), {}
    try:
        send(event, context, status, reason=reason, data=data)
    except Exception as e:  # nothing more can be done; log it so the hang is explained
        print(json.dumps({"event": "custom_resource_send_error", "error": repr(e)}))

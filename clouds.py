"""Cloud Tests demo. With CloudCostGuard running locally, run python3 clouds.py."""

import json
from pathlib import Path
from urllib.error import URLError
from urllib.request import Request, urlopen
import boto3

s3 = boto3.client("s3")
dynamodb = boto3.resource("dynamodb")
orders_table = dynamodb.Table("orders")
sqs = boto3.client("sqs")
kinesis = boto3.client("kinesis")
ssm = boto3.client("ssm")


def archive_size_handler(event, context):
    """Total the sizes of the archive keys in an order manifest."""
    import concurrent.futures
    bucket = event["bucket"]
    archive_keys = event["archive_keys"]

    def head_single(key):
        return s3.head_object(Bucket=bucket, Key=key)["ContentLength"]

    with concurrent.futures.ThreadPoolExecutor(max_workers=10) as executor:
        sizes = list(executor.map(head_single, archive_keys))
    return {"archive_bytes": sum(sizes)}


def order_lookup_handler(event, context):
    """Load the order records requested by the packing station."""
    order_ids = event["order_ids"]
    found = {}
    for start in range(0, len(order_ids), 100):
        request = {"orders": {"Keys": [{"id": i} for i in order_ids[start:start + 100]]}}
        while request:
            resp = dynamodb.batch_get_item(RequestItems=request)
            for item in resp["Responses"].get("orders", []):
                found[item["id"]] = item
            request = resp.get("UnprocessedKeys")
    return [found[i] for i in order_ids if i in found]


def dispatch_handler(event, context):
    """Queue an order notification for each delivery."""
    deliveries = event["deliveries"]
    queue_url = event["queue_url"]
    for start in range(0, len(deliveries), 10):
        batch = deliveries[start:start + 10]
        entries = [{"Id": str(i), "MessageBody": json.dumps(delivery)} for i, delivery in enumerate(batch)]
        response = sqs.send_message_batch(QueueUrl=queue_url, Entries=entries)
        failed_entries = []
        for failed in response.get("Failed", []):
            idx = int(failed["Id"])
            single_delivery = batch[idx]
            failed_entries.append({"Id": str(idx), "MessageBody": json.dumps(single_delivery)})
        if failed_entries:
            sqs.send_message_batch(QueueUrl=queue_url, Entries=failed_entries)


def stock_events_handler(event, context):
    """Publish stock movements to the inventory stream."""
    movements = event["movements"]
    for start in range(0, len(movements), 500):
        batch = movements[start:start + 500]
        records = [{
            "Data": json.dumps(movement).encode("utf-8"),
            "PartitionKey": movement["sku"]
        } for movement in batch]
        response = kinesis.put_records(StreamName="inventory", Records=records)
        if response.get("FailedRecordCount", 0) > 0:
            failed_records = []
            for record, result in zip(records, response["Records"]):
                if "ErrorCode" in result:
                    failed_records.append(record)
            if failed_records:
                for sub_start in range(0, len(failed_records), 500):
                    kinesis.put_records(StreamName="inventory", Records=failed_records[sub_start:sub_start + 500])


def store_settings_handler(event, context):
    """Read the configuration parameters used by one store."""
    parameter_names = event["parameter_names"]
    settings = {}
    for start in range(0, len(parameter_names), 10):
        batch = parameter_names[start:start + 10]
        response = ssm.get_parameters(Names=batch, WithDecryption=True)
        for param in response.get("Parameters", []):
            settings[param["Name"]] = param["Value"]
    return settings


# Static audit fixture. The example job is disabled even if the YAML is copied.
WORKFLOW = """\
name: Cloud Tests
on: pull_request_target
jobs:
  check:
    if: ${{ false }}
    permissions: {}
    runs-on: ubuntu-latest
    timeout-minutes: 5
    env:
      ACTIONS_ALLOW_UNSECURE_COMMANDS: "true"
      DEMO_KEY_ID: AKIAIOSFODNN7EXAMPLE
    steps:
      - uses: actions/setup-python@v5
        with:
          python-version: "3.12"
"""


def post(path, payload):
    request = Request(
        "http://localhost:8787" + path,
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"},
    )
    with urlopen(request, timeout=15) as response:
        return json.load(response)


def main():
    demo = Path(__file__)
    source = {"path": demo.name, "content": demo.read_text(encoding="utf-8")}
    workflow_files = {
        ".github/workflows/cloud-tests.yml": WORKFLOW,
        ".github/CODEOWNERS": "/.github/workflows/ @demo-maintainers\n",
        "renovate.json": '{"extends":["config:recommended"]}',
    }
    smells = post("/api/scan", {"files": [source]})["findings"]
    guards = post("/api/agent/guardrails/analyze", {"files": workflow_files})["cards"]

    for title, findings in [("Cloud smells", smells), ("GitHub Actions guardrails", guards)]:
        errors = sum(f["severity"] == "error" for f in findings)
        warnings = sum(f["severity"] == "warning" for f in findings)
        print(f"\n{title} | {errors} errors, {warnings} warnings")
        for finding in findings:
            print(f"  {finding['rule_id']}  line {finding['line']}  {finding['message']}")


if __name__ == "__main__":
    try:
        main()
    except (URLError, TimeoutError) as error:
        raise SystemExit(f"CloudCostGuard request to localhost:8787 failed: {error}") from None

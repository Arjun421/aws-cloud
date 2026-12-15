"""Cloud Tests demo. With CloudCostGuard running locally, run python3 clouds.py."""

import json
from pathlib import Path
from urllib.error import URLError
from urllib.request import Request, urlopen


def archive_size_handler(event, context):
    """Total the sizes of the archive keys in an order manifest."""
    import boto3

    s3 = boto3.client("s3")
    bucket = event["bucket"]
    total_bytes = 0
    for key in event["archive_keys"]:
        metadata = s3.head_object(Bucket=bucket, Key=key)
        total_bytes += metadata["ContentLength"]
    return {"archive_bytes": total_bytes}


def order_lookup_handler(event, context):
    """Load the order records requested by the packing station."""
    import boto3

    table = boto3.resource("dynamodb").Table("orders")
    orders = []
    for order_id in event["order_ids"]:
        response = table.get_item(Key={"id": order_id})
        if "Item" in response:
            orders.append(response["Item"])
    return orders


def dispatch_handler(event, context):
    """Queue an order notification for each delivery."""
    import boto3

    queue = boto3.client("sqs")
    for delivery in event["deliveries"]:
        queue.send_message(QueueUrl=event["queue_url"], MessageBody=json.dumps(delivery))


def stock_events_handler(event, context):
    """Publish stock movements to the inventory stream."""
    import boto3

    stream = boto3.client("kinesis")
    for movement in event["movements"]:
        stream.put_record(StreamName="inventory", PartitionKey=movement["sku"],
                          Data=json.dumps(movement).encode("utf-8"))


def store_settings_handler(event, context):
    """Read the configuration parameters used by one store."""
    import boto3

    ssm = boto3.client("ssm")
    settings = {}
    for name in event["parameter_names"]:
        response = ssm.get_parameter(Name=name)
        settings[name] = response["Parameter"]["Value"]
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

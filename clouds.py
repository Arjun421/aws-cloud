"""Cloud Tests demo. With CloudCostGuard running locally, run python3 cloud-tests.py."""

import json
from pathlib import Path
from urllib.error import URLError
from urllib.request import Request, urlopen


def lambda_handler(event, context):
    """Example Lambda that totals the size of archived orders for one store."""
    import boto3

    s3 = boto3.client("s3")
    bucket = event["bucket"]
    page = s3.list_objects_v2(Bucket=bucket, Prefix="orders/")
    total_bytes = 0
    for item in page.get("Contents", []):
        metadata = s3.head_object(Bucket=bucket, Key=item["Key"])
        total_bytes += metadata["ContentLength"]
    return {"archive_bytes": total_bytes}


# The demo repository contains just this workflow.
WORKFLOW = """\
name: Cloud Tests
on: workflow_dispatch
permissions:
  contents: read
jobs:
  check:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - run: python -m compileall -q .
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
    workflow_files = {".github/workflows/cloud-tests.yml": WORKFLOW}
    smells = post("/api/scan", {"files": [source]})["findings"]
    guards = post("/api/agent/guardrails/analyze", {"files": workflow_files})["cards"]

    print(f"Cloud Tests | {len(smells)} cloud smells")
    for finding in smells:
        print(f"  {finding['rule_id']}  line {finding['line']}  {finding['message']}")
    print(f"\nGitHub Actions | {len(guards)} guardrail findings")
    for finding in guards:
        print(f"  {finding['rule_id']}  {finding['message']}")


if __name__ == "__main__":
    try:
        main()
    except (URLError, TimeoutError) as error:
        raise SystemExit(f"CloudCostGuard request to localhost:8787 failed: {error}") from None

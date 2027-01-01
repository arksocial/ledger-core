#!/usr/bin/env python3
"""Exercise the ledger REST API against a running engine."""

import json
import os
import time
import urllib.error
import urllib.request
import uuid

API = os.environ.get("REST_API_URL", "http://127.0.0.1:8080").rstrip("/")
TOKEN = os.environ.get("REST_API_TOKEN", os.environ.get("API_TOKEN"))
RUN = uuid.uuid4().hex[:10]
OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))

if not TOKEN:
    raise SystemExit("API_TOKEN or REST_API_TOKEN must be set")


def ensure(condition, message):
    if not condition:
        raise SystemExit(message)


def request(method, path, payload=None, token=TOKEN):
    data = json.dumps(payload).encode() if payload is not None else None
    headers = {"Content-Type": "application/json"}
    if token is not None:
        headers["Authorization"] = f"Bearer {token}"
    req = urllib.request.Request(
        API + path,
        data=data,
        headers=headers,
        method=method,
    )
    try:
        with OPENER.open(req, timeout=10) as response:
            return response.status, json.loads(response.read())
    except urllib.error.HTTPError as err:
        return err.code, json.loads(err.read())


def wait_for_health():
    deadline = time.time() + 30
    last_error = None
    while time.time() < deadline:
        try:
            status, body = request("GET", "/health")
            if status == 200:
                return body
            last_error = f"HTTP {status}: {body}"
        except (urllib.error.URLError, TimeoutError) as err:
            last_error = str(err)
        time.sleep(0.2)
    raise SystemExit(f"REST API did not become healthy: {last_error}")


def wait_for_command(command_id):
    deadline = time.time() + 30
    while time.time() < deadline:
        status, body = request("GET", f"/commands/{command_id}")
        ensure(status == 200, f"command status failed: {status} {body}")
        current = body.get("status")
        if current == "succeeded":
            return body
        ensure(current != "failed_permanent", f"command failed: {body}")
        time.sleep(0.1)
    raise SystemExit(f"command {command_id} did not succeed")


health = wait_for_health()
ensure(health.get("status") == "ok", f"unexpected health status: {health}")
ensure(health.get("writer_paused") is False, f"writer is paused: {health}")
status, _ = request("GET", "/health", token="invalid")
ensure(status == 401, f"invalid token returned {status}, expected 401")
status, _ = request("GET", "/transactions/not-a-uuid")
ensure(status == 400, f"invalid transaction ID returned {status}, expected 400")
print("rest_api_health_auth_validation=ok")

account_codes = [f"rest:e2e:a:{RUN}", f"rest:e2e:b:{RUN}"]
batch = [
    {
        "type": "create_account",
        "code": code,
        "currency": "USD",
        "allow_negative": True,
    }
    for code in account_codes
]
status, body = request("POST", "/commands/batch", batch)
ensure(status == 202, f"batch intake failed: {status} {body}")
results = body.get("results", [])
ensure(len(results) == 2, f"unexpected batch response: {body}")
command_ids = []
for result in results:
    ensure(result.get("status") == "accepted", f"batch item rejected: {result}")
    command_ids.append(result["command_id"])
for command_id in command_ids:
    wait_for_command(command_id)
for code in account_codes:
    status, account = request("GET", f"/accounts/{code}")
    ensure(status == 200, f"account read failed: {status} {account}")
    ensure(account.get("code") == code, f"wrong account: {account}")
    ensure(account.get("balance") == 0, f"unexpected initial balance: {account}")
print("rest_api_batch_and_accounts=ok")

transaction_key = f"rest:e2e:tx:{RUN}"
transaction = {
    "type": "post_transaction",
    "idempotency_key": transaction_key,
    "currency": "USD",
    "description": "REST API E2E",
    "metadata": {},
    "entries": [
        {"account_code": account_codes[0], "amount": -100},
        {"account_code": account_codes[1], "amount": 100},
    ],
}
status, body = request("POST", "/commands", transaction)
ensure(status == 202, f"transaction intake failed: {status} {body}")
receipt = wait_for_command(body["command_id"])
posted = receipt.get("result", {}).get("posted", {})
transaction_id = posted.get("transaction_id")
ensure(transaction_id, f"missing posted transaction: {receipt}")
ensure(posted.get("replayed") is False, f"unexpected replay: {posted}")
status, stored = request("GET", f"/transactions/{transaction_id}")
ensure(status == 200, f"transaction read failed: {status} {stored}")
ensure(stored.get("idempotency_key") == transaction_key, f"wrong transaction: {stored}")
for code, expected in ((account_codes[0], -100), (account_codes[1], 100)):
    status, account = request("GET", f"/accounts/{code}")
    ensure(status == 200, f"balance read failed: {status} {account}")
    ensure(account.get("balance") == expected, f"wrong balance: {account}")
print("rest_api_command_transaction_reads=ok")

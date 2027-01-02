#!/usr/bin/env python3
"""Exercise the ledger REST API against a running engine."""

import json
import os
import time
import urllib.error
import urllib.parse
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

status, stored = request("GET", f"/transactions/{transaction_id}")
ensure(status == 200, f"transaction entries read failed: {status} {stored}")
entries = stored.get("entries", [])
ensure(len(entries) == 2, f"expected two journal entries: {entries}")
ensure(
    {entry["account_code"] for entry in entries} == set(account_codes),
    f"wrong journal accounts: {entries}",
)
first_entry_at = entries[0]["created_at"]
print("rest_api_transaction_entries=ok")

second_transaction = {
    "type": "post_transaction",
    "idempotency_key": f"rest:e2e:tx2:{RUN}",
    "currency": "USD",
    "description": "REST API E2E second transaction",
    "metadata": {},
    "entries": [
        {"account_code": account_codes[0], "amount": -25},
        {"account_code": account_codes[1], "amount": 25},
    ],
}
time.sleep(0.02)
status, body = request("POST", "/commands", second_transaction)
ensure(status == 202, f"second transaction intake failed: {status} {body}")
second_receipt = wait_for_command(body["command_id"])
second_transaction_id = second_receipt.get("result", {}).get("posted", {}).get("transaction_id")
ensure(second_transaction_id, f"missing second transaction: {second_receipt}")

status, balance = request("GET", f"/accounts/{account_codes[0]}/balance")
ensure(status == 200, f"account balance read failed: {status} {balance}")
ensure(balance.get("balance") == -125, f"wrong current journal balance: {balance}")
ensure(balance.get("stored_balance") == -125, f"wrong stored balance: {balance}")
ensure(balance.get("current_entry_balance") == -125, f"wrong entry balance: {balance}")
ensure(balance.get("current_reconciled") is True, f"account should reconcile: {balance}")
ensure(balance.get("as_of") is None, f"current balance should not have as_of: {balance}")

encoded_first_at = urllib.parse.quote(first_entry_at, safe="")
status, historical_balance = request(
    "GET", f"/accounts/{account_codes[0]}/balance?as_of={encoded_first_at}"
)
ensure(status == 200, f"historical balance read failed: {status} {historical_balance}")
ensure(
    historical_balance.get("balance") == -100,
    f"wrong historical journal balance: {historical_balance}",
)
ensure(
    historical_balance.get("stored_balance") == -125,
    f"historical read changed stored balance: {historical_balance}",
)
ensure(
    historical_balance.get("current_entry_balance") == -125,
    f"historical read changed current entry balance: {historical_balance}",
)

status, statement = request("GET", f"/accounts/{account_codes[0]}/statement?limit=1")
ensure(status == 200, f"account statement read failed: {status} {statement}")
ensure(len(statement.get("entries", [])) == 1, f"wrong statement page: {statement}")
ensure(
    statement["entries"][0]["transaction_id"] == second_transaction_id,
    f"statement did not return newest entry: {statement}",
)
statement_cursor = statement.get("next_before")
ensure(statement_cursor is not None, f"statement should have a next page: {statement}")
status, second_statement = request(
    "GET",
    f"/accounts/{account_codes[0]}/statement?limit=1&before={statement_cursor}",
)
ensure(status == 200, f"second statement page failed: {status} {second_statement}")
ensure(
    len(second_statement.get("entries", [])) == 1,
    f"wrong second statement page: {second_statement}",
)
ensure(
    second_statement["entries"][0]["transaction_id"] == transaction_id,
    f"statement cursor returned wrong entry: {second_statement}",
)
ensure(second_statement.get("next_before") is None, f"unexpected third statement page")

status, historical_statement = request(
    "GET",
    f"/accounts/{account_codes[0]}/statement?as_of={encoded_first_at}&limit=10",
)
ensure(status == 200, f"historical statement failed: {status} {historical_statement}")
ensure(
    historical_statement.get("balance") == -100,
    f"wrong historical statement balance: {historical_statement}",
)
ensure(
    len(historical_statement.get("entries", [])) == 1,
    f"historical statement included later entries: {historical_statement}",
)
ensure(
    historical_statement["entries"][0]["transaction_id"] == transaction_id,
    f"historical statement returned wrong entry: {historical_statement}",
)
status, _ = request("GET", f"/accounts/{account_codes[0]}/balance?as_of=not-a-time")
ensure(status == 400, f"invalid as_of returned {status}, expected 400")
status, _ = request("GET", f"/accounts/{account_codes[0]}/statement?limit=0")
ensure(status == 400, f"invalid statement limit returned {status}, expected 400")
print("rest_api_account_balance_statements=ok")

status, page = request("GET", f"/accounts/{account_codes[0]}/entries?limit=1")
ensure(status == 200, f"account entries read failed: {status} {page}")
first_page = page.get("entries", [])
ensure(len(first_page) == 1, f"expected one entry on first page: {page}")
next_before = page.get("next_before")
ensure(next_before is not None, f"expected a next page: {page}")
status, page = request(
    "GET", f"/accounts/{account_codes[0]}/entries?limit=1&before={next_before}"
)
ensure(status == 200, f"second account entries page failed: {status} {page}")
second_page = page.get("entries", [])
ensure(len(second_page) == 1, f"expected one entry on second page: {page}")
ensure(page.get("next_before") is None, f"unexpected third page: {page}")
ensure(
    first_page[0]["id"] != second_page[0]["id"],
    f"pagination repeated an entry: {first_page} {second_page}",
)
ensure(
    {first_page[0]["transaction_id"], second_page[0]["transaction_id"]}
    == {transaction_id, second_transaction_id},
    f"wrong transaction IDs in account history: {first_page} {second_page}",
)
print("rest_api_entry_pagination=ok")

hold_command = {
    "type": "hold_funds",
    "idempotency_key": f"rest:e2e:hold:{RUN}",
    "account_code": account_codes[1],
    "amount": 40,
}
status, body = request("POST", "/commands", hold_command)
ensure(status == 202, f"hold intake failed: {status} {body}")
hold_receipt = wait_for_command(body["command_id"])
hold_id = hold_receipt.get("result", {}).get("id")
ensure(hold_id, f"missing hold ID: {hold_receipt}")
status, hold_body = request("GET", f"/holds/{hold_id}")
ensure(status == 200, f"hold read failed: {status} {hold_body}")
ensure(hold_body.get("status") == "held", f"wrong hold status: {hold_body}")
ensure(hold_body.get("amount") == 40, f"wrong hold amount: {hold_body}")
ensure(
    hold_body.get("account_code") == account_codes[1],
    f"wrong hold account: {hold_body}",
)
status, account = request("GET", f"/accounts/{account_codes[1]}")
ensure(status == 200, f"account holds read failed: {status} {account}")
ensure(
    any(hold.get("id") == hold_id for hold in account.get("holds", [])),
    f"account payload missing hold: {account}",
)

release_command = {"type": "release_hold", "hold_id": hold_id}
status, body = request("POST", "/commands", release_command)
ensure(status == 202, f"hold release intake failed: {status} {body}")
wait_for_command(body["command_id"])
status, hold_body = request("GET", f"/holds/{hold_id}")
ensure(status == 200, f"released hold read failed: {status} {hold_body}")
ensure(hold_body.get("status") == "released", f"hold was not released: {hold_body}")
ensure(hold_body.get("released_at") is not None, f"missing release time: {hold_body}")
print("rest_api_holds=ok")

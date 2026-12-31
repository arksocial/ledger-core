#!/usr/bin/env python3
"""20k/10k E2E benchmark: 64 concurrent keep-alive HTTP workers against POST /commands.

Phase 1: create 10,000 accounts. Phase 2: post 20,000 balanced transactions.
Measures intake RPS/latency, end-to-end drain time and throughput, and
verifies accounting invariants directly in PostgreSQL.
"""
import os
import queue
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import psycopg2
import requests

API = os.environ.get("BENCH_API_URL", "http://127.0.0.1:8080")
TOKEN = os.environ.get("BENCH_API_TOKEN", "bench-token")
WORKERS = int(os.environ.get("BENCH_WORKERS", "64"))
N_ACCOUNTS = int(os.environ.get("BENCH_ACCOUNTS", "10000"))
N_TXS = int(os.environ.get("BENCH_TXS", "20000"))
DB = os.environ.get(
    "BENCH_DATABASE_URL", "postgres://ledger:ledger@localhost:5432/ledger_20k"
)
RUN = os.environ.get("BENCH_RUN_ID", f"{int(time.time())}")

local = threading.local()


def session():
    if not hasattr(local, "s"):
        local.s = requests.Session()
        local.s.headers.update(
            {"Authorization": f"Bearer {TOKEN}", "Content-Type": "application/json"}
        )
    return local.s


def percentile(sorted_values, p):
    if not sorted_values:
        return 0.0
    return sorted_values[min(int(p * len(sorted_values)), len(sorted_values) - 1)] * 1000.0


def run_phase(commands):
    q = queue.Queue()
    for command in commands:
        q.put(command)
    latencies = []
    errors = []
    lock = threading.Lock()

    def worker():
        while True:
            try:
                command = q.get_nowait()
            except queue.Empty:
                return
            started = time.perf_counter()
            try:
                response = session().post(f"{API}/commands", json=command, timeout=30)
                if response.status_code != 202:
                    with lock:
                        errors.append((command, response.status_code, response.text[:200]))
                else:
                    with lock:
                        latencies.append(time.perf_counter() - started)
            except Exception as err:  # noqa: BLE001
                with lock:
                    errors.append((command, "exception", str(err)))
            finally:
                q.task_done()

    started = time.perf_counter()
    with ThreadPoolExecutor(max_workers=WORKERS) as executor:
        for _ in range(WORKERS):
            executor.submit(worker)
    elapsed = time.perf_counter() - started
    return elapsed, latencies, errors


def db():
    return psycopg2.connect(DB)


def scalar(query, args=()):
    conn = db()
    cur = conn.cursor()
    cur.execute(query, args)
    value = cur.fetchone()[0]
    conn.close()
    return value


def wait_for(query, expected, args=(), timeout_s=300):
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        if scalar(query, args) >= expected:
            return True
        time.sleep(0.5)
    return False


def report_phase(name, count, elapsed, latencies, errors):
    ordered = sorted(latencies)
    mean = (sum(latencies) / len(latencies)) * 1000.0 if latencies else 0.0
    print(
        f"{name}: {count} reqs in {elapsed:.3f}s "
        f"({count / elapsed:.1f} req/s) "
        f"latency mean/p50/p95/p99 = "
        f"{mean:.1f}/{percentile(ordered, 0.50):.1f}/"
        f"{percentile(ordered, 0.95):.1f}/{percentile(ordered, 0.99):.1f} ms; "
        f"errors={len(errors)}"
    )
    if errors:
        print(f"  first errors: {errors[:3]}")


account_prefix = f"user:bench:{RUN}:"
account_commands = [
    {
        "type": "create_account",
        "code": f"{account_prefix}{i}",
        "currency": "USD",
        "allow_negative": True,
    }
    for i in range(N_ACCOUNTS)
]

elapsed, latencies, errors = run_phase(account_commands)
report_phase("account intake", N_ACCOUNTS, elapsed, latencies, errors)
account_errors = errors
accounts_ready = wait_for(
    "SELECT count(*) FROM accounts WHERE code LIKE %s",
    N_ACCOUNTS,
    (f"{account_prefix}%",),
)
print(f"accounts ready in db: {accounts_ready}")

tx_commands = []
for i in range(N_TXS):
    source = i % N_ACCOUNTS
    target = (i * 7 + 3) % N_ACCOUNTS
    if target == source:
        target = (target + 1) % N_ACCOUNTS
    tx_commands.append(
        {
            "type": "post_transaction",
            "idempotency_key": f"bench:tx:{RUN}:{i}",
            "currency": "USD",
            "description": "20k/10k bench",
            "metadata": {},
            "entries": [
                {"account_code": f"{account_prefix}{source}", "amount": -1000},
                {"account_code": f"{account_prefix}{target}", "amount": 1000},
            ],
        }
    )

tx_start = time.perf_counter()
elapsed, latencies, errors = run_phase(tx_commands)
report_phase("tx intake", N_TXS, elapsed, latencies, errors)
tx_errors = errors

txs_ready = wait_for(
    "SELECT count(*) FROM transactions WHERE idempotency_key LIKE %s",
    N_TXS,
    (f"bench:tx:{RUN}:%",),
)
tx_total = time.perf_counter() - tx_start
print(f"transactions ready in db: {txs_ready}")
print(f"tx_total_s={tx_total:.3f} tx_tps={N_TXS / tx_total:.2f}")

unbalanced = scalar(
    "SELECT count(*) FROM (SELECT transaction_id, currency FROM entries "
    "GROUP BY 1, 2 HAVING SUM(amount) <> 0) x"
)
drift = scalar(
    "SELECT count(*) FROM accounts a WHERE a.balance <> COALESCE("
    "(SELECT SUM(e.amount) FROM entries e WHERE e.account_id = a.id), 0)"
)
nonzero = scalar(
    "SELECT count(*) FROM (SELECT transaction_id FROM entries "
    "GROUP BY transaction_id HAVING SUM(amount) <> 0) x"
)
print(f"accounting invariants (unbalanced/drift/nonzero): {unbalanced}/{drift}/{nonzero}")

failures = []
if account_errors or tx_errors:
    failures.append(f"HTTP errors: accounts={len(account_errors)} transactions={len(tx_errors)}")
if not accounts_ready:
    failures.append("not all accounts reached the database")
if not txs_ready:
    failures.append("not all transactions reached the database")
if unbalanced or drift or nonzero:
    failures.append(
        f"accounting invariants failed: unbalanced={unbalanced} drift={drift} nonzero={nonzero}"
    )
if failures:
    raise SystemExit("benchmark validation failed: " + "; ".join(failures))

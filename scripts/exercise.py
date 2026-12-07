#!/usr/bin/env python3
"""Run the HTTP/Kafka/PostgreSQL smoke test or a deterministic reconciliation load."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import subprocess
from time import perf_counter, sleep
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from uuid import NAMESPACE_URL, uuid4, uuid5


def request(base, path, body=None, expect=200):
    data = json.dumps(body).encode() if body is not None else None
    req = Request(base + path, data=data, headers={"Content-Type": "application/json"})
    try:
        with urlopen(req, timeout=60) as response:
            status, payload = response.status, response.read()
    except HTTPError as error:
        status, payload = error.code, error.read()
    if status != expect:
        raise AssertionError(f"{path}: expected HTTP {expect}, got {status}: {payload[:400]!r}")
    return json.loads(payload)


def event(book, number, source, *, revision=1, delta=0, tag=""):
    trade_id = f"T{number:06}"
    return {
        "eventId": str(uuid5(NAMESPACE_URL, f"tradebridge/{book}/{trade_id}/{source}/{revision}/{tag}")),
        "book": book, "tradeId": trade_id, "source": source, "revision": revision,
        "instrument": ("ACME", "ORCA", "VANT")[number % 3],
        "currency": ("USD", "EUR", "JPY")[number % 3],
        "side": "BUY" if number % 2 == 0 else "SELL",
        "quantity": 100 + number % 50 + delta,
        "price": 100 + (number % 100) / 4,
        "settlementDate": "2027-06-03",
    }


def wait_for_decisions(base, book, count, timeout=360):
    deadline = perf_counter() + timeout
    while perf_counter() < deadline:
        summary = request(base, f"/api/v1/books/{book}/summary")
        if summary["decidedEvents"] == count and summary["awaitingPublication"] == 0:
            return summary
        sleep(0.5)
    raise AssertionError(f"Expected {count} decisions in {book}, latest summary: {summary}")


def broker_replay(execution):
    key = execution["book"] + "/" + execution["tradeId"]
    subprocess.run([
        "docker", "compose", "exec", "-T", "kafka", "/opt/kafka/bin/kafka-console-producer.sh",
        "--bootstrap-server", "kafka:29092", "--topic", "accepted-trades.v1",
        "--property", "parse.key=true",
    ], input=f"{key}\t{execution['eventId']}\n", text=True, check=True, timeout=45)


def smoke(base, book, replay):
    prefix = f"/api/v1/books/{book}"
    execution = event(book, 0, "EXECUTION")
    settlement = event(book, 0, "SETTLEMENT", delta=1)
    assert request(base, "/api/v1/events", settlement, 202) == {"accepted": 1, "duplicates": 0}
    wait_for_decisions(base, book, 1)
    pending = request(base, prefix + "/exceptions")
    assert len(pending) == 1 and pending[0]["differences"] == ["execution"]

    assert request(base, "/api/v1/events/batch", {"events": [execution, execution]}, 202) == {
        "accepted": 1, "duplicates": 1,
    }
    wait_for_decisions(base, book, 2)
    broken = request(base, prefix + "/trades/T000000")
    assert broken["status"] == "BREAK" and broken["differences"] == ["quantity"]
    request(base, "/api/v1/events/batch", {"events": [
        event(book, 1, "EXECUTION"), execution | {"quantity": execution["quantity"] + 7},
    ]}, 409)
    request(base, "/api/v1/events/batch", {"events": [None]}, 400)
    request(base, "/api/v1/events", execution | {"price": -1}, 400)
    request(base, "/api/v1/events", execution | {"quantity": 100.5}, 400)
    if replay:
        broker_replay(execution)

    corrected = event(book, 0, "SETTLEMENT", revision=3)
    request(base, "/api/v1/events", corrected, 202)
    wait_for_decisions(base, book, 3)
    old = event(book, 0, "SETTLEMENT", revision=2, delta=9)
    conflict = event(book, 0, "SETTLEMENT", revision=3, delta=2, tag="conflict")
    repeated = event(book, 0, "SETTLEMENT", revision=3, tag="same-terms")
    request(base, "/api/v1/events/batch", {"events": [old, conflict, repeated]}, 202)
    final = wait_for_decisions(base, book, 6)
    assert final == {
        "matched": 1, "breaks": 0, "pending": 0, "acceptedEvents": 6,
        "awaitingPublication": 0, "decidedEvents": 6,
    }
    assert request(base, prefix + "/exceptions") == []
    audit = request(base, prefix + "/trades/T000000/audit?limit=2")
    audit += request(base, prefix + f"/trades/T000000/audit?after={audit[-1]['cursor']}")
    decisions = {entry["eventId"]: entry["decision"] for entry in audit}
    assert all(entry['eventId'] == entry['event']['eventId'] for entry in audit)
    assert len(audit) == 6 and decisions == {
        execution["eventId"]: "APPLIED", settlement["eventId"]: "APPLIED",
        corrected["eventId"]: "APPLIED", old["eventId"]: "STALE",
        conflict["eventId"]: "REVISION_CONFLICT", repeated["eventId"]: "REPEATED_REVISION",
    }
    print(json.dumps({"book": book, "broker_replay": replay, "result": "passed", **final}, indent=2))


def broker_restart(base, book):
    execution = event(book, 0, "EXECUTION")
    settlement = event(book, 0, "SETTLEMENT")
    subprocess.run(["docker", "compose", "stop", "kafka"], check=True, timeout=45)
    try:
        receipt = request(base, "/api/v1/events/batch", {"events": [execution, settlement]}, 202)
        assert receipt == {"accepted": 2, "duplicates": 0}
        summary = request(base, f"/api/v1/books/{book}/summary")
        assert summary["acceptedEvents"] == summary["awaitingPublication"] == 2
        assert summary["decidedEvents"] == 0
    finally:
        subprocess.run(["docker", "compose", "up", "-d", "--wait", "kafka"], check=True, timeout=120)
    final = wait_for_decisions(base, book, 2)
    assert final["matched"] == 1
    print(json.dumps({"book": book, "broker_restart": "passed", **final}, indent=2))


def benchmark(base, book, trades, clients):
    records = []
    expected = {"matched": 0, "breaks": 0, "pending": 0}
    for number in range(trades):
        execution = event(book, number, "EXECUTION")
        records.append(execution)
        case = number % 10
        if case == 9:
            expected["pending"] += 1
        else:
            expected["breaks" if case >= 7 else "matched"] += 1
            records.append(event(book, number, "SETTLEMENT", delta=int(case >= 7)))
        if case == 0:
            records.append(execution)
    batches = [records[i:i + 500] for i in range(0, len(records), 500)]

    start = perf_counter()
    with ThreadPoolExecutor(max_workers=clients) as pool:
        receipts = list(pool.map(
            lambda batch: request(base, "/api/v1/events/batch", {"events": batch}, 202), batches
        ))
    intake_seconds = perf_counter() - start
    accepted = sum(receipt["accepted"] for receipt in receipts)
    duplicates = sum(receipt["duplicates"] for receipt in receipts)
    assert accepted == 2 * trades - expected["pending"]
    assert duplicates == (trades + 9) // 10
    final = wait_for_decisions(base, book, accepted)
    elapsed = perf_counter() - start
    assert all(final[status] == count for status, count in expected.items()), (expected, final)

    cursor = ""
    seen = 0
    while page := request(base, f"/api/v1/books/{book}/exceptions?limit=500&after={cursor}"):
        for row in page:
            assert row["tradeId"] > cursor
            case = int(row["tradeId"][1:]) % 10
            assert (row["status"], row["differences"]) == {
                7: ("BREAK", ["quantity"]), 8: ("BREAK", ["quantity"]), 9: ("PENDING", ["settlement"])
            }[case]
            cursor = row["tradeId"]
            seen += 1
    assert seen == expected["breaks"] + expected["pending"]
    print(json.dumps({
        "book": book, "trades": trades, "submitted_events": len(records), "duplicates": duplicates,
        "intake_seconds": round(intake_seconds, 2), "end_to_end_seconds": round(elapsed, 2),
        "trades_per_second": round(trades / elapsed, 1), "exception_rows_verified": seen, **final,
    }, indent=2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base", default="http://127.0.0.1:8080")
    parser.add_argument("--trades", type=int, default=0, help="Run the load test with this many trades.")
    parser.add_argument("--clients", type=int, default=4)
    parser.add_argument("--broker-replay", action="store_true", help="Replay a processed UUID in the smoke test.")
    parser.add_argument("--broker-restart", action="store_true", help="Check intake and recovery through a broker restart.")
    args = parser.parse_args()
    if args.trades < 0 or not 1 <= args.clients <= 8:
        parser.error("trades must be nonnegative and clients must be between 1 and 8")
    run_book = ("load-" if args.trades else "smoke-") + uuid4().hex[:12]
    if args.trades:
        benchmark(args.base, run_book, args.trades, args.clients)
    else:
        smoke(args.base, run_book, args.broker_replay)
        if args.broker_restart:
            broker_restart(args.base, 'recovery-' + uuid4().hex[:12])

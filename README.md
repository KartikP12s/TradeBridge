# TradeBridge

[![Verify and package TradeBridge](https://github.com/KartikP12s/TradeBridge/actions/workflows/ci.yml/badge.svg)](https://github.com/KartikP12s/TradeBridge/actions/workflows/ci.yml)

TradeBridge reconciles execution and settlement records for synthetic trades. It accepts events over REST, uses Kafka to distribute reconciliation work, and keeps the current state and decision history in PostgreSQL. An operations user can inspect unmatched trades, see which fields differ, and follow a break through correction.

**Measured run.** 100,000 synthetic trades produced 70,000 matches, 20,000 breaks, and 10,000 pending settlements. TradeBridge handled 10,000 duplicate submissions and processed 190,000 distinct events in 249.75 seconds end to end. The harness checked the full exception queue against its input cases. [Benchmark output](docs/benchmark-100k.json)

## Run it locally

Requires Java 17+, Maven, Docker Compose, and Python 3 for the demo scripts. All services bind to localhost by default.

```bash
docker compose up -d --wait
mvn verify
java -jar target/tradebridge-1.0.0.jar
```

Run the smoke test and load exercise from a second terminal in the repo.

```bash
python3 scripts/exercise.py --broker-replay --broker-restart
python3 scripts/exercise.py --trades 100000
```

The smoke test creates a missing-side exception, opens a quantity break, and fixes it with a higher settlement revision. It checks that stale and conflicting data stay visible in the audit without changing the match. The optional flags publish a duplicate directly to Kafka and verify that durable REST intake continues through a Kafka restart. Each exercise writes to a fresh book. The local infrastructure can be stopped with `docker compose down`. Its PostgreSQL and Kafka volumes persist across restarts.

## API

| Endpoint | Result |
| --- | --- |
| `POST /api/v1/events` | Validate and accept one event. |
| `POST /api/v1/events/batch` | Atomically accept up to 500 events in an `events` array. |
| `GET /api/v1/books/{book}/trades/{tradeId}` | Current execution, settlement, status, and field differences. |
| `GET /api/v1/books/{book}/exceptions?after=&limit=50` | Open breaks and missing-side cases, ordered by trade ID. Pass the last trade ID as `after` to continue. |
| `GET /api/v1/books/{book}/trades/{tradeId}/audit?after=0&limit=50` | Original event terms, decision, timestamps, and cursor. Pass the last cursor as `after` to continue. |
| `GET /api/v1/books/{book}/summary` | Status totals, accepted events, publication backlog, and completed decisions. |
| `GET /actuator/health` | Service health. |

```bash
curl -fsS http://127.0.0.1:8080/api/v1/events \
  -H 'Content-Type: application/json' \
  -d '{
    "eventId": "6a3dba11-b3d3-4782-b524-d0a479c9a565",
    "book": "demo", "tradeId": "T000001", "source": "EXECUTION",
    "revision": 1, "instrument": "ACME", "currency": "USD",
    "side": "BUY", "quantity": 100, "price": 24.25, "settlementDate": "2027-06-03"
  }'
curl -fsS http://127.0.0.1:8080/api/v1/books/demo/exceptions
```

A `202` returns counts of new events and exact duplicates after PostgreSQL commits. The exception may take a moment to appear. Reusing an event ID with different terms returns `409` and rolls back the entire batch.

## Processing and failure behavior

```mermaid
flowchart LR
    client["REST producers"] --> intake["Intake transaction"]
    intake --> ledger[("PostgreSQL event ledger / outbox")]
    ledger --> relay["Outbox relay"]
    relay --> kafka["Kafka · key = book/tradeId"]
    kafka --> consumer["Reconciliation transaction"]
    ledger --> consumer
    consumer --> ledger
    consumer --> current[("Current trade state")]
    ledger --> reads["Audit and summary API"]
    current --> reads
```

- **Durability and replay.** Intake and the outbound work item are the same committed row. The relay publishes the event UUID and waits for broker acknowledgment before marking the row published. If it crashes in that window, the UUID can be sent again. The consumer applies the trade update and records the decision in one transaction. Kafka offsets advance after the listener returns. A redelivery finds an existing decision and skips the write. Kafka carries a reference, so PostgreSQL is required to replay or rebuild from the retained event history.
- **Matching and corrections.** Each side advances independently by revision. An equal revision with identical economic terms is recorded as `REPEATED_REVISION`, and an equal revision with changed terms is recorded as `REVISION_CONFLICT`. The first applied version stays active until the source submits a higher revision. Matching compares instrument, currency, side, quantity, decimal price, and settlement date. A missing side stays `PENDING`.
- **Concurrency.** Book and trade ID determine the Kafka key, keeping the two sides on the same partition. The database also locks the current trade row and the undecided event row. The relay uses `SKIP LOCKED` to claim unpublished rows. Latest-revision logic remains necessary because sources can arrive late and relay retries can change publication order.
- **Operating scope.** This is a single-broker synthetic lab. A deployed system would need authentication, replicated infrastructure, retention and archival rules, and a workflow for aging or assigning breaks. The current exception queue reflects live state. The consumer retries database failures before committing offsets. An unavailable database or consistently failing record can delay progress on the affected consumer.

## Benchmark and interview discussion

The recorded run used a single Java 17 process, PostgreSQL 16 and Kafka 3.9.1 in Docker Desktop on an Apple M2 with 8 GB of host memory, six Kafka partitions, three consumers, and four HTTP clients submitting batches of up to 500 events. The timer starts at the first submission and ends when PostgreSQL reports every event published and decided. The 72.54-second intake measurement ends at the final HTTP response. The subsequent exception scan validates results outside the throughput timer. These figures describe this run and workload.

The design question to walk through is **what happens if a crash lands between a successful write and the next acknowledgment?** Trace that window at both boundaries, then use the live exception queue and audit to show which invariants hold. For the performance discussion, first measure database round trips and consumer lag. Compare bulk writes with the present per-event statements before increasing partition count or consumer concurrency.

GitHub Actions runs the JUnit suite and the live Kafka/PostgreSQL checks. Successful runs produce an executable JAR. A version tag publishes the verified JAR as a GitHub release.

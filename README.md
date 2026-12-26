# matchplane

Distributed matchmaking engine separating high-throughput queue churn from correctness-critical state.

Matchmaking combines bursty, duplicate, and out-of-order events (joins, cancels, retries, ready-checks) with strict invariants like no double-booking players and safe failover. Putting every ticket through consensus bottlenecks throughput, while relying solely on eventual consistency risks split-brain lobbies or stale actions.

## Architecture

```mermaid
flowchart LR
    Edge["Edge Gateway\n(Go + Kafka)"] --> Commands["Kafka: mm.commands.v1\n(key: party_id)"]
    Commands --> S1["Stage 1: Lifecycle\n(dedup + cancel tombstones)"]
    S1 --> PoolEv["Kafka: mm.pool_events.v1\n(key: pool_shard_id)"]
    PoolEv --> S2["Stage 2: Shard Matcher\n(MMR buckets + expansion timers)"]
    Raft["Control Plane\n(3-node hashicorp/raft + BoltDB)"] --> Control["Compacted Kafka Control Topics\n(mm.control.leases / config)"]
    Control --> S2
    Raft -.->|"monotonic epoch sync"| Gate["Commit Gate\n(Go + Postgres CAS)"]
    S2 --> Props["Kafka: mm.proposals.v1"]
    Props --> Gate
    Gate -->|"partial decline / timeout"| Requeue["Kafka: mm.requeue.v1"]
    Requeue --> S2
    Gate --> Audit["Kafka: mm.outcomes / audit.v1"]
    Audit --> CH["ClickHouse\n(queue health + forensics)"]
    Audit --> Spark["PySpark\n(rating calibration + replay)"]
    Spark -.->|"candidate_config.json"| Raft
```

- **Control plane (`internal/controlplane`, `cmd/control-plane`):** Deterministic 3-node `hashicorp/raft` FSM backed by BoltDB and file snapshots. Owns shard leases, monotonic fencing tokens (`lease_epoch`), pool `config_epoch`, lease-expiry sweeps, and shard splits.
- **Data plane (`internal/matcher`, `cmd/matcher`, `flink/`):** Two-stage streaming design—party-keyed deduplication and cancel tombstones (`cancel-before-join` protection), followed by shard-keyed MMR bucketing, wait-time spread expansion, and broadcast control state. Implemented both as a Raft-leased Go worker and an Apache Flink 1.20 DataStream job.
- **Commit gate (`internal/commitgate`, `cmd/commit-gate`, `migrations/001_init.sql`):** Transactional PostgreSQL boundary checking exact `lease_epoch`/`config_epoch` matches, acquiring row locks in sorted `ticket_id`/`player_id` order to avoid deadlocks, enforcing `PRIMARY KEY (player_id)` on `active_player_claims`, and handling ready-check declines/timeouts while preserving `enqueued_at` on innocent requeues.
- **OLAP (`clickhouse/001_init.sql`):** Single-node ClickHouse schema with Kafka ingestion materialized views and `quantileTDigest` queue-health/fencing-forensics views.
- **Offline batch (`spark/calibrate_and_replay.py`):** PySpark job computing party-size win-rate residuals and evaluating candidate expansion curves over archived Parquet outcomes, writing a `candidate_config.json` recommendation for controlled submission to Raft.
- **Load harness & oracle (`cmd/loadgen`, `cmd/oracle`, `scripts/chaos_smoke.sh`):** Drives skewed bimodal MMR distributions, duplicate commands, cancel-before-join races, stale-epoch proposals, overlapping commit races, and ready-check declines, then verifies invariants directly against Postgres.

## Core Invariants

1. **`INV-1` No double-booking:** `active_player_claims` enforces a single active claim per `player_id` at the storage layer.
2. **`INV-2` No ghost queues:** Cancel tombstones drop delayed joins; acknowledged cancels prevent subsequent commits.
3. **`INV-3` Monotonic fencing:** `shard_fence` rejects both stale (`<`) and unauthorized future (`>`) `lease_epoch` proposals; only the Raft control plane advances epochs.
4. **`INV-4` Config consistency:** Every committed match obeys its stamped `config_epoch` and balanced team constraints.
5. **`INV-5` Requeue priority:** Ready-check declines/timeouts requeue innocent tickets with original `enqueued_at` preserved.
6. **`INV-6` Conservation of tickets:** Every accepted join settles into a single valid state with idempotent replay via `processed_events` and `matches.proposal_id`.

## Verified Results

Sample run of `make chaos` (600 skewed tickets, 15% duplicates, 10% cancels, 10% ready-check declines, 20 stale-epoch proposals, 25 concurrent overlap races against Postgres 16 + 3-node Raft):

- Runtime: `1987 ms`
- Deduplicated joins: `70 / 70`
- Cancel-before-join tombstone hits: `30` (`54` DB cancellations)
- Stale `lease_epoch` rejections: `20 / 20`
- Overlapping race rejections: `25` (`23` `ticket_not_searching`, `2` `ticket_version_conflict`)
- Declined ready-checks: `31` → `31` innocent requeues (`requeue_amplification_ratio: 0.054`)
- Wait percentiles (`enqueued_at` → `committed_at`): p50 `2551 ms`, p95 `3218 ms`, p99 `3533 ms`
- Oracle verdict: `passed: true` (`INV-1` through `INV-6` all green, `0` violations)

## Quickstart

```bash
# Start core infrastructure (Postgres 16 + KRaft Kafka 3.9)
make up

# Run unit tests + embedded 3-node Raft failover test with race detector
make test

# Run live Postgres concurrency & fencing integration tests
make test-integration

# Run end-to-end load, fault injection, and oracle check
make chaos

# Package the Apache Flink DataStream job JAR
make flink-build

# Run the offline PySpark calibration & replay job (batch Compose profile)
make spark-calibrate
```

Optional Docker Compose profiles:

```bash
docker compose -f infra/docker-compose.yml --profile analytics up -d   # ClickHouse
docker compose -f infra/docker-compose.yml --profile streaming up -d   # Flink JM + TM
```

## Layout

```text
cmd/            Runnable binaries (edge, commit-gate, control-plane, matcher, loadgen, oracle)
internal/       Core packages (events, commitgate, controlplane, matcher)
migrations/     PostgreSQL schema
flink/          Apache Flink Java DataStream job (Maven)
clickhouse/     ClickHouse MergeTree + Kafka MV schema
spark/          PySpark calibration and counterfactual replay script
infra/          Profiled Docker Compose stack
scripts/        End-to-end chaos and oracle runner
```

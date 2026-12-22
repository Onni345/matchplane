# matchplane

Distributed matchmaking engine separating high-throughput queue churn from correctness-critical state.

Matchmaking mixes bursty, duplicate, and out-of-order events (joins, cancels, retries, ready-checks) with strict invariants like no double-booking players and safe failover. Putting every ticket through consensus bottlenecks throughput, while relying solely on eventual consistency risks split-brain lobbies or stale actions.

## Architecture

- **Control plane (`hashicorp/raft`):** Low-QPS consensus for shard ownership leases, monotonic fencing tokens (`lease_epoch`), config epochs, and shard split/drain state.
- **Data plane (Kafka KRaft + Apache Flink):** Two-stage streaming pipeline—party-keyed lifecycle/dedup/cancel tombstones, followed by shard-keyed bucketing, wait-time expansion timers, and match proposals using broadcast control state.
- **Commit gate (Go + PostgreSQL):** Transactional reservation boundary validating fencing tokens and claiming member tickets atomically via conditional writes (`version` + `state`).
- **OLAP (ClickHouse):** Queue health, wait-time percentiles, balance distributions, abort/fencing forensics, and read-only ETA queries.
- **Offline batch (PySpark):** Rating/party-offset calibration, expansion-curve fitting, and replay analysis run on archived Parquet logs.
- **Chaos harness & oracle (Go):** Skewed workloads, duplicate/late/reordered events, worker pauses, leader failovers, and an independent invariant checker.

## Core Invariants

1. No player is in more than one active committed match at a time.
2. A ticket cancelled prior to commit is never matched; delayed joins after a cancel tombstone are dropped.
3. No match commits with a `lease_epoch` older than the shard's current fencing epoch.
4. Every committed match obeys the pool rules of its stamped `config_epoch`.
5. Aborts and partial ready-check failures requeue innocent players with original wait-time priority and bounded backoff.
6. Every accepted join reaches a single terminal state (`matched`, `cancelled`, `timed_out`, or `rejected`).

## Stack

- Go (control plane, edge gateway, commit gate, load/chaos harness, oracle)
- PostgreSQL (transactional commit gate store)
- Apache Kafka in KRaft mode + Apache Flink (Java DataStream API)
- ClickHouse (single-node analytics)
- PySpark (on-demand batch jobs)
- Docker Compose (profiled: `core`, `streaming`, `analytics`, `batch`)

## Usage

```bash
make help
```

> Work in progress: currently bootstrapping the repository and Phase 1 vertical slice.

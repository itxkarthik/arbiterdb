# ArbiterDB

ArbiterDB is a Raft-backed distributed key-value database written in Go. It is an educational systems project focused on the parts that make replicated storage difficult: leader election, majority commit, durable state, safe client retries, log compaction, snapshot recovery, and follower catch-up.

The repository runs as a real three-node local cluster and continues accepting writes after losing one node.

## Features

- Raft leader election with randomized election timeouts
- Replicated `PUT` and `DELETE` operations
- Majority commit before client success
- Ordered state-machine application with durable acknowledgements
- Persistent term, vote, applied index, snapshot boundary, and Raft log
- Incremental append-only log persistence on the normal replication path
- Client leader discovery, redirect handling, connection reuse, and bounded retries
- Stable request IDs and state-machine deduplication across retries and restarts
- Local snapshots and Raft log compaction
- `InstallSnapshot` catch-up for followers behind the compacted log
- Snapshot-safe preservation of request deduplication state
- Cluster status command
- Race-tested unit and in-process cluster tests
- Reproducible Go benchmarks

## Architecture

```mermaid
flowchart TD
    CLI[ArbiterDB CLI] --> CC[Cluster-aware client]
    CC -->|PUT / GET / DELETE| L[Raft leader]
    CC -->|initial request| F1[Raft follower]
    F1 -->|leader hint| CC

    L -->|AppendEntries| F1
    L -->|AppendEntries or InstallSnapshot| F2[Raft follower]

    L --> RL[Persistent Raft log]
    RL --> AP[Ordered apply worker]
    AP --> WAL[State-machine WAL]
    WAL --> KV[KV store]
    KV --> SNAP[Snapshot store]
```

Each local node currently exposes the client API and internal Raft service on one gRPC address. Node identity and peer addresses are configured independently in `config/node1.json`, `config/node2.json`, and `config/node3.json`.

## Requirements

- Go 1.25.6 or newer
- Linux, macOS, or another environment with POSIX-compatible shell scripts

`protoc` is only needed when changing `api/kv.proto`; generated Go files are included.

## Quick start

Start with a clean three-node cluster:

```bash
./scripts/reset_cluster.sh
./scripts/run_cluster.sh
```

This starts:

| Node | Address | Data directory |
|---|---|---|
| node1 | `localhost:8080` | `data/node1` |
| node2 | `localhost:8081` | `data/node2` |
| node3 | `localhost:8082` | `data/node3` |

The sample configuration also exposes a node-local metrics endpoint on `localhost:9090`, `localhost:9091`, and `localhost:9092` respectively.

Define the bootstrap addresses once for the examples:

```bash
NODES=localhost:8080,localhost:8081,localhost:8082
```

Check election status:

```bash
./bin/arbiterdb --nodes "$NODES" status
```

Write and read data:

```bash
./bin/arbiterdb --nodes "$NODES" put name Karthik
./bin/arbiterdb --nodes "$NODES" get name
./bin/arbiterdb --nodes "$NODES" delete name
```

Commands are case-insensitive.

Stop the cluster without deleting persisted state:

```bash
./scripts/stop_cluster.sh
```

Delete all local cluster state:

```bash
./scripts/reset_cluster.sh
```

> `reset_cluster.sh` permanently removes the local `data/node1`, `data/node2`, and `data/node3` directories.

## Leader-failure demonstration

1. Start the cluster and find the leader:

   ```bash
   ./bin/arbiterdb --nodes "$NODES" status
   ```

2. Commit data:

   ```bash
   ./bin/arbiterdb --nodes "$NODES" put before-failure committed
   ```

3. If the status output reports `node2` as leader, stop it:

   ```bash
   kill "$(cat logs/node2.pid)"
   ```

4. Wait briefly for election and check status again:

   ```bash
   ./bin/arbiterdb --nodes "$NODES" status
   ```

5. Commit through the remaining majority:

   ```bash
   ./bin/arbiterdb --nodes "$NODES" put after-failure committed
   ./bin/arbiterdb --nodes "$NODES" get before-failure
   ./bin/arbiterdb --nodes "$NODES" get after-failure
   ```

The client first prefers its cached leader. If that node is unavailable or responds with a leader hint, the client retries another configured node using the same logical request ID.

Logs and PID files are written under `logs/`.

## Persistence and recovery

Each node owns a separate data directory containing:

```text
data/node1/
├── raft/
│   ├── raft-state.json
│   └── raft-log.json
├── snapshot/
│   └── snapshot.json
└── wal.log
```

The files serve different purposes:

- `raft-state.json` stores durable Raft metadata such as the current term, vote, applied index, and compacted boundary.
- `raft-log.json` stores post-snapshot Raft entries in append-friendly JSON Lines format.
- `snapshot.json` stores the complete deterministic state-machine state through a specific Raft index and term.
- `wal.log` records applied state-machine operations after the recovery base.

On restart, ArbiterDB restores the snapshot, replays applicable state-machine WAL records, loads Raft hard state and remaining entries, and always starts in the follower role.

A follower whose replication position is older than the leader's compacted boundary receives `InstallSnapshot`, restores that state, and then resumes normal `AppendEntries` replication after the snapshot index.

## Consistency semantics

Writes are acknowledged only after their Raft entry is:

1. persisted by the leader;
2. replicated to a majority;
3. committed;
4. applied by the leader's state machine.

Followers reject client operations and return leader information. The cluster-aware client performs bounded retries with context deadlines and reuses one request ID across write attempts. Applied request IDs are included in snapshots, giving remembered requests an at-most-once state-machine effect.

A request ID is remembered for 100,000 Raft log entries after it is applied. The window is measured in log index rather than time, so every replica makes the same decision; a retry within the window has no second effect, and an ID reused after it is treated as a new request. A client command (key, value and request ID together) is limited to 1 MiB.

**Upgrading from a version without the window:** older snapshots stored request IDs without the index at which they were applied, so a node restored from such a snapshot dates those IDs at the snapshot index, while a node rebuilt from its WAL uses the original index. The two can disagree only about the same request ID resent more than 100,000 entries after its first use. Finish the rolling upgrade, and let each node take a new snapshot, before relying on the window for very old request IDs.

`GET` is routed to the node currently believed to be leader. ArbiterDB does **not yet implement Raft ReadIndex or a quorum-confirmed read barrier**, so the current read path should not be described as fully linearizable during every possible partition or leadership transition.

## Testing

Run all tests:

```bash
make test
```

Run with the Go race detector:

```bash
make race
```

Run every pre-commit gate (gofmt check, vet, staticcheck, race tests):

```bash
make check
```

Important cluster scenarios covered by the test suite include:

- one leader elected per observed term;
- majority replication and ordered application;
- no successful commit without a majority;
- leader replacement after failure;
- offline follower log catch-up;
- snapshot installation followed by tail-log replication;
- persistent-state recovery;
- duplicate request suppression;
- stale Raft and snapshot RPC handling.

## Metrics and operational logs

When `metrics_address` is set in a node configuration, ArbiterDB serves dependency-free Prometheus text metrics at:

```bash
curl http://localhost:9090/metrics
```

The endpoint includes node-labelled gauges for term, role, commit index, applied index, log index, and snapshot boundary, plus counters for:

```text
raft elections and local leader transitions
client proposals and proposal failures
received AppendEntries RPCs
outbound replication RPC failures
created and installed snapshots
installed snapshot bytes
```

Raft lifecycle events use structured standard-library logs, for example:

```text
node=node2 state=candidate term=4 event=election_started
node=node2 state=leader term=4 event=leader_elected
node=node2 state=leader term=4 event=commit_advanced commit_index=18 replicas=2
```

Metrics are optional; omit `metrics_address` to disable the HTTP listener. The metrics endpoint is intentionally unauthenticated for local development and must not be exposed publicly without network controls or an authenticated proxy.

## Benchmarks

Run the benchmark suite:

```bash
./scripts/run_benchmarks.sh
```

Or through Make:

```bash
make benchmark
```

The defaults run each benchmark three times for one second. Override them with:

```bash
BENCHTIME=3s COUNT=5 ./scripts/run_benchmarks.sh
```

The suite measures:

- in-memory KV reads, writes, deletes, and parallel reads;
- 10,000-key snapshot creation and restoration;
- durable state-machine application including WAL `fsync`;
- duplicate-request handling;
- three-node Raft replication, commit, and application using in-memory transport and Raft storage.

The in-memory Raft benchmark intentionally excludes gRPC and disk latency. The durable state-machine benchmark includes disk synchronization. Keep those scopes separate when interpreting or publishing results.

## Build and development commands

```bash
make help           # list all targets
make build          # build server and CLI
make test           # run unit and cluster tests
make race           # run tests with race detection
make vet            # run go vet
make fmt            # gofmt all Go files in place
make fmt-check      # fail if any file is not gofmt-formatted
make lint           # run staticcheck (pinned version)
make tidy           # tidy go.mod and go.sum
make check          # fmt-check, vet, lint, and race tests
make benchmark      # run reproducible benchmarks
make cluster        # build and start three local nodes
make stop-cluster   # stop local nodes and retain data
make reset-cluster  # delete local cluster data
```

## Add a non-voting learner at runtime

Build the latest server and CLI (`make build`), then start the original three-node cluster. A new process must explicitly start with `"role": "learner"`, a unique ID/address/data directory, and the three existing voters as its bootstrap peers. For example, save this as `config/node4.json`:

```json
{
  "node_id": "node4",
  "role": "learner",
  "address": "localhost:8083",
  "data_dir": "data/node4",
  "snapshot_threshold": 1000,
  "peers": [
    {"id": "node1", "address": "localhost:8080"},
    {"id": "node2", "address": "localhost:8081"},
    {"id": "node3", "address": "localhost:8082"}
  ]
}
```

Run that process in a separate terminal:

```bash
./bin/arbiterdb-server --config config/node4.json
```

Register it with the existing cluster:

```bash
./bin/arbiterdb --nodes localhost:8080,localhost:8081,localhost:8082 add-learner node4 localhost:8083
./bin/arbiterdb --nodes localhost:8080,localhost:8081,localhost:8082 members
./bin/arbiterdb --nodes localhost:8080,localhost:8081,localhost:8082 wait-learner node4 --timeout 30s
./bin/arbiterdb --nodes localhost:8080,localhost:8081,localhost:8082 promote-learner node4 --timeout 30s
./bin/arbiterdb --nodes localhost:8083 status
```

Registration is a replicated command committed by the existing voter quorum, not a local peer-list mutation. Repeating the same ID/address is idempotent; conflicting IDs/addresses are rejected. Registration survives leader failover and is retained in snapshots. Success means registration has committed and applied, **not** that the learner has already caught up.

`members` reports the first bootstrap node's atomic local view, which can lag the leader, without changing the client's cached leader. It includes `is_leader`, term, commit index, and each member's match index, replication lag, and readiness. Progress is explicitly **unknown** on followers and on leaders before a current-term acknowledgement; known progress is leader-local only. `ready` applies only to learners and requires a replication acknowledgement in the current term and a match index at least the current commit index. This is not a quorum-confirmed or linearizable observation.

`wait-learner node4 --timeout 30s` routes initial follower redirects to the leader, captures a **fixed** commit-index target, and waits for a current-term acknowledgement at or beyond that target. It prints the learner ID, term, target index, and acknowledged match index. The positive `--timeout` sets the overall CLI deadline, including connection setup and initial redirects (default 30s, not the usual 3s). Once the leader starts the wait, it is bounded by the earlier of the remaining caller deadline and the server's independent 30s cap. Values above 30s are accepted but **do not extend the server wait cap** or restart an expired wait; values below 30s shorten the overall command deadline. Cancellation and expiry return `Canceled` and `DeadlineExceeded`. A leadership change during the wait returns `Aborted`; neither that response nor `Unavailable` is transparently retried, so a new invocation is an explicit new observation that may choose a different target. Missing members return `NotFound`, non-learners `FailedPrecondition`, and malformed IDs `InvalidArgument`.

A successful wait is **not itself voter promotion**, proof of state-machine application, or permanent readiness: later writes may immediately put the learner behind again. `promote-learner node4 --timeout 30s` performs the voter change through a committed joint configuration, requiring majorities of both old and new voter sets for elections and commits. The learner must be caught up through the current committed prefix and acknowledge the joint configuration in the current leader term before the final stable configuration is proposed. Repeating promotion after it is already complete is idempotent; retrying while a matching joint transition is in progress resumes that transition. A leadership change aborts the current promotion attempt; rerun the command against the cluster to resume safely. Promotion does not add a node's process or data directory automatically. Member removal and general voter-set replacement are not exposed. The original cluster scripts only manage node1–node3; stop node4 separately and retain its data directory for recovery.

The administrative service currently shares the unauthenticated gRPC listener. Use it only on a trusted local/private network.

## Current limitations

ArbiterDB is a systems-learning project, not a production database. Current limitations include:

- dynamic voter addition is supported through learner promotion and joint consensus; member removal and general voter-set replacement are not exposed;
- unary whole-snapshot transfer rather than chunked streaming;
- no snapshot checksum, compression, or resume support;
- no ReadIndex-based linearizable read implementation;
- one shared gRPC address per node for client and Raft traffic;
- no authentication, TLS configuration, authorization, quotas, or multi-tenancy;
- no cross-file transactional storage layer for snapshot, log, and metadata updates.

Dynamic membership is represented by committed Raft configuration log entries. Do not manually edit the peer list to change voters.

## Roadmap

- Fault-injection and multi-process integration testing
- Voter removal and general joint-consensus configuration replacement
- Chunked snapshot transfer with checksums
- ReadIndex-based linearizable reads
- TLS and administrative API separation
- CI workflows and release automation

## Repository layout

```text
api/                 protobuf and generated gRPC API
cmd/client/          cluster-aware CLI
cmd/server/          node process and state-machine worker
config/              three-node local configuration
internal/kv/         concurrent KV store
internal/raft/       Raft consensus, persistence, snapshots, and tests
internal/snapshot/   atomic file-backed snapshot storage
internal/statemachine/ durable command application and deduplication
internal/transport/  gRPC servers, Raft transport, and cluster client
internal/wal/        state-machine write-ahead log
scripts/             cluster lifecycle and benchmark scripts
```

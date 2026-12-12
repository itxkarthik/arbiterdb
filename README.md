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
- `InstallSnapshot` catch-up for followers behind the compacted log, streamed in 1 MiB chunks with a SHA-256 checksum
- Linearizable reads through ReadIndex
- PreVote and CheckQuorum, so a partitioned node cannot disrupt a healthy leader
- Member removal through joint consensus
- Separate client, Raft and admin listeners, mutual TLS between peers, and an admin bearer token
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

**Upgrading from a version without the window:** older snapshots stored request IDs without the index at which they were applied. A node restored from such a snapshot dates those IDs at the snapshot index, while a node rebuilt from its WAL keeps the original index, and later snapshots preserve both dates. Do not reuse a request ID applied before the upgrade until the log is more than 100,000 entries past the newest snapshot written by the old version.

`GET` is linearizable. The leader records its commit index, confirms it is still leader with a round of heartbeats acknowledged by a majority, waits until that index is applied, and then reads. A leader that has not yet committed an entry from its own term answers `Unavailable` until its start-of-term no-op commits; a deposed leader answers with a not-leader redirect.

Elections use PreVote: a node first asks whether it could win without raising its term, so a node returning from a partition cannot force a healthy leader to step down. With CheckQuorum, a leader that has not heard from a majority within an election timeout steps down.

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
- stale Raft and snapshot RPC handling;
- a crash after every write step of snapshot creation and installation;
- acknowledged writes surviving repeated SIGKILLs of random nodes.

Fuzz targets check that damaged files either fail to load or load to something
usable: `FuzzLoadLog` and `FuzzLoadMembership` (`internal/raft`),
`FuzzWALReplay` (`internal/wal`) and `FuzzDecodeWALRecord`
(`internal/statemachine`). Their seed inputs, including the ones that found
bugs, live in each package's `testdata/fuzz`. To fuzz one for a few minutes:

```bash
go test ./internal/raft -run '^$' -fuzz '^FuzzLoadLog$' -fuzztime 3m
```

### Linearizability check

`make linearizability` (about 30 s) runs a real three-node cluster with four
clients doing random gets, puts and deletes on three keys. Meanwhile a nemesis
kills, pauses (SIGSTOP) or partitions the leader every few seconds. A
partition cuts only Raft traffic, through proxies in the test, so the cut-off
leader still answers clients. [Porcupine](https://github.com/anishathalye/porcupine)
then checks that the recorded history is linearizable. On failure it saves an
HTML view of the history and prints its path. The test is behind the
`linearizability` build tag, so `make test` does not run it.

With both ReadIndex and CheckQuorum switched off, the check reports stale reads.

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
CheckQuorum step-downs (arbiterdb_raft_check_quorum_step_downs_total)
created and installed snapshots
installed snapshot bytes
```

Raft lifecycle events are logged with `log/slog` as `key=value` text on stderr, for example:

```text
time=2026-12-13T10:15:02.114Z level=INFO msg=election_started node=node2 state=candidate term=4
time=2026-12-13T10:15:02.131Z level=INFO msg=leader_elected node=node2 state=leader term=4
time=2026-12-13T10:15:02.140Z level=INFO msg=commit_advanced node=node2 state=leader term=4 commit_index=18 replicas=2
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
make linearizability # Porcupine check under leader kills, pauses and partitions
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

A successful wait is **not itself voter promotion**, proof of state-machine application, or permanent readiness: later writes may immediately put the learner behind again. `promote-learner node4 --timeout 30s` performs the voter change through a committed joint configuration, requiring majorities of both old and new voter sets for elections and commits. The learner must be caught up through the current committed prefix and acknowledge the joint configuration in the current leader term before the final stable configuration is proposed. Repeating promotion after it is already complete is idempotent; retrying while a matching joint transition is in progress resumes that transition. A leadership change aborts the current promotion attempt; rerun the command against the cluster to resume safely. Promotion does not add a node's process or data directory automatically. The original cluster scripts only manage node1–node3; stop node4 separately and retain its data directory for recovery.

`remove-member node4 --timeout 30s` removes a voter through a joint configuration (old and new voter sets must both agree), then drops the node from every peer list; a learner is dropped directly. A leader removing itself steps down once the new voter set commits and the command returns a not-leader error: rerun it, and the new leader finishes the removal. The last voter cannot be removed. Stop the removed process afterwards; it can no longer win an election.

## Separate listeners, TLS and admin token

By default a node serves client, Raft and admin RPCs on `address`. Optional fields move them apart and secure them:

```json
{
  "node_id": "node1",
  "address": "localhost:8080",
  "raft_address": "localhost:7080",
  "admin_address": "localhost:6080",
  "admin_token": "change-me",
  "tls": {"cert_file": "certs/node1.pem", "key_file": "certs/node1-key.pem", "ca_file": "certs/ca.pem"},
  "peers": [
    {"id": "node2", "address": "localhost:8081", "raft_address": "localhost:7081", "admin_address": "localhost:6081"}
  ]
}
```

- `raft_address`: peers replicate here. With `tls`, this port requires TLS 1.3 and a client certificate signed by `ca_file`; every node uses its certificate both to serve and to dial. Each certificate must name the host peers dial (for example an IP SAN of 127.0.0.1). `tls` requires a separate `raft_address`, because KV clients have no certificate.
- `admin_address`: the admin service moves here. Not-leader redirects from it name the leader's admin address; KV redirects always name client addresses.
- `admin_token`: every admin RPC must carry `authorization: Bearer <token>`, or it fails with `Unauthenticated`. Admin commands in the CLI send `--token`, which defaults to `$ARBITERDB_ADMIN_TOKEN`; KV commands never send it. The admin and client ports are plaintext, so keep the admin port on a trusted network.

With split listeners, point admin commands at admin addresses (`--nodes localhost:6080,...`) and give `add-learner` the new node's Raft address. A learner added at runtime redirects clients to that Raft address until it appears with its client address in the other nodes' configs.

## Current limitations

ArbiterDB is a systems-learning project, not a production database. Current limitations include:

- voters change one at a time (promote a learner, remove a member); replacing several voters in one configuration change is not exposed;
- a follower assembles a streamed snapshot in memory before installing it, and an interrupted transfer starts over (no compression or resume);
- TLS covers only peer traffic; client and admin ports are plaintext, and the admin token is a single shared secret with no per-user authorization;
- no quotas or multi-tenancy;
- no cross-file transactional storage layer for snapshot, log, and metadata updates.

Dynamic membership is represented by committed Raft configuration log entries. Do not manually edit the peer list to change voters.

## Roadmap

- General joint-consensus configuration replacement
- TLS for client and admin ports
- Release automation

## Repository layout

```text
api/                 protobuf and generated gRPC API
cmd/client/          cluster-aware CLI
cmd/server/          node process and state-machine worker
config/              three-node local configuration
internal/fsutil/     crash-safe atomic file writes
internal/kv/         concurrent KV store
internal/raft/       Raft consensus, persistence, snapshots, and tests
internal/snapshot/   atomic file-backed snapshot storage
internal/statemachine/ durable command application and deduplication
internal/transport/  gRPC servers, Raft transport, and cluster client
internal/wal/        state-machine write-ahead log
scripts/             cluster lifecycle and benchmark scripts
```

## License

MIT. See [LICENSE](LICENSE).

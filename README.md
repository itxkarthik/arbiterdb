# ArbiterDB

[![CI](https://github.com/itxkarthik/arbiterdb/actions/workflows/ci.yml/badge.svg)](https://github.com/itxkarthik/arbiterdb/actions/workflows/ci.yml)
[![Go version](https://img.shields.io/badge/go-1.26-00ADD8)](go.mod)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

ArbiterDB is a Raft-backed distributed key-value database written in Go. It is an educational systems project focused on the parts that make replicated storage difficult: leader election, majority commit, durable state, safe client retries, log compaction, snapshot recovery, and follower catch-up.

The repository runs as a real three-node local cluster and continues accepting writes after losing one node.

## Features

**Consensus**
- Raft leader election with randomized timeouts, PreVote and CheckQuorum
- Majority commit before a client sees success
- Linearizable reads through ReadIndex
- Runtime membership through joint consensus: add learners, promote or remove one member, or replace several voters in one change

**Storage and recovery**
- Persistent term, vote, applied index, snapshot boundary and an append-only Raft log
- Snapshots with log compaction, and `InstallSnapshot` catch-up streamed to disk in 1 MiB chunks with a SHA-256 checksum
- Crash-safe atomic file writes; a node always restarts as a follower

**Clients and operations**
- Cluster-aware client with leader discovery, redirects and bounded retries
- Request IDs that make retried writes take effect at most once, across restarts and snapshots
- Separate client, Raft and admin listeners, mutual TLS between peers, TLS for clients and an admin bearer token
- Prometheus metrics and structured `log/slog` logs

**Testing**
- Race-tested unit and in-process cluster tests, run in CI on every pull request and push to `main`
- Crash injection at every snapshot write, and SIGKILL tests on a real cluster
- Fuzzing of the Raft log, membership and WAL formats
- A Porcupine linearizability check under leader kills, pauses and network partitions
- Reproducible Go benchmarks

## Architecture

```mermaid
flowchart TD
    CLI[ArbiterDB CLI] --> CC[Cluster-aware client]
    CLI -->|admin: add / promote / remove| L
    CC -->|PUT / GET / DELETE| L[Raft leader]
    CC -->|initial request| F1[Raft follower]
    F1 -->|leader hint| CC

    L -->|AppendEntries| F1
    L -->|AppendEntries or InstallSnapshot| F2[Raft follower]
    L -.->|AppendEntries, no vote| LR[Learner]

    L --> RL[Persistent Raft log]
    RL --> AP[Ordered apply worker]
    AP --> WAL[State-machine WAL]
    WAL --> KV[KV store]
    KV --> SNAP[Snapshot store]
```

By default each node serves the client, Raft and admin APIs on one gRPC address; they can be split onto separate ports (see [Separate listeners, TLS and admin token](#separate-listeners-tls-and-admin-token)). The local cluster's nodes are configured in `config/node1.json`, `config/node2.json` and `config/node3.json`.

## Install

Each [release](https://github.com/itxkarthik/arbiterdb/releases) has prebuilt `arbiterdb-server` and `arbiterdb` (CLI) binaries for Linux and macOS on amd64 and arm64, and a `SHA256SUMS` file. For example, on Linux amd64:

```bash
version=v0.1.0 # pick a release
base=https://github.com/itxkarthik/arbiterdb/releases/download/$version
curl -fL -O "$base/arbiterdb-server-$version-linux-amd64" -O "$base/arbiterdb-$version-linux-amd64" -O "$base/SHA256SUMS"
sha256sum --check --ignore-missing SHA256SUMS
chmod +x arbiterdb-*-linux-amd64
./arbiterdb-$version-linux-amd64 --version
```

Pushing a `v*` tag runs `make check` and then publishes a release built with `make release`. To build from source instead, see below.

## Requirements

- Go 1.26 or newer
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
./bin/arbiterdb --nodes "$NODES" put user alice
./bin/arbiterdb --nodes "$NODES" get user
./bin/arbiterdb --nodes "$NODES" delete user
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

3. Stop the node that `status` reports as leader, for example `node2`:

   ```bash
   LEADER=node2
   kill "$(cat logs/$LEADER.pid)"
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

**Upgrading data from before the window:** snapshots written before it stored request IDs without their applied index, so a replica restored from one dates those IDs at the snapshot index while a replica rebuilt from its WAL keeps the original index. Until the log is more than 100,000 entries past the newest such snapshot, do not reuse a request ID applied before the upgrade, or replicas may disagree about whether it is a duplicate.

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

CI runs `make check` and the linearizability check below on every push to `main` and every pull request, and the linearizability check again nightly.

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

The in-memory Raft benchmark intentionally excludes gRPC and disk latency. The durable benchmarks include `fsync`, so run them on a real disk: on many Linux systems `/tmp` is a RAM disk where `fsync` costs nothing, which makes them look 20 to 400 times faster. Point Go at a disk-backed directory with `TMPDIR`:

```bash
TMPDIR=$HOME/.cache ./scripts/run_benchmarks.sh
```

Sample results (AMD Ryzen 7 5800H, NVMe SSD with btrfs, Go 1.27):

| Benchmark | Time per operation |
|---|---|
| KV store `Put` / `Get` | 20 ns / 12 ns |
| Snapshot of 10,000 keys: create / restore | 3.3 ms / 2.6 ms |
| Durable state-machine apply (WAL write + `fsync`) | 0.85 ms |
| Durable single-node proposal (Raft log + WAL `fsync`) | 1.7 ms |
| Three-node replicated proposal (in memory) | 0.24 ms |
| Duplicate request skipped | 9 ns |

## Build and development commands

```bash
make help           # list all targets
make build          # build server and CLI
make release        # cross-build release binaries and SHA256SUMS into dist/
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

What each command guarantees:

- **`add-learner`** commits the new member through Raft, so it survives leader failover and snapshots. Repeating it with the same ID and address is harmless; a conflicting ID or address is rejected. Success means the learner is registered, **not** that it has caught up.
- **`members`** shows one node's local view: roles, term, commit index and, on the leader, each member's match index, lag and readiness. It can lag the leader and is not a linearizable read.
- **`wait-learner`** waits until the learner has acknowledged everything committed when the wait started. `--timeout` (default 30s) bounds the whole command; the server caps one wait at 30s. A leader change ends the wait with `Aborted`: run it again.
- **`promote-learner`** makes a caught-up learner a voter through a joint configuration, in which both the old and the new voter sets must agree. Repeating it is safe: a finished promotion is a no-op, and an interrupted one resumes.
- **`remove-member`** removes a voter through a joint configuration, or drops a learner directly, and then removes it from every peer list. A leader that removes itself steps down and returns a not-leader error: run the command again and the new leader finishes it. The last voter cannot be removed.
- **`change-voters node1,node4,node5`** moves to exactly that voter set through one joint configuration, so the cluster never passes through intermediate voter sets. The voters that left, the leader included, are then removed from every peer list. Every new voter must be a caught-up learner. Repeating it is safe: an interrupted change resumes, and a replaced leader that steps down before the change finishes returns a not-leader error, which the CLI follows to the new leader. If a leader crashed during the change and the new leader compacted its log before the retry, a node that left can stay as a learner: list it with `members` and remove it with `remove-member`. `promote-learner` and `remove-member` are the one-member cases of this change.

Membership changes do not start or stop processes. The cluster scripts manage only node1 to node3, so stop node4 yourself, and stop any removed node after its removal.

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
  "client_tls": {"cert_file": "certs/node1.pem", "key_file": "certs/node1-key.pem"},
  "peers": [
    {"id": "node2", "address": "localhost:8081", "raft_address": "localhost:7081", "admin_address": "localhost:6081"}
  ]
}
```

To try TLS locally, create a CA and one certificate per node (in `bash`):

```bash
mkdir -p certs && cd certs
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 365 \
  -subj "/CN=arbiterdb-ca" -keyout ca-key.pem -out ca.pem
for node in node1 node2 node3; do
  openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
    -subj "/CN=$node" -keyout "$node-key.pem" -out "$node.csr"
  openssl x509 -req -in "$node.csr" -CA ca.pem -CAkey ca-key.pem -CAcreateserial -days 365 -out "$node.pem" \
    -extfile <(printf 'subjectAltName=IP:127.0.0.1,DNS:localhost\nextendedKeyUsage=serverAuth,clientAuth\n')
done
cd ..
```

Each certificate is used both to serve and to dial, so it carries both `serverAuth` and `clientAuth`. The same files can serve `client_tls`, and clients then pass `--ca-file certs/ca.pem`.

- `raft_address`: peers replicate here. With `tls`, this port requires TLS 1.3 and a client certificate signed by `ca_file`; every node uses its certificate both to serve and to dial. Each certificate must name the host peers dial (for example an IP SAN of 127.0.0.1). `tls` requires a separate `raft_address`, because KV clients have no certificate.
- `admin_address`: the admin service moves here. Not-leader redirects from it name the leader's admin address; KV redirects always name client addresses.
- `client_tls`: the client and admin ports serve TLS 1.3 with this certificate. Clients need no certificate of their own, only the CA: the CLI dials TLS when given `--ca-file` (default `$ARBITERDB_CA_FILE`), and a plaintext client is refused. `client_tls` also requires a separate `raft_address`, because peers do not dial the client port over TLS.
- `admin_token`: every admin RPC must carry `authorization: Bearer <token>`, or it fails with `Unauthenticated`. Admin commands in the CLI send `--token`, which defaults to `$ARBITERDB_ADMIN_TOKEN`; KV commands never send it. Without `--ca-file` the CLI refuses to send the token, since it would cross the network in plaintext; pass `--allow-plaintext-token` to send it anyway on a trusted network. A node with `admin_token` but no `client_tls` logs a warning at startup.

With split listeners, point admin commands at admin addresses (`--nodes localhost:6080,...`) and give `add-learner` the new node's Raft address. A learner added at runtime redirects clients to that Raft address until it appears with its client address in the other nodes' configs.

## Current limitations

ArbiterDB is a systems-learning project, not a production database. Current limitations include:

- a follower writes a streamed snapshot to disk, but the in-memory state machine still restores from the whole snapshot at once, so a snapshot must fit in memory (capped at 2 GiB), and an interrupted transfer starts over (no compression or resume);
- client TLS authenticates the server only; the admin token is a single shared secret with no per-user authorization;
- no quotas or multi-tenancy;
- no cross-file transactional storage layer for snapshot, log, and metadata updates.

Dynamic membership is represented by committed Raft configuration log entries. Do not manually edit the peer list to change voters.

## Roadmap

- Resumable, compressed snapshot transfers
- Per-user admin authorization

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

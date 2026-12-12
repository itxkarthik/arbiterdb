package transport

import (
	"fmt"
	"net/http"
	"strconv"

	"github.com/itxkarthik/arbiterdb/internal/raft"
)

// NewMetricsHandler serves node's metrics in Prometheus text format.
func NewMetricsHandler(node *raft.Node) http.Handler {
	return http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		if node == nil {
			http.Error(writer, "Raft node is not configured", http.StatusServiceUnavailable)
			return
		}
		metrics := node.Metrics()
		nodeLabel := strconv.Quote(metrics.NodeID)

		writeGauge(writer, "arbiterdb_raft_current_term", "Current Raft term.", nodeLabel, metrics.CurrentTerm)
		writeGauge(writer, "arbiterdb_raft_commit_index", "Highest committed Raft log index.", nodeLabel, metrics.CommitIndex)
		writeGauge(writer, "arbiterdb_raft_last_applied", "Highest state-machine applied index.", nodeLabel, metrics.LastApplied)
		writeGauge(writer, "arbiterdb_raft_last_log_index", "Highest local Raft log index including the snapshot boundary.", nodeLabel, metrics.LastLogIndex)
		writeGauge(writer, "arbiterdb_raft_last_included_index", "Highest index represented by the local snapshot.", nodeLabel, metrics.LastIncludedIndex)
		fmt.Fprintln(writer, "# HELP arbiterdb_raft_state Current Raft role represented as one-hot gauges.")
		fmt.Fprintln(writer, "# TYPE arbiterdb_raft_state gauge")
		for _, state := range []raft.State{raft.StateFollower, raft.StateCandidate, raft.StateLeader} {
			value := uint64(0)
			if metrics.State == state {
				value = 1
			}
			fmt.Fprintf(writer, "arbiterdb_raft_state{node_id=%s,state=%q} %d\n", nodeLabel, state.String(), value)
		}

		writeCounter(writer, "arbiterdb_raft_elections_started_total", "Raft elections started by this process.", nodeLabel, metrics.ElectionsStarted)
		writeCounter(writer, "arbiterdb_raft_leader_changes_total", "Times this process became leader.", nodeLabel, metrics.LeaderChanges)
		writeCounter(writer, "arbiterdb_raft_proposals_total", "Client proposals received by this Raft node.", nodeLabel, metrics.Proposals)
		writeCounter(writer, "arbiterdb_raft_proposal_failures_total", "Client proposals that did not complete successfully.", nodeLabel, metrics.ProposalFailures)
		writeCounter(writer, "arbiterdb_raft_append_entries_received_total", "AppendEntries RPCs handled by this node.", nodeLabel, metrics.AppendEntriesReceived)
		writeCounter(writer, "arbiterdb_raft_replication_rpc_failures_total", "Failed outbound AppendEntries or InstallSnapshot RPCs.", nodeLabel, metrics.ReplicationRPCFailures)
		writeCounter(writer, "arbiterdb_raft_snapshots_created_total", "Local snapshots successfully created.", nodeLabel, metrics.SnapshotsCreated)
		writeCounter(writer, "arbiterdb_raft_snapshot_failures_total", "Automatic local snapshots that failed.", nodeLabel, metrics.SnapshotFailures)
		writeCounter(writer, "arbiterdb_raft_check_quorum_step_downs_total", "Times this leader stepped down after losing contact with a quorum.", nodeLabel, metrics.CheckQuorumStepDowns)
		writeCounter(writer, "arbiterdb_raft_snapshots_installed_total", "Leader snapshots successfully installed.", nodeLabel, metrics.SnapshotsInstalled)
		writeCounter(writer, "arbiterdb_raft_snapshot_bytes_installed_total", "Snapshot payload bytes successfully installed.", nodeLabel, metrics.SnapshotBytesInstalled)
	})
}

func writeGauge(writer http.ResponseWriter, name, help, nodeLabel string, value uint64) {
	fmt.Fprintf(writer, "# HELP %s %s\n# TYPE %s gauge\n%s{node_id=%s} %d\n", name, help, name, name, nodeLabel, value)
}

func writeCounter(writer http.ResponseWriter, name, help, nodeLabel string, value uint64) {
	fmt.Fprintf(writer, "# HELP %s %s\n# TYPE %s counter\n%s{node_id=%s} %d\n", name, help, name, name, nodeLabel, value)
}

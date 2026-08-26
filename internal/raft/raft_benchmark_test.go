package raft

import (
	"context"
	"testing"
)

// BenchmarkThreeNodeReplicatedProposal measures consensus and application with
// an in-memory transport and storage. It excludes gRPC and disk latency, which
// are measured separately by the transport and durable state-machine paths.
func BenchmarkThreeNodeReplicatedProposal(b *testing.B) {
	cluster := newTestCluster(b, "node1", "node2", "node3")
	leader := cluster.Node("node1")
	leader.runElection(context.Background())
	if leader.State() != StateLeader {
		b.Fatalf("node1 failed to become leader: %s", leader.State())
	}

	command := Command{Type: CommandPut, Key: "benchmark", Value: "value"}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := leader.Propose(b.Context(), command); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()

	// Propagate the final commit index so benchmark cleanup does not leave the
	// follower apply workers waiting one entry behind the leader.
	leader.replicateToAll(context.Background())
}

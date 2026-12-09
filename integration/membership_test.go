package integration_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/itxkarthik/arbiterdb/api"
	"github.com/itxkarthik/arbiterdb/config"
	"github.com/itxkarthik/arbiterdb/internal/kv"
	"github.com/itxkarthik/arbiterdb/internal/raft"
	"github.com/itxkarthik/arbiterdb/internal/snapshot"
	"github.com/itxkarthik/arbiterdb/internal/statemachine"
	"github.com/itxkarthik/arbiterdb/internal/transport"
	"github.com/itxkarthik/arbiterdb/internal/wal"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

func membersAt(t *testing.T, address string) (*api.ListMembersResponse, error) {
	t.Helper()
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	return api.NewAdminServiceClient(conn).ListMembers(ctx, &api.ListMembersRequest{})
}

func waitForLearner(t *testing.T, client *transport.ClusterClient, id string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	result, err := client.WaitLearner(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if result.GetId() != id || result.GetTerm() == 0 || result.GetTargetIndex() == 0 || result.GetMatchIndex() < result.GetTargetIndex() {
		t.Fatalf("invalid learner catch-up response: %+v", result)
	}
}

func TestRealClusterPromotesLearnerAndRestoresVotersFromSnapshot(t *testing.T) {
	cluster := newProcessClusterWithRoles(t, 2, map[string]string{"node3": "learner"})
	cluster.startAll()
	leader := cluster.waitForLeader("")
	cluster.put("before-promotion", "survives-snapshot")
	cluster.put("snapshot-boundary", "includes-data")

	client, err := transport.NewClusterClient(cluster.addressList())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := client.PromoteLearner(ctx, "node3"); err != nil {
		t.Fatal(err)
	}

	for _, id := range []string{"node1", "node2", "node3"} {
		deadline := time.Now().Add(8 * time.Second)
		var last string
		ready := false
		for time.Now().Before(deadline) {
			members, err := membersAt(t, cluster.addresses[id])
			if err == nil {
				last = fmt.Sprintf("self_role=%s members=%v", members.GetSelfRole(), members.GetMembers())
				if id == "node3" {
					ready = members.GetSelfRole() == "voter"
				} else {
					for _, member := range members.GetMembers() {
						if member.GetId() == "node3" && member.GetRole() == "voter" {
							ready = true
							break
						}
					}
				}
			}
			if ready {
				break
			}
			time.Sleep(25 * time.Millisecond)
		}
		if !ready {
			t.Fatalf("%s did not report node3 as a voter: %s", id, last)
		}
	}

	// The leader's term no-op shifts the final configuration past the last
	// snapshot boundary; one more write lets the next snapshot cover it.
	cluster.put("after-promotion", "covers-final-configuration")

	var leaderSnapshot snapshot.Snapshot
	eventually(t, 8*time.Second, func() bool {
		store, err := snapshot.NewFileStore(filepath.Join(cluster.root, "data", leader, "snapshot"))
		if err != nil {
			return false
		}
		leaderSnapshot, err = store.Load()
		if err != nil || len(leaderSnapshot.VoterConfiguration) == 0 {
			return false
		}
		var configuration raft.VoterConfiguration
		if err := json.Unmarshal(leaderSnapshot.VoterConfiguration, &configuration); err != nil {
			return false
		}
		return leaderSnapshot.Metadata.LastIncludedIndex >= configuration.Index &&
			!configuration.Joint && configurationContainsForTest(configuration.OldVoters, "node3")
	})

	cluster.stop("node3")
	if err := os.RemoveAll(filepath.Join(cluster.root, "data", "node3")); err != nil {
		t.Fatal(err)
	}
	cluster.put("after-snapshot", "replicated-tail")
	cluster.start("node3")
	cluster.waitApplied("node3", leaderSnapshot.Metadata.LastIncludedIndex+1)
	members, err := membersAt(t, cluster.addresses["node3"])
	if err != nil {
		t.Fatal(err)
	}
	if members.GetSelfRole() != "voter" {
		t.Fatalf("snapshot-recovered node role = %s, want voter", members.GetSelfRole())
	}
	if got := cluster.get("before-promotion"); got != "survives-snapshot" {
		t.Fatalf("pre-snapshot value = %q", got)
	}
	if got := cluster.get("after-snapshot"); got != "replicated-tail" {
		t.Fatalf("post-snapshot value = %q", got)
	}
}

func configurationContainsForTest(voters []string, id string) bool {
	for _, voter := range voters {
		if voter == id {
			return true
		}
	}
	return false
}

func TestRealClusterDynamicallyAddsLearnerAndRetainsItAfterFailover(t *testing.T) {
	cluster := newProcessCluster(t, 2)
	cluster.startAll()
	leader := cluster.waitForLeader("")
	cluster.put("before-join", "preserved")
	cluster.put("snapshot-prefix", "preserved")

	address := freeAddress(t)
	peers := make([]config.Peer, 0, 3)
	for _, id := range []string{"node1", "node2", "node3"} {
		peers = append(peers, config.Peer{ID: id, Address: cluster.addresses[id]})
	}
	cfg := config.NodeConfig{NodeID: "node4", Role: "learner", Address: address, Peers: peers, DataDir: filepath.Join(cluster.root, "data", "node4")}
	data, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(cluster.root, "node4.json")
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	cluster.configs["node4"] = path
	cluster.addresses["node4"] = address

	// Start on a follower to exercise the admin leader-redirect path.
	addresses := cluster.addressList()
	for _, id := range []string{"node1", "node2", "node3"} {
		if id != leader {
			addresses = append([]string{cluster.addresses[id]}, addresses...)
			break
		}
	}
	client, err := transport.NewClusterClient(addresses)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	if err := client.AddLearner(ctx, "node4", address); err != nil {
		t.Fatal(err)
	}
	// A retry is idempotent, including after a caller lost the first response.
	if err := client.AddLearner(ctx, "node4", address); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"node1", "node2", "node3"} {
		eventually(t, 8*time.Second, func() bool {
			members, err := membersAt(t, cluster.addresses[id])
			if err != nil {
				return false
			}
			for _, member := range members.GetMembers() {
				if member.GetId() == "node4" && member.GetRole() == "learner" {
					return true
				}
			}
			return false
		})
	}
	cluster.put("snapshot-with-member", "preserved")
	// Compact the learner-registration command before the learner even starts.
	eventually(t, 8*time.Second, func() bool {
		store, err := snapshot.NewFileStore(filepath.Join(cluster.root, "data", leader, "snapshot"))
		if err != nil {
			return false
		}
		saved, err := store.Load()
		return err == nil && saved.Metadata.LastIncludedIndex >= 4 && len(saved.LearnerRecords) > 0
	})
	waitCtx, stopWait := context.WithTimeout(context.Background(), 150*time.Millisecond)
	_, waitErr := client.WaitLearner(waitCtx, "node4")
	stopWait()
	if status.Code(waitErr) != codes.DeadlineExceeded && waitErr != context.DeadlineExceeded {
		t.Fatalf("offline learner wait = %v, want deadline exceeded", waitErr)
	}
	cluster.start("node4")
	waitForLearner(t, client, "node4")
	cluster.waitApplied("node4", 4)
	eventually(t, 4*time.Second, func() bool {
		members, err := membersAt(t, cluster.addresses[leader])
		if err != nil || !members.GetIsLeader() {
			return false
		}
		for _, member := range members.GetMembers() {
			if member.GetId() == "node4" {
				return member.GetProgressKnown() && member.GetReady() && member.GetReplicationLag() == 0 && member.GetMatchIndex() >= members.GetCommitIndex()
			}
		}
		return false
	})
	installed, err := snapshot.NewFileStore(filepath.Join(cfg.DataDir, "snapshot"))
	if err != nil {
		t.Fatal(err)
	}
	saved, err := installed.Load()
	if err != nil || saved.Metadata.LastIncludedIndex < 4 {
		t.Fatalf("learner did not install snapshot: %+v error=%v", saved, err)
	}

	cluster.kill(leader)
	_ = cluster.waitForLeader(leader)
	cluster.put("after-join-failover", "preserved")
	// A wait interrupted by transport failure is not silently retried. Refresh
	// this client's old leader cache before beginning a new fixed-target wait.
	refreshCtx, stopRefresh := context.WithTimeout(context.Background(), 3*time.Second)
	_, _, refreshErr := client.Get(refreshCtx, "after-join-failover")
	stopRefresh()
	if refreshErr != nil {
		t.Fatal(refreshErr)
	}
	waitForLearner(t, client, "node4")
	cluster.waitApplied("node4", 5)
	cluster.stop("node4")
	cluster.start("node4")
	waitForLearner(t, client, "node4")
	cluster.waitApplied("node4", 5)
	members, err := membersAt(t, address)
	if err != nil {
		t.Fatal(err)
	}
	if members.GetSelfRole() != "learner" {
		t.Fatalf("restarted role = %s", members.GetSelfRole())
	}
	// Verify local recovered state, not a GET redirected to a different node.
	cluster.stop("node4")
	machineStore, err := snapshot.NewFileStore(filepath.Join(cfg.DataDir, "snapshot"))
	if err != nil {
		t.Fatal(err)
	}
	recovered, err := machineStore.Load()
	if err != nil || len(recovered.LearnerRecords) == 0 {
		t.Fatalf("snapshot lost learner records: %v", err)
	}
	store := kv.NewStore()
	machine := statemachine.NewKVStateMachine(store, wal.NewWAL(filepath.Join(cfg.DataDir, "wal.log")))
	if err := machine.RestoreSnapshot(recovered.Data); err != nil {
		t.Fatal(err)
	}
	if err := machine.RecoverAfter(recovered.Metadata.LastIncludedIndex); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"before-join", "snapshot-prefix", "snapshot-with-member", "after-join-failover"} {
		if value, ok := store.Get(key); !ok || value != "preserved" {
			t.Fatalf("learner recovered %s=%q, exists=%t", key, value, ok)
		}
	}
}

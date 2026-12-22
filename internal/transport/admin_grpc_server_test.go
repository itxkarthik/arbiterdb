package transport

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/itxkarthik/arbiterdb/api"
	"github.com/itxkarthik/arbiterdb/internal/raft"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestAdminAddLearnerValidationAndLeaderRequirement(t *testing.T) {
	server := NewAdminGRPCServer(newTestRaftNode(t, "node1", nil))
	for _, request := range []*api.AddLearnerRequest{nil, {}, {Id: "node4", Address: "missing-port"}} {
		_, err := server.AddLearner(t.Context(), request)
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("request %+v: %v", request, err)
		}
	}
	_, err := server.AddLearner(t.Context(), &api.AddLearnerRequest{Id: "node4", Address: "localhost:8004"})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("follower accepted admin request: %v", err)
	}
	_, err = NewAdminGRPCServer(nil).ListMembers(t.Context(), &api.ListMembersRequest{})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("missing node: %v", err)
	}
}

func TestAdminPromoteLearnerValidation(t *testing.T) {
	server := NewAdminGRPCServer(newTestRaftNode(t, "node1", nil))
	for _, request := range []*api.PromoteLearnerRequest{nil, {}, {Id: " "}} {
		_, err := server.PromoteLearner(t.Context(), request)
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("request=%v error=%v", request, err)
		}
	}
	if _, err := NewAdminGRPCServer(nil).PromoteLearner(t.Context(), &api.PromoteLearnerRequest{Id: "node4"}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("missing node: %v", err)
	}
	if _, err := server.PromoteLearner(t.Context(), &api.PromoteLearnerRequest{Id: "node4"}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("follower promotion: %v", err)
	}
}

func TestAdminAddLearnerAndListMembers(t *testing.T) {
	node, applyCh, appliedCh := newTestRaftNodeChannels(t, "node1", nil, nil)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go node.Run(ctx)
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case msg := <-applyCh:
				select {
				case appliedCh <- raft.AppliedMsg{Index: msg.Index, Term: msg.Term}:
				case <-ctx.Done():
					return
				}
			}
		}
	}()
	deadline := time.Now().Add(3 * time.Second)
	for node.State() != raft.StateLeader && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if node.State() != raft.StateLeader {
		t.Fatal("single node did not elect leader")
	}
	server := NewAdminGRPCServer(node)
	for _, request := range []*api.AddLearnerRequest{
		{Id: "bad id", Address: "localhost:8004"},
		{Id: "node4", Address: "localhost:99999"},
	} {
		_, err := server.AddLearner(ctx, request)
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("invalid learner mapped to %v", err)
		}
	}
	response, err := server.AddLearner(ctx, &api.AddLearnerRequest{Id: "node4", Address: "localhost:8004"})
	if err != nil || !response.GetSuccess() {
		t.Fatalf("add learner: %v, %v", response, err)
	}
	members, err := server.ListMembers(ctx, &api.ListMembersRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if members.GetSelfId() != "node1" || len(members.GetMembers()) != 1 || members.GetMembers()[0].GetRole() != "learner" {
		t.Fatalf("members=%+v", members)
	}
	_, err = server.AddLearner(ctx, &api.AddLearnerRequest{Id: "node4", Address: "localhost:8005"})
	if status.Code(err) != codes.AlreadyExists {
		t.Fatalf("conflict mapped to %v", err)
	}
}

func TestRaftCodecPreservesConfigurationCommands(t *testing.T) {
	for _, commandType := range []raft.CommandType{raft.CommandBeginJointConfiguration, raft.CommandFinalizeConfiguration} {
		original := raft.LogEntry{Index: 7, Term: 2, Command: raft.Command{Type: commandType, Value: `{"old_voters":["node1","node2"],"new_voters":["node1","node2","node3"],"joint":true}`}}
		if commandType == raft.CommandFinalizeConfiguration {
			original.Command.Value = `{"old_voters":["node1","node2","node3"]}`
		}
		decoded, err := protoLogEntryToRaft(raftLogEntryToProto(original))
		if err != nil || decoded != original {
			t.Fatalf("configuration codec command=%s decoded=%+v error=%v", commandType, decoded, err)
		}
	}
}

func TestRaftCodecPreservesLearnerCommandAndRequestID(t *testing.T) {
	original := raft.LogEntry{Index: 7, Term: 2, Command: raft.Command{Type: raft.CommandAddLearner, Key: "node4", Value: "localhost:8004", RequestID: "stable-id"}}
	decoded, err := protoLogEntryToRaft(raftLogEntryToProto(original))
	if err != nil || decoded != original {
		t.Fatalf("round trip %+v: %v", decoded, err)
	}
}

// A node that loses leadership during CHANGE-VOTERS answers not-leader, so the
// client retries on the new leader instead of stopping with Aborted (#42).
func TestChangeVotersLeadershipLossRedirects(t *testing.T) {
	server := NewAdminGRPCServer(newTestRaftNode(t, "node1", []string{"node2", "node3"}))
	err := server.changeVotersStatus(t.Context(), fmt.Errorf("wait for node4: %w", raft.ErrLeadershipLost))
	if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "not the leader") {
		t.Fatalf("leadership lost on a follower: %v, want a not-leader FailedPrecondition", err)
	}
	if err := server.changeVotersStatus(t.Context(), raft.ErrConfigurationInProgress); status.Code(err) != codes.Aborted {
		t.Fatalf("another change in progress: %v, want Aborted", err)
	}
}

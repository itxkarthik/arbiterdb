package raft

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"
)

type promotionTransport struct{ delayLearner bool }

func (*promotionTransport) RequestVote(_ context.Context, peer string, request RequestVoteRequest) (RequestVoteResponse, error) {
	return RequestVoteResponse{Term: request.Term, VoteGranted: true}, nil
}

func (tr *promotionTransport) AppendEntries(ctx context.Context, peer string, request AppendEntriesRequest) (AppendEntriesResponse, error) {
	if tr.delayLearner && peer == "learner" {
		<-ctx.Done()
		return AppendEntriesResponse{}, ctx.Err()
	}
	return AppendEntriesResponse{Term: request.Term, Success: true}, nil
}

func (*promotionTransport) InstallSnapshot(_ context.Context, _ string, request InstallSnapshotRequest) (InstallSnapshotResponse, error) {
	return InstallSnapshotResponse{Term: request.Term}, nil
}

func newPromotionLeader(t *testing.T, tr RaftTransport, learnerRole MemberRole) *Node {
	t.Helper()
	node, err := NewNodeWithRaftTransportMembership("a", MemberVoter, []Peer{
		{ID: "b", Address: "b", Role: MemberVoter},
		{ID: "c", Address: "c", Role: MemberVoter},
		{ID: "learner", Address: "learner", Role: learnerRole},
	}, &memoryStorage{}, tr, make(chan ApplyMsg, 16), make(chan AppliedMsg, 16))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := node.startElection(); err != nil {
		t.Fatal(err)
	}
	if err := node.becomeLeader(); err != nil {
		t.Fatal(err)
	}
	return node
}

func TestPromoteLearnerUsesJointConsensusAndIsIdempotent(t *testing.T) {
	transport := &promotionTransport{}
	node := newPromotionLeader(t, transport, MemberLearner)
	startTestApplication(t, node, noopStateMachine{})
	node.mu.Lock()
	node.replicationAckTerm["learner"] = node.currentTerm
	node.mu.Unlock()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if err := node.PromoteLearner(ctx, "learner"); err != nil {
		t.Fatal(err)
	}
	membership := node.Membership()
	if membership.Configuration.Joint || !sameVoterSet(membership.Configuration.OldVoters, []string{"a", "b", "c", "learner"}) {
		t.Fatalf("final configuration = %+v", membership.Configuration)
	}
	if node.Membership().Peers[2].Role != MemberVoter || node.Membership().SelfRole != MemberVoter {
		t.Fatalf("roles after promotion = %+v", node.Membership())
	}
	lastIndex := node.LastLogIndex()
	if err := node.PromoteLearner(ctx, "learner"); err != nil {
		t.Fatal(err)
	}
	if node.LastLogIndex() != lastIndex {
		t.Fatal("retry of completed promotion appended entries")
	}
}

func TestPromoteLearnerResumesCommittedJointTransition(t *testing.T) {
	transport := &promotionTransport{}
	node := newPromotionLeader(t, transport, MemberLearner)
	jointCommand, err := configurationCommand(CommandBeginJointConfiguration, VoterConfiguration{
		OldVoters: []string{"a", "b", "c"},
		NewVoters: []string{"a", "b", "c", "learner"},
		Joint:     true,
	})
	if err != nil {
		t.Fatal(err)
	}
	jointEntry, err := node.appendEntry(jointCommand)
	if err != nil {
		t.Fatal(err)
	}
	node.mu.Lock()
	if err := node.applyVoterConfigurationLocked(jointEntry); err != nil {
		node.mu.Unlock()
		t.Fatal(err)
	}
	node.replicationAckTerm["learner"] = node.currentTerm
	node.matchIndex["learner"] = jointEntry.Index
	node.mu.Unlock()
	startTestApplication(t, node, noopStateMachine{})
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if err := node.PromoteLearner(ctx, "learner"); err != nil {
		t.Fatal(err)
	}
	membership := node.Membership()
	if membership.Configuration.Joint || !sameVoterSet(membership.Configuration.OldVoters, []string{"a", "b", "c", "learner"}) {
		t.Fatalf("resumed configuration = %+v", membership.Configuration)
	}
}

func TestPromoteLearnerRequiresCatchUpAndValidMember(t *testing.T) {
	node := newPromotionLeader(t, &promotionTransport{delayLearner: true}, MemberLearner)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
	defer cancel()
	if err := node.PromoteLearner(ctx, "learner"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("unready promotion error = %v", err)
	}
	if node.LastLogIndex() != 0 {
		t.Fatal("promotion began before learner was caught up")
	}
	for _, test := range []struct {
		id   string
		want error
	}{
		{"missing", ErrMemberNotFound}, {"bad id", ErrInvalidMember},
	} {
		if err := node.PromoteLearner(t.Context(), test.id); !errors.Is(err, test.want) {
			t.Fatalf("promotion id=%q error=%v want=%v", test.id, err, test.want)
		}
	}
	if err := node.PromoteLearner(t.Context(), "b"); err != nil {
		t.Fatalf("already-voter promotion should be idempotent: %v", err)
	}
	if err := newTestNode(t, "follower", nil).PromoteLearner(t.Context(), "learner"); !errors.Is(err, ErrNotLeader) {
		t.Fatalf("follower promotion = %v", err)
	}
}

func TestPromoteLearnerRejectsDifferentConcurrentJointTransition(t *testing.T) {
	node := newPromotionLeader(t, &promotionTransport{}, MemberLearner)
	jointCommand, err := configurationCommand(CommandBeginJointConfiguration, VoterConfiguration{
		OldVoters: []string{"a", "b", "c"}, NewVoters: []string{"a", "b", "c", "learner"}, Joint: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := node.appendEntry(jointCommand); err != nil {
		t.Fatal(err)
	}
	if err := node.PromoteLearner(t.Context(), "other"); !errors.Is(err, ErrConfigurationInProgress) {
		t.Fatalf("other promotion = %v", err)
	}
}

// With 17 voters a copied slice has spare capacity, so appending the learner
// used to share the backing array and the sort reordered OldVoters (#17).
func TestPromoteLearnerKeepsOldVotersWithSpareCapacity(t *testing.T) {
	var peers []Peer
	committed := []string{"n00"}
	for i := 1; i < 17; i++ {
		id := fmt.Sprintf("n%02d", i)
		peers = append(peers, Peer{ID: id, Address: id, Role: MemberVoter})
		committed = append(committed, id)
	}
	peers = append(peers, Peer{ID: "a00", Address: "a00", Role: MemberLearner}) // sorts first
	node, err := NewNodeWithRaftTransportMembership("n00", MemberVoter, peers, &memoryStorage{}, &promotionTransport{}, make(chan ApplyMsg, 16), make(chan AppliedMsg, 16))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := node.startElection(); err != nil {
		t.Fatal(err)
	}
	if err := node.becomeLeader(); err != nil {
		t.Fatal(err)
	}
	startTestApplication(t, node, noopStateMachine{})
	node.mu.Lock()
	node.replicationAckTerm["a00"] = node.currentTerm
	node.mu.Unlock()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if err := node.PromoteLearner(ctx, "a00"); err != nil {
		t.Fatal(err)
	}
	for _, entry := range node.LogEntries() {
		if entry.Command.Type != CommandBeginJointConfiguration {
			continue
		}
		config, err := decodeConfigurationCommand(entry.Command)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(config.OldVoters, committed) {
			t.Fatalf("joint OldVoters = %v, want %v", config.OldVoters, committed)
		}
		return
	}
	t.Fatal("no joint configuration entry was proposed")
}

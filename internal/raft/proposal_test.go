package raft

import (
	"context"
	"testing"
	"time"
	"errors"
	"sync"
	"fmt"
)

func TestProposalWaitsForDelayedMajority(
	t *testing.T,
) {
	node := newTestNode(t, 
		"node1",
		[]string{"node2", "node3"},
	)

	attachTestStateMachine(t, node)

	requestStarted := make(chan struct{})
	releaseResponse := make(chan struct{})

	node.appendEntriesTransport =
		appendEntriesTransportFunc(
			func(
				ctx context.Context,
				peer string,
				request AppendEntriesRequest,
			) (AppendEntriesResponse, error) {
				if peer == "node3" {
					<-ctx.Done()
					return AppendEntriesResponse{}, ctx.Err()
				}

				select {
				case <-requestStarted:
				default:
					close(requestStarted)
				}

				select {
				case <-releaseResponse:
					return AppendEntriesResponse{
						Term:    request.Term,
						Success: true,
					}, nil

				case <-ctx.Done():
					return AppendEntriesResponse{},
						ctx.Err()
				}
			},
		)

	if _, err := node.startElection(); err != nil {
		t.Fatal(err)
	}

	if err := node.becomeLeader(); err != nil {
		t.Fatal(err)
	}

	result := make(chan error, 1)

	go func() {
		_, err := node.Propose(
			context.Background(),
			Command{
				Type:  CommandPut,
				Key:   "x",
				Value: "10",
			},
		)

		result <- err
	}()

	<-requestStarted

	select {
	case err := <-result:
		t.Fatalf(
			"proposal returned before majority response: %v",
			err,
		)

	case <-time.After(20 * time.Millisecond):
	}

	close(releaseResponse)

	select {
	case err := <-result:
		if err != nil {
			t.Fatalf(
				"expected successful proposal, got %v",
				err,
			)
		}

	case <-time.After(time.Second):
		t.Fatal("proposal did not finish")
	}

	if node.CommitIndex() != 1 {
		t.Fatalf(
			"expected commit index 1, got %d",
			node.CommitIndex(),
		)
	}

	if node.LastApplied() != 1 {
		t.Fatalf(
			"expected lastApplied 1, got %d",
			node.LastApplied(),
		)
	}
}

type blockingStateMachine struct {
	started chan struct{}
	release chan struct{}
}

func (s *blockingStateMachine) Apply(
	command Command,
) error {
	select {
	case <-s.started:
	default:
		close(s.started)
	}

	<-s.release

	return nil
}

func TestProposalWaitsUntilEntryIsApplied(
	t *testing.T,
) {
	machine := &blockingStateMachine{
		started: make(chan struct{}),
		release: make(chan struct{}),
	}

	node := newTestNode(t, "node1", nil)

	if err := node.SetStateMachine(machine); err != nil {
		t.Fatal(err)
	}

	if _, err := node.startElection(); err != nil {
		t.Fatal(err)
	}

	if err := node.becomeLeader(); err != nil {
		t.Fatal(err)
	}

	result := make(chan error, 1)

	go func() {
		_, err := node.Propose(
			context.Background(),
			Command{
				Type:  CommandPut,
				Key:   "x",
				Value: "10",
			},
		)

		result <- err
	}()

	<-machine.started

	if node.CommitIndex() != 1 {
		t.Fatalf(
			"expected committed entry, got commit index %d",
			node.CommitIndex(),
		)
	}

	if node.LastApplied() != 0 {
		t.Fatalf(
			"expected entry not yet applied, got %d",
			node.LastApplied(),
		)
	}

	select {
	case err := <-result:
		t.Fatalf(
			"proposal returned before application: %v",
			err,
		)

	case <-time.After(20 * time.Millisecond):
	}

	close(machine.release)

	select {
	case err := <-result:
		if err != nil {
			t.Fatal(err)
		}

	case <-time.After(time.Second):
		t.Fatal("proposal did not finish after application")
	}
}

func TestProposalReturnsWhenLeadershipIsLost(
	t *testing.T,
) {
	node := newTestNode(t, 
		"node1",
		[]string{"node2"},
	)

	attachTestStateMachine(t, node)

	requestStarted := make(chan struct{})
	releaseResponse := make(chan struct{})

	node.appendEntriesTransport =
		appendEntriesTransportFunc(
			func(
				ctx context.Context,
				peer string,
				request AppendEntriesRequest,
			) (AppendEntriesResponse, error) {
				close(requestStarted)

				select {
				case <-releaseResponse:
					return AppendEntriesResponse{
						Term:    request.Term + 1,
						Success: false,
					}, nil

				case <-ctx.Done():
					return AppendEntriesResponse{},
						ctx.Err()
				}
			},
		)

	if _, err := node.startElection(); err != nil {
		t.Fatal(err)
	}

	if err := node.becomeLeader(); err != nil {
		t.Fatal(err)
	}

	result := make(chan error, 1)

	go func() {
		_, err := node.Propose(
			context.Background(),
			Command{
				Type:  CommandPut,
				Key:   "x",
				Value: "10",
			},
		)

		result <- err
	}()

	<-requestStarted
	close(releaseResponse)

	select {
	case err := <-result:
		if !errors.Is(err, ErrNotLeader) {
			t.Fatalf(
				"expected ErrNotLeader, got %v",
				err,
			)
		}

	case <-time.After(time.Second):
		t.Fatal(
			"proposal remained blocked after leadership loss",
		)
	}

	if node.State() != StateFollower {
		t.Fatalf(
			"expected follower state, got %s",
			node.State(),
		)
	}

	if node.CurrentTerm() != 2 {
		t.Fatalf(
			"expected term 2, got %d",
			node.CurrentTerm(),
		)
	}
}

func TestConcurrentProposalsApplyInLogOrder(
	t *testing.T,
) {
	machine := &recordingStateMachine{}
	node := newTestNode(t, "node1", nil)

	if err := node.SetStateMachine(machine); err != nil {
		t.Fatal(err)
	}

	if _, err := node.startElection(); err != nil {
		t.Fatal(err)
	}

	if err := node.becomeLeader(); err != nil {
		t.Fatal(err)
	}

	const proposalCount = 20

	var waitGroup sync.WaitGroup

	entries := make(
		[]LogEntry,
		proposalCount,
	)

	errorsByProposal := make(
		[]error,
		proposalCount,
	)

	for i := 0; i < proposalCount; i++ {
		i := i

		waitGroup.Go(func() {
			entry, err := node.Propose(
				context.Background(),
				Command{
					Type:  CommandPut,
					Key:   fmt.Sprintf("key-%d", i),
					Value: fmt.Sprintf("value-%d", i),
				},
			)

			entries[i] = entry
			errorsByProposal[i] = err
		})
	}

	waitGroup.Wait()

	for i, err := range errorsByProposal {
		if err != nil {
			t.Fatalf(
				"proposal %d failed: %v",
				i,
				err,
			)
		}
	}

	if node.CommitIndex() != proposalCount {
		t.Fatalf(
			"expected commit index %d, got %d",
			proposalCount,
			node.CommitIndex(),
		)
	}

	if node.LastApplied() != proposalCount {
		t.Fatalf(
			"expected lastApplied %d, got %d",
			proposalCount,
			node.LastApplied(),
		)
	}

	logEntries := node.LogEntries()

	if len(logEntries) != proposalCount {
		t.Fatalf(
			"expected %d log entries, got %d",
			proposalCount,
			len(logEntries),
		)
	}

	if len(machine.commands) != proposalCount {
		t.Fatalf(
			"expected %d applied commands, got %d",
			proposalCount,
			len(machine.commands),
		)
	}

	for i := range logEntries {
		if machine.commands[i] != logEntries[i].Command {
			t.Fatalf(
				"applied command %d does not match log",
				i,
			)
		}
	}
}
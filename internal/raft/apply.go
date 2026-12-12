package raft

import (
	"context"
	"errors"
	"fmt"
)

// ErrApplyChannelUnavailable is returned when the node has no apply channels.
var ErrApplyChannelUnavailable = errors.New("raft apply channels are not configured")

// runApplyLoop delivers committed entries in log order and advances lastApplied
// only after the application acknowledges durable application. It returns nil
// when ctx is cancelled and a non-nil error when the node can no longer apply
// safely; Run then stops the node (fail-stop).
func (n *Node) runApplyLoop(ctx context.Context) error {
	for {
		n.mu.RLock()
		if n.lastApplied >= n.commitIndex {
			progressCh := n.progressCh
			n.mu.RUnlock()

			select {
			case <-ctx.Done():
				return nil
			case <-progressCh:
				continue
			}
		}

		nextIndex := n.lastApplied + 1
		entry, ok := n.entryAtIndexLocked(nextIndex)
		n.mu.RUnlock()
		if !ok {
			return n.recordApplyError(fmt.Errorf("committed log entry %d does not exist", nextIndex))
		}

		msg := ApplyMsg(entry)
		select {
		case <-ctx.Done():
			return nil
		case n.applyCh <- msg:
		}

		var applied AppliedMsg
		select {
		case <-ctx.Done():
			return nil
		case ack, ok := <-n.appliedCh:
			if !ok {
				return n.recordApplyError(errors.New("raft applied channel was closed"))
			}
			applied = ack
		}

		if applied.Index != entry.Index || applied.Term != entry.Term {
			return n.recordApplyError(fmt.Errorf(
				"unexpected apply acknowledgement: got index %d term %d, want index %d term %d",
				applied.Index, applied.Term, entry.Index, entry.Term,
			))
		}
		if applied.Err != nil {
			return n.recordApplyError(fmt.Errorf("apply committed entry %d: %w", entry.Index, applied.Err))
		}

		n.mu.Lock()
		if entry.Index <= n.lastApplied {
			// A snapshot install advanced lastApplied while this entry was in
			// flight; the state machine ignored it by index.
			n.mu.Unlock()
			continue
		}
		if n.lastApplied+1 != entry.Index {
			err := fmt.Errorf("invalid apply order: last applied %d, entry index %d", n.lastApplied, entry.Index)
			n.mu.Unlock()
			return n.recordApplyError(err)
		}
		var applyErr error
		raftSideEffects := true
		switch entry.Command.Type {
		case CommandAddLearner:
			record := LearnerRecord{Index: entry.Index, Peer: Peer{ID: entry.Command.Key, Address: entry.Command.Value, Role: MemberLearner}}
			applyErr = n.applyLearnerLocked(record)
		case CommandBeginJointConfiguration, CommandFinalizeConfiguration:
			applyErr = n.applyVoterConfigurationLocked(entry)
		case CommandRemoveMember:
			applyErr = n.applyRemoveMemberLocked(entry.Command.Key, entry.Index)
		default:
			raftSideEffects = false
		}
		// Persist lastApplied only past entries with Raft-side effects. Plain
		// writes are replayed after a restart and skipped by the state machine,
		// which records its own applied index; persisting them cost two fsyncs
		// and a state-file rewrite per write. Snapshots also advance it.
		if progressStorage, ok := n.storage.(appliedIndexStorage); ok && applyErr == nil && raftSideEffects {
			if err := progressStorage.SaveAppliedIndex(entry.Index); err != nil {
				applyErr = fmt.Errorf("persist applied index %d: %w", entry.Index, err)
			}
		}
		if applyErr != nil {
			n.applyErr = applyErr
			n.notifyProgressLocked()
			n.mu.Unlock()
			return applyErr
		}
		n.lastApplied = entry.Index
		n.applyErr = nil
		snapshotIndex := n.lastApplied
		shouldSnapshot := n.snapshotThreshold > 0 && snapshotIndex-n.lastIncludedIndex >= n.snapshotThreshold && snapshotIndex >= n.snapshotRetryIndex
		n.notifyProgressLocked()
		n.mu.Unlock()

		if shouldSnapshot {
			// Pause delivery of later entries until the state-machine worker has
			// exported this exact applied prefix.
			if err := n.CreateSnapshotFromStateMachine(snapshotIndex); err != nil {
				if ctx.Err() != nil {
					return nil
				}
				n.mu.Lock()
				n.metrics.snapshotFailures.Add(1)
				n.snapshotRetryIndex = snapshotIndex + max(n.snapshotThreshold/4, 1)
				n.logEventLocked("snapshot_failed", "index", snapshotIndex, "retry_at", n.snapshotRetryIndex, "error", err)
				n.mu.Unlock()
			}
		}
	}
}

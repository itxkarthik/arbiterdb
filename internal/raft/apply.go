package raft

import (
	"context"
	"errors"
	"fmt"
)

var ErrApplyChannelUnavailable = errors.New("raft apply channels are not configured")

// runApplyLoop delivers committed entries in log order and advances lastApplied
// only after the application acknowledges durable application.
func (n *Node) runApplyLoop(ctx context.Context) {
	for {
		n.mu.RLock()
		if n.lastApplied >= n.commitIndex {
			progressCh := n.progressCh
			n.mu.RUnlock()

			select {
			case <-ctx.Done():
				return
			case <-progressCh:
				continue
			}
		}

		nextIndex := n.lastApplied + 1
		entry, ok := n.entryAtIndexLocked(nextIndex)
		n.mu.RUnlock()
		if !ok {
			n.recordApplyError(fmt.Errorf("committed log entry %d does not exist", nextIndex))
			return
		}

		msg := ApplyMsg(entry)
		select {
		case <-ctx.Done():
			return
		case n.applyCh <- msg:
		}

		var applied AppliedMsg
		select {
		case <-ctx.Done():
			return
		case ack, ok := <-n.appliedCh:
			if !ok {
				n.recordApplyError(errors.New("raft applied channel was closed"))
				return
			}
			applied = ack
		}

		if applied.Index != entry.Index || applied.Term != entry.Term {
			n.recordApplyError(fmt.Errorf(
				"unexpected apply acknowledgement: got index %d term %d, want index %d term %d",
				applied.Index, applied.Term, entry.Index, entry.Term,
			))
			return
		}
		if applied.Err != nil {
			n.recordApplyError(fmt.Errorf("apply committed entry %d: %w", entry.Index, applied.Err))
			return
		}

		n.mu.Lock()
		if n.lastApplied+1 != entry.Index {
			n.mu.Unlock()
			n.recordApplyError(fmt.Errorf("invalid apply order: last applied %d, entry index %d", n.lastApplied, entry.Index))
			return
		}
		switch entry.Command.Type {
		case CommandAddLearner:
			record := LearnerRecord{Index: entry.Index, Peer: Peer{ID: entry.Command.Key, Address: entry.Command.Value, Role: MemberLearner}}
			if err := n.applyLearnerLocked(record); err != nil {
				n.applyErr = err
				n.notifyProgressLocked()
				n.mu.Unlock()
				return
			}
		case CommandBeginJointConfiguration, CommandFinalizeConfiguration:
			if err := n.applyVoterConfigurationLocked(entry); err != nil {
				n.applyErr = err
				n.notifyProgressLocked()
				n.mu.Unlock()
				return
			}
		}
		if progressStorage, ok := n.storage.(appliedIndexStorage); ok {
			if err := progressStorage.SaveAppliedIndex(entry.Index); err != nil {
				n.applyErr = fmt.Errorf("persist applied index %d: %w", entry.Index, err)
				n.notifyProgressLocked()
				n.mu.Unlock()
				return
			}
		}
		n.lastApplied = entry.Index
		n.applyErr = nil
		if n.snapshotThreshold > 0 && n.lastApplied-n.lastIncludedIndex >= n.snapshotThreshold {
			select {
			case n.snapshotTriggerCh <- n.lastApplied:
			default:
			}
		}
		n.notifyProgressLocked()
		n.mu.Unlock()
	}
}

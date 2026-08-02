package raft

import (
	"errors"
	"fmt"
)

var ErrStateMachineUnavailable = errors.New("Raft state machine is not configured")

type StateMachine interface {
	Apply(command Command) error
}

func (n *Node) SetStateMachine(stateMachine StateMachine) error {
	if stateMachine == nil {
		return ErrStateMachineUnavailable
	}
	n.mu.Lock()
	defer n.mu.Unlock()

	n.stateMachine = stateMachine
	return nil
}

func (n *Node) LastApplyError() error {
	n.mu.RLock()
	defer n.mu.RUnlock()

	return n.applyErr
}

func (n *Node) applyCommittedEntries() error {
	n.applyMu.Lock()
	defer n.applyMu.Unlock()

	for {
		n.mu.Lock()
		if n.lastApplied >= n.commitIndex {
			n.applyErr = nil
			n.mu.Unlock()
			return nil
		}
		nextIndex := n.lastApplied + 1

		entry, exists := n.entryAtIndexLocked(nextIndex)
		stateMachine := n.stateMachine

		n.mu.Unlock()
		if !exists {
			err := fmt.Errorf("committed log entry %d does not exist", nextIndex)
			n.recordApplyError(err)
			return err
		}

		if stateMachine == nil {
			n.recordApplyError(ErrStateMachineUnavailable)
			return ErrStateMachineUnavailable
		}
		if err := stateMachine.Apply(entry.Command); err != nil {
			applyErr := fmt.Errorf("apply committed entry %d: %w", entry.Index, err)
			n.recordApplyError(applyErr)
			return applyErr
		}

		n.mu.Lock()

		// applyMu guarantees that another goroutine cannot advance lastApplied while the entry is being applied
		if n.lastApplied+1 != entry.Index {
			n.mu.Unlock()

			err := fmt.Errorf("invalid apply order: last applied %d, entry index %d", n.lastApplied, entry.Index)
			n.recordApplyError(err)
			return err
		}
		if progressStorage, ok := n.storage.(appliedIndexStorage); ok {
			if err := progressStorage.SaveAppliedIndex(entry.Index); err != nil {
				n.mu.Unlock()
				n.recordApplyError(fmt.Errorf("persist applied index %d: %w", entry.Index, err))
				return n.LastApplyError()
			}
		}
		n.lastApplied = entry.Index
		n.applyErr = nil
		n.notifyProgressLocked()
		n.mu.Unlock()
	}
}

func (n *Node) recordApplyError(err error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	n.applyErr = err
	n.notifyProgressLocked()
}

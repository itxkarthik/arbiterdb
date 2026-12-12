package raft

// StateMachine is implemented by application-side consumers of ApplyMsg.
// A Node never invokes it directly.
type StateMachine interface {
	Apply(command Command) error
}

// LastApplyError returns the error that stopped the apply loop, if any.
func (n *Node) LastApplyError() error {
	n.mu.RLock()
	defer n.mu.RUnlock()

	return n.applyErr
}

// recordApplyError publishes err to waiting proposals and returns it.
func (n *Node) recordApplyError(err error) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	n.applyErr = err
	n.notifyProgressLocked()
	return err
}

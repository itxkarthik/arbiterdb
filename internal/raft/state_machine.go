package raft

// StateMachine is implemented by application-side consumers of ApplyMsg.
// A Node never invokes it directly.
type StateMachine interface {
	Apply(command Command) error
}

func (n *Node) LastApplyError() error {
	n.mu.RLock()
	defer n.mu.RUnlock()

	return n.applyErr
}

func (n *Node) recordApplyError(err error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	n.applyErr = err
	n.notifyProgressLocked()
}

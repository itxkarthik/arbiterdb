package raft

import (
	"context"
	"errors"
	"sync"
)

// ErrNodeStopped is returned by calls that were waiting on a node whose Run
// loop has exited.
var ErrNodeStopped = errors.New("raft node stopped")

// Run drives the node until ctx is cancelled or a component fails. A non-nil
// error means the node can no longer make progress safely; the caller should
// exit so a supervisor restarts it from durable state (fail-stop). Run may be
// called at most once per Node.
func (n *Node) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	// Close done as soon as stopping begins, not after the loops exit: a stalled
	// InstallSnapshot holds snapshotGate while waiting on done, and the apply
	// loop may be blocked on that gate, so waiting for the loops would deadlock.
	stopped := sync.OnceFunc(func() { close(n.done) })
	context.AfterFunc(ctx, stopped)
	defer stopped()

	n.mu.Lock()
	n.runContext = ctx
	n.mu.Unlock()

	var failure error // written before cancel, read after wg.Wait
	var wg sync.WaitGroup
	wg.Go(func() { n.runElectionTimer(ctx) })
	wg.Go(func() { n.runHeartbeatLoop(ctx) })
	wg.Go(func() {
		if err := n.runApplyLoop(ctx); err != nil {
			n.mu.Lock()
			n.logEventLocked("apply_loop_failed", "error=%q", err)
			n.mu.Unlock()
			failure = err
			cancel(err)
		}
	})
	wg.Wait()
	return failure
}

// backgroundContext is the context for node-owned work started on behalf of a
// request: Run's context, or Background before Run starts (tests).
func (n *Node) backgroundContext() context.Context {
	n.mu.RLock()
	defer n.mu.RUnlock()
	if n.runContext != nil {
		return n.runContext
	}
	return context.Background()
}

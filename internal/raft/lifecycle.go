package raft

import (
	"context"
	"sync"
)

func (n *Node) Run(ctx context.Context) {
	n.mu.Lock()
	n.runContext = ctx
	n.mu.Unlock()

	var wg sync.WaitGroup

	wg.Go(func() {
		n.runElectionTimer(ctx)
	})

	wg.Go(func() {
		n.runHeartbeatLoop(ctx)
	})

	wg.Go(func() {
		n.runApplyLoop(ctx)
	})

	wg.Wait()
}

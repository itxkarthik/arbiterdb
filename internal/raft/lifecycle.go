package raft

import (
	"context"
	"sync"
)

func (n *Node) Run(ctx context.Context) {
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

	wg.Go(func() {
		n.runSnapshotLoop(ctx)
	})

	wg.Wait()
}

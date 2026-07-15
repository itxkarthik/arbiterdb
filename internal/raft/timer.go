package raft

import (
	"context"
	"math/rand"
	"time"
)

const (
	minElectionTimeout = 150 * time.Millisecond
	maxElectionTimeout = 300 * time.Millisecond
)

type electionTimeoutFunc func() time.Duration

func randomElectionTimeout() time.Duration {
	timeoutRange := maxElectionTimeout - minElectionTimeout

	return minElectionTimeout +
		time.Duration(rand.Int63n(int64(timeoutRange)))
}

func (n *Node) nextElectionTimeout() time.Duration {
	timeout := n.electionTimeoutFn()

	if timeout <= 0 {
		return minElectionTimeout
	}

	return timeout
}

func (n *Node) resetElectionTimer() {
	select {
	case n.electionResetCh <- struct{}{}:
	default:
	}
}

func (n *Node) runElectionTimer(ctx context.Context) {
	timer := time.NewTimer(n.nextElectionTimeout())
	defer timer.Stop()

	for {
		select {
		case <-ctx.Done():
			return

		case <-n.electionResetCh:
			resetTimer(timer, n.nextElectionTimeout())

		case <-timer.C:
			select {
			case <-n.electionResetCh:
				resetTimer(timer, n.nextElectionTimeout())
				continue
			default:
			}

			n.handleElectionTimeout()
			resetTimer(timer, n.nextElectionTimeout())
		}
	}
}

func (n *Node) handleElectionTimeout() {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.state == StateLeader {
		return
	}

	_, _ = n.startElectionLocked()
}

func resetTimer(timer *time.Timer, timeout time.Duration) {
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}

	timer.Reset(timeout)
}

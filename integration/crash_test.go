package integration_test

import (
	"context"
	"fmt"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/itxkarthik/arbiterdb/internal/transport"
)

// SIGKILL one random node every couple of seconds under a steady write load,
// with snapshots taken often. Every write the cluster acknowledged must still
// be readable afterwards (#24).
func TestRealClusterKeepsAcknowledgedWritesThroughKills(t *testing.T) {
	if testing.Short() {
		t.Skip("kills real processes for about 15s")
	}
	cluster := newProcessCluster(t, 20)
	cluster.startAll()
	cluster.waitForLeader("")

	client, err := transport.NewClusterClient(cluster.addressList())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	stop := make(chan struct{})
	// If the test fails before stopping the load, stop it anyway.
	t.Cleanup(func() {
		select {
		case <-stop:
		default:
			close(stop)
		}
	})
	done := make(chan []int)
	go func() { done <- writeUntil(client, stop) }()

	ids := []string{"node1", "node2", "node3"}
	for deadline := time.Now().Add(12 * time.Second); time.Now().Before(deadline); {
		victim := ids[rand.IntN(len(ids))]
		cluster.kill(victim)
		time.Sleep(500 * time.Millisecond)
		cluster.start(victim)
		time.Sleep(1500 * time.Millisecond)
	}
	close(stop)
	acked := <-done

	cluster.waitForLeader("")
	if len(acked) < 50 {
		t.Fatalf("only %d writes were acknowledged; the load did not run", len(acked))
	}
	for _, i := range acked {
		ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
		got, exists, err := client.Get(ctx, fmt.Sprintf("key-%d", i))
		cancel()
		if err != nil || !exists || got != fmt.Sprint(i) {
			t.Fatalf("acknowledged key-%d: got (%q, exists=%t, %v)", i, got, exists, err)
		}
	}
	t.Logf("%d acknowledged writes survived the kills", len(acked))
}

// writeUntil puts key-i = i for i = 0, 1, ... until stop closes, and returns
// the i of every put the cluster acknowledged.
func writeUntil(client *transport.ClusterClient, stop <-chan struct{}) []int {
	var acked []int
	for i := 0; ; i++ {
		select {
		case <-stop:
			return acked
		default:
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		ok, err := client.Put(ctx, fmt.Sprintf("key-%d", i), fmt.Sprint(i))
		cancel()
		if err == nil && ok {
			acked = append(acked, i)
		}
	}
}

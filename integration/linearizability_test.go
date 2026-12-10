//go:build linearizability

package integration_test

import (
	"context"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"net"
	"os"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
	"github.com/itxkarthik/arbiterdb/config"
	"github.com/itxkarthik/arbiterdb/internal/transport"
)

type kvInput struct {
	op         string // get, put or delete
	key, value string
}

type kvOutput struct {
	value  string
	exists bool
}

type kvState struct {
	value  string
	exists bool
}

// kvModel is a single register per key; an unacknowledged write is recorded
// with an infinite return time, so the checker may place it anywhere after its
// call, including "never".
var kvModel = porcupine.Model{
	Partition: func(history []porcupine.Operation) [][]porcupine.Operation {
		byKey := map[string][]porcupine.Operation{}
		for _, operation := range history {
			key := operation.Input.(kvInput).key
			byKey[key] = append(byKey[key], operation)
		}
		partitions := make([][]porcupine.Operation, 0, len(byKey))
		for _, operations := range byKey {
			partitions = append(partitions, operations)
		}
		return partitions
	},
	Init: func() any { return kvState{} },
	Step: func(state, input, output any) (bool, any) {
		current, in := state.(kvState), input.(kvInput)
		switch in.op {
		case "get":
			out := output.(kvOutput)
			return out.exists == current.exists && out.value == current.value, current
		case "put":
			return true, kvState{value: in.value, exists: true}
		default:
			return true, kvState{}
		}
	},
	DescribeOperation: func(input, output any) string {
		in := input.(kvInput)
		switch in.op {
		case "get":
			out := output.(kvOutput)
			if !out.exists {
				return fmt.Sprintf("get(%s) -> none", in.key)
			}
			return fmt.Sprintf("get(%s) -> %s", in.key, out.value)
		case "put":
			return fmt.Sprintf("put(%s, %s)", in.key, in.value)
		default:
			return fmt.Sprintf("delete(%s)", in.key)
		}
	},
}

// Several clients run random gets, puts and deletes on three keys for 20s
// while a nemesis kills, pauses or partitions the leader. The history must be
// linearizable (#25). A partitioned leader still answers clients, the case
// where reads without ReadIndex go stale.
//
// Run with: make linearizability
func TestRealClusterIsLinearizable(t *testing.T) {
	links := newRaftLinks(t, []string{"node1", "node2", "node3"})
	cluster := newCustomProcessCluster(t, 50, nil, links.configure)
	cluster.startAll()
	cluster.waitForLeader("")

	const clients = 4
	rec := &recorder{start: time.Now(), nextID: clients}
	stop := make(chan struct{})
	// If the test fails before stopping the load, stop it anyway.
	t.Cleanup(func() {
		select {
		case <-stop:
		default:
			close(stop)
		}
	})
	var wg sync.WaitGroup
	for worker := range clients {
		sticky, err := transport.NewClusterClient(cluster.addressList())
		if err != nil {
			t.Fatal(err)
		}
		defer sticky.Close()
		wg.Add(1)
		go func() {
			defer wg.Done()
			runWorker(t, cluster, worker, sticky, rec, stop)
		}()
	}
	runNemesis(cluster, links, 20*time.Second)
	close(stop)
	wg.Wait()

	if len(rec.history) < 100 {
		t.Fatalf("only %d operations recorded; the load did not run", len(rec.history))
	}
	result, info := porcupine.CheckOperationsVerbose(kvModel, rec.history, time.Minute)
	t.Logf("%d operations (%d writes with unknown outcome), verdict %s", len(rec.history), rec.unknown, result)
	if result != porcupine.Ok {
		file, err := os.CreateTemp("", "arbiterdb-linearizability-*.html")
		if err == nil {
			_ = porcupine.Visualize(kvModel, info, file)
			_ = file.Close()
			t.Logf("history saved to %s", file.Name())
		}
		t.Fatalf("history is not linearizable: %s", result)
	}
}

// recorder collects the history shared by all workers.
type recorder struct {
	start   time.Time
	mu      sync.Mutex
	history []porcupine.Operation
	unknown int
	nextID  int // next free porcupine client ID
}

func (r *recorder) now() int64 { return time.Since(r.start).Nanoseconds() }

// add records one operation and returns the client ID for the next one. A
// write with unknown outcome may still land at any later time, so the
// worker's later operations would overlap it; they continue under a new ID.
func (r *recorder) add(id int, operation porcupine.Operation, unknown bool) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	operation.ClientId = id
	r.history = append(r.history, operation)
	if !unknown {
		return id
	}
	r.unknown++
	r.nextID++
	return r.nextID - 1
}

// runWorker issues random operations on three keys until stop closes. Even
// workers keep one client, which sticks to the leader it knows. Odd workers
// start every operation at a random node, so during a partition some reach
// the new leader and some the old one.
func runWorker(t *testing.T, cluster *processCluster, worker int, sticky *transport.ClusterClient, rec *recorder, stop <-chan struct{}) {
	keys := []string{"a", "b", "c"}
	id := worker
	for n := 0; ; n++ {
		select {
		case <-stop:
			return
		default:
		}
		in := kvInput{op: "get", key: keys[rand.IntN(len(keys))]}
		if roll := rand.IntN(100); roll < 35 {
			in.op, in.value = "put", fmt.Sprintf("w%d-%d", worker, n)
		} else if roll < 50 {
			in.op = "delete"
		}
		client := sticky
		if worker%2 == 1 {
			addresses := cluster.addressList()
			rand.Shuffle(len(addresses), func(i, j int) { addresses[i], addresses[j] = addresses[j], addresses[i] })
			var err error
			if client, err = transport.NewClusterClient(addresses); err != nil {
				t.Error(err)
				return
			}
		}
		call := rec.now()
		out, err := doOperation(client, in)
		returned := rec.now()
		if client != sticky {
			_ = client.Close()
		}
		if err != nil {
			if in.op == "get" {
				continue // a failed read changed nothing
			}
			returned = math.MaxInt64 // the write may or may not have happened
		}
		id = rec.add(id, porcupine.Operation{Input: in, Call: call, Output: out, Return: returned}, err != nil)
	}
}

func doOperation(client *transport.ClusterClient, in kvInput) (kvOutput, error) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	var out kvOutput
	var ok bool
	var err error
	switch in.op {
	case "get":
		out.value, out.exists, err = client.Get(ctx, in.key)
		return out, err
	case "put":
		ok, err = client.Put(ctx, in.key, in.value)
	default:
		ok, err = client.Delete(ctx, in.key)
	}
	if err == nil && !ok {
		err = fmt.Errorf("%s not applied", in.op)
	}
	return out, err
}

// runNemesis kills, pauses or partitions the current leader every few
// seconds. It goes through all three faults in a fresh random order each
// round, so every run has each fault at least once.
func runNemesis(cluster *processCluster, links *raftLinks, duration time.Duration) {
	faults := []int{0, 1, 2}
	for i, deadline := 0, time.Now().Add(duration); time.Now().Before(deadline); i++ {
		if i%len(faults) == 0 {
			rand.Shuffle(len(faults), func(a, b int) { faults[a], faults[b] = faults[b], faults[a] })
		}
		time.Sleep(2 * time.Second)
		leader := cluster.waitForLeader("")
		switch faults[i%len(faults)] {
		case 0:
			cluster.kill(leader)
			time.Sleep(time.Second)
			cluster.start(leader)
		case 1:
			cluster.signal(leader, syscall.SIGSTOP)
			time.Sleep(1500 * time.Millisecond)
			cluster.signal(leader, syscall.SIGCONT)
		default:
			links.isolate(leader, true)
			time.Sleep(1500 * time.Millisecond)
			links.isolate(leader, false)
		}
	}
}

// signal sends sig to a running node, for SIGSTOP and SIGCONT.
func (c *processCluster) signal(id string, sig os.Signal) {
	c.t.Helper()
	c.mu.Lock()
	process := c.processes[id]
	c.mu.Unlock()
	if process == nil {
		c.t.Fatalf("node %s is not running", id)
	}
	if err := process.command.Process.Signal(sig); err != nil {
		c.t.Fatalf("signal %s: %v", id, err)
	}
}

// raftLinks routes each node's Raft traffic to each peer through its own TCP
// proxy, so one node can be cut off from its peers while clients still reach
// it on its client port.
type raftLinks struct {
	raftAddresses map[string]string            // node -> its real Raft listener
	proxies       map[string]map[string]*proxy // from -> to -> proxy
}

func newRaftLinks(t *testing.T, ids []string) *raftLinks {
	links := &raftLinks{raftAddresses: map[string]string{}, proxies: map[string]map[string]*proxy{}}
	for _, id := range ids {
		links.raftAddresses[id] = freeAddress(t)
	}
	for _, from := range ids {
		links.proxies[from] = map[string]*proxy{}
		for _, to := range ids {
			if from != to {
				links.proxies[from][to] = startProxy(t, links.raftAddresses[to])
			}
		}
	}
	return links
}

// configure gives the node its own Raft listener and dials peers via proxies.
func (l *raftLinks) configure(cfg *config.NodeConfig) {
	cfg.RaftAddress = l.raftAddresses[cfg.NodeID]
	for i := range cfg.Peers {
		cfg.Peers[i].RaftAddress = l.proxies[cfg.NodeID][cfg.Peers[i].ID].address
	}
}

// isolate cuts or heals every Raft link into and out of id.
func (l *raftLinks) isolate(id string, cut bool) {
	for from, targets := range l.proxies {
		for to, link := range targets {
			if from == id || to == id {
				link.setCut(cut)
			}
		}
	}
}

type proxy struct {
	address string
	target  string
	mu      sync.Mutex
	cut     bool
	conns   map[net.Conn]struct{}
}

func startProxy(t *testing.T, target string) *proxy {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	p := &proxy{address: listener.Addr().String(), target: target, conns: map[net.Conn]struct{}{}}
	go func() {
		for {
			client, err := listener.Accept()
			if err != nil {
				return
			}
			go p.serve(client)
		}
	}()
	return p
}

func (p *proxy) serve(client net.Conn) {
	server, err := net.Dial("tcp", p.target)
	if err != nil {
		_ = client.Close()
		return
	}
	p.mu.Lock()
	if p.cut {
		p.mu.Unlock()
		_ = client.Close()
		_ = server.Close()
		return
	}
	p.conns[client], p.conns[server] = struct{}{}, struct{}{}
	p.mu.Unlock()
	done := make(chan struct{}, 2)
	go func() { _, _ = io.Copy(server, client); done <- struct{}{} }()
	go func() { _, _ = io.Copy(client, server); done <- struct{}{} }()
	<-done
	_ = client.Close()
	_ = server.Close()
	p.mu.Lock()
	delete(p.conns, client)
	delete(p.conns, server)
	p.mu.Unlock()
}

// setCut drops open connections and refuses new ones while cut.
func (p *proxy) setCut(cut bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.cut = cut
	if cut {
		for conn := range p.conns {
			_ = conn.Close()
		}
	}
}

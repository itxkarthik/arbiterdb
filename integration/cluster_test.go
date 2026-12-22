package integration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/itxkarthik/arbiterdb/api"
	"github.com/itxkarthik/arbiterdb/config"
	"github.com/itxkarthik/arbiterdb/internal/snapshot"
	"github.com/itxkarthik/arbiterdb/internal/transport"
	"google.golang.org/grpc"
)

var serverBinary string

func TestMain(m *testing.M) {
	projectRoot, err := filepath.Abs("..")
	if err != nil {
		fmt.Fprintf(os.Stderr, "resolve project root: %v\n", err)
		os.Exit(1)
	}
	buildDir, err := os.MkdirTemp("", "arbiterdb-integration-bin-")
	if err != nil {
		fmt.Fprintf(os.Stderr, "create build directory: %v\n", err)
		os.Exit(1)
	}
	serverBinary = filepath.Join(buildDir, "arbiterdb-server")
	command := exec.Command("go", "build", "-o", serverBinary, "./cmd/server")
	command.Dir = projectRoot
	if output, err := command.CombinedOutput(); err != nil {
		fmt.Fprintf(os.Stderr, "build server: %v\n%s\n", err, output)
		_ = os.RemoveAll(buildDir)
		os.Exit(1)
	}

	code := m.Run()
	_ = os.RemoveAll(buildDir)
	os.Exit(code)
}

type nodeProcess struct {
	command *exec.Cmd
	done    chan error
	logPath string
}

type processCluster struct {
	t         *testing.T
	root      string
	addresses map[string]string
	configs   map[string]string
	// dialOptions are used by status, put and get; empty means plaintext.
	dialOptions []grpc.DialOption

	mu        sync.Mutex
	processes map[string]*nodeProcess
}

func newProcessCluster(t *testing.T, snapshotThreshold uint64) *processCluster {
	return newProcessClusterWithRoles(t, snapshotThreshold, nil)
}

func newProcessClusterWithRoles(t *testing.T, snapshotThreshold uint64, roles map[string]string) *processCluster {
	return newCustomProcessCluster(t, snapshotThreshold, roles, nil)
}

// newCustomProcessCluster lets customize edit each node's config before it is
// written; addresses holds the client addresses.
func newCustomProcessCluster(t *testing.T, snapshotThreshold uint64, roles map[string]string, customize func(cfg *config.NodeConfig)) *processCluster {
	t.Helper()
	root := t.TempDir()
	ids := []string{"node1", "node2", "node3"}
	addresses := make(map[string]string, len(ids))
	for _, id := range ids {
		addresses[id] = freeAddress(t)
	}

	cluster := &processCluster{
		t:         t,
		root:      root,
		addresses: addresses,
		configs:   make(map[string]string, len(ids)),
		processes: make(map[string]*nodeProcess, len(ids)),
	}
	for _, id := range ids {
		peers := make([]config.Peer, 0, len(ids)-1)
		for _, peerID := range ids {
			if peerID != id {
				peers = append(peers, config.Peer{ID: peerID, Address: addresses[peerID], Role: roles[peerID]})
			}
		}
		cfg := config.NodeConfig{
			NodeID:            id,
			Role:              roles[id],
			Address:           addresses[id],
			Peers:             peers,
			DataDir:           filepath.Join(root, "data", id),
			SnapshotThreshold: snapshotThreshold,
		}
		if customize != nil {
			customize(&cfg)
		}
		data, err := json.Marshal(cfg)
		if err != nil {
			t.Fatal(err)
		}
		configPath := filepath.Join(root, id+".json")
		if err := os.WriteFile(configPath, data, 0o644); err != nil {
			t.Fatal(err)
		}
		cluster.configs[id] = configPath
	}

	t.Cleanup(func() {
		cluster.stopAll()
		if t.Failed() {
			cluster.dumpLogs()
		}
	})
	return cluster
}

func freeAddress(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	return address
}

func (c *processCluster) startAll() {
	c.t.Helper()
	for _, id := range []string{"node1", "node2", "node3"} {
		c.start(id)
	}
}

func (c *processCluster) start(id string) {
	c.t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.processes[id] != nil {
		c.t.Fatalf("node %s is already running", id)
	}

	logPath := filepath.Join(c.root, id+".log")
	logFile, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		c.t.Fatal(err)
	}
	command := exec.Command(serverBinary, "--config", c.configs[id])
	command.Stdout = logFile
	command.Stderr = logFile
	if err := command.Start(); err != nil {
		_ = logFile.Close()
		c.t.Fatalf("start %s: %v", id, err)
	}
	process := &nodeProcess{command: command, done: make(chan error, 1), logPath: logPath}
	c.processes[id] = process
	go func() {
		process.done <- command.Wait()
		_ = logFile.Close()
	}()
}

func (c *processCluster) stop(id string) {
	c.t.Helper()
	c.mu.Lock()
	process := c.processes[id]
	delete(c.processes, id)
	c.mu.Unlock()
	if process == nil {
		return
	}
	_ = process.command.Process.Signal(os.Interrupt)
	select {
	case <-process.done:
	case <-time.After(3 * time.Second):
		_ = process.command.Process.Kill()
		<-process.done
	}
}

func (c *processCluster) kill(id string) {
	c.t.Helper()
	c.mu.Lock()
	process := c.processes[id]
	delete(c.processes, id)
	c.mu.Unlock()
	if process == nil {
		return
	}
	if err := process.command.Process.Kill(); err != nil {
		c.t.Fatalf("kill %s: %v", id, err)
	}
	<-process.done
}

func (c *processCluster) stopAll() {
	c.mu.Lock()
	ids := make([]string, 0, len(c.processes))
	for id := range c.processes {
		ids = append(ids, id)
	}
	c.mu.Unlock()
	for _, id := range ids {
		c.stop(id)
	}
}

func (c *processCluster) dumpLogs() {
	for id := range c.configs {
		path := filepath.Join(c.root, id+".log")
		data, err := os.ReadFile(path)
		if err == nil {
			c.t.Logf("%s log:\n%s", id, data)
		}
	}
}

func (c *processCluster) addressList() []string {
	ids := []string{"node1", "node2", "node3"}
	addresses := make([]string, 0, len(ids))
	for _, id := range ids {
		addresses = append(addresses, c.addresses[id])
	}
	return addresses
}

func (c *processCluster) status(id string) (*api.StatusResponse, error) {
	client, err := transport.NewGRPCClient(c.addresses[id], c.dialOptions...)
	if err != nil {
		return nil, err
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
	defer cancel()
	return client.Status(ctx)
}

func (c *processCluster) waitForLeader(excluded string) string {
	c.t.Helper()
	var leader string
	eventually(c.t, 8*time.Second, func() bool {
		leaders := make([]string, 0, 1)
		for _, id := range []string{"node1", "node2", "node3"} {
			if id == excluded {
				continue
			}
			status, err := c.status(id)
			if err == nil && status.GetState() == "leader" {
				leaders = append(leaders, id)
			}
		}
		if len(leaders) != 1 {
			return false
		}
		leader = leaders[0]
		return true
	})
	return leader
}

func (c *processCluster) put(key, value string) {
	c.t.Helper()
	client, err := transport.NewClusterClient(c.addressList(), c.dialOptions...)
	if err != nil {
		c.t.Fatal(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	success, err := client.Put(ctx, key, value)
	if err != nil || !success {
		c.t.Fatalf("put %q: success=%t error=%v", key, success, err)
	}
}

func (c *processCluster) get(key string) string {
	c.t.Helper()
	client, err := transport.NewClusterClient(c.addressList(), c.dialOptions...)
	if err != nil {
		c.t.Fatal(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	value, exists, err := client.Get(ctx, key)
	if err != nil || !exists {
		c.t.Fatalf("get %q: exists=%t error=%v", key, exists, err)
	}
	return value
}

func (c *processCluster) waitApplied(id string, index uint64) {
	c.t.Helper()
	eventually(c.t, 8*time.Second, func() bool {
		status, err := c.status(id)
		return err == nil && status.GetLastApplied() >= index
	})
}

func eventually(t *testing.T, timeout time.Duration, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatal("condition was not satisfied before timeout")
}

func TestRealClusterReelectsLeaderAndRecoversRestartedNode(t *testing.T) {
	cluster := newProcessCluster(t, 0)
	cluster.startAll()
	firstLeader := cluster.waitForLeader("")

	cluster.put("before", "committed")
	for _, id := range []string{"node1", "node2", "node3"} {
		cluster.waitApplied(id, 1)
	}

	cluster.kill(firstLeader)
	secondLeader := cluster.waitForLeader(firstLeader)
	if secondLeader == firstLeader {
		t.Fatalf("leader did not change: %s", firstLeader)
	}
	cluster.put("after", "committed")
	if got := cluster.get("before"); got != "committed" {
		t.Fatalf("before = %q", got)
	}
	if got := cluster.get("after"); got != "committed" {
		t.Fatalf("after = %q", got)
	}

	cluster.start(firstLeader)
	cluster.waitApplied(firstLeader, 2)
	currentLeader := cluster.waitForLeader("")
	status, err := cluster.status(firstLeader)
	if err != nil {
		t.Fatal(err)
	}
	if status.GetState() != "follower" || status.GetLeaderId() != currentLeader {
		t.Fatalf("restarted node status = %+v, current leader = %s", status, currentLeader)
	}
}

func TestRealLeaderCannotCommitWithoutMajority(t *testing.T) {
	cluster := newProcessCluster(t, 0)
	cluster.startAll()
	leader := cluster.waitForLeader("")
	before, err := cluster.status(leader)
	if err != nil {
		t.Fatal(err)
	}

	for _, id := range []string{"node1", "node2", "node3"} {
		if id != leader {
			cluster.stop(id)
		}
	}
	client, err := transport.NewGRPCClient(cluster.addresses[leader])
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 750*time.Millisecond)
	defer cancel()
	if success, err := client.Put(ctx, "isolated", "must-not-commit"); err == nil || success {
		t.Fatalf("isolated write unexpectedly succeeded: success=%t error=%v", success, err)
	}

	after, err := cluster.status(leader)
	if err != nil {
		t.Fatal(err)
	}
	if after.GetCommitIndex() != before.GetCommitIndex() || after.GetLastApplied() != before.GetLastApplied() {
		t.Fatalf("isolated leader advanced progress: before=%+v after=%+v", before, after)
	}
}

func TestRealLearnerReplicatesWithoutCountingTowardQuorum(t *testing.T) {
	cluster := newProcessClusterWithRoles(t, 0, map[string]string{"node3": "learner"})
	cluster.startAll()
	leader := cluster.waitForLeader("")
	if leader == "node3" {
		t.Fatal("learner became leader")
	}

	cluster.put("learner-replication", "works")
	cluster.waitApplied("node3", 1)
	learnerStatus, err := cluster.status("node3")
	if err != nil {
		t.Fatal(err)
	}
	if learnerStatus.GetState() == "leader" {
		t.Fatal("learner became leader after replication")
	}

	otherVoter := "node1"
	if leader == otherVoter {
		otherVoter = "node2"
	}
	cluster.stop(otherVoter)
	client, err := transport.NewGRPCClient(cluster.addresses[leader])
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 750*time.Millisecond)
	defer cancel()
	if success, err := client.Put(ctx, "learner-must-not-form-quorum", "no"); err == nil || success {
		t.Fatalf("learner incorrectly formed quorum: success=%t error=%v", success, err)
	}
}

func TestRealClusterInstallsSnapshotOnLaggingFollower(t *testing.T) {
	cluster := newProcessCluster(t, 2)
	cluster.startAll()
	leader := cluster.waitForLeader("")

	followers := make([]string, 0, 2)
	for _, id := range []string{"node1", "node2", "node3"} {
		if id != leader {
			followers = append(followers, id)
		}
	}
	sort.Strings(followers)
	lagging := followers[1]
	cluster.stop(lagging)

	cluster.put("one", "1")
	cluster.put("two", "2")
	leaderSnapshotDir := filepath.Join(cluster.root, "data", leader, "snapshot")
	eventually(t, 8*time.Second, func() bool {
		store, err := snapshot.NewFileStore(leaderSnapshotDir)
		if err != nil {
			return false
		}
		saved, err := store.Load()
		return err == nil && saved.Metadata.LastIncludedIndex >= 2
	})

	cluster.put("three", "3")
	cluster.start(lagging)
	cluster.waitApplied(lagging, 3)

	laggingSnapshotStore, err := snapshot.NewFileStore(filepath.Join(cluster.root, "data", lagging, "snapshot"))
	if err != nil {
		t.Fatal(err)
	}
	saved, err := laggingSnapshotStore.Load()
	if err != nil {
		t.Fatalf("load installed follower snapshot: %v", err)
	}
	if saved.Metadata.LastIncludedIndex < 2 {
		t.Fatalf("installed snapshot index = %d, want at least 2", saved.Metadata.LastIncludedIndex)
	}

	// Restart once more to prove the installed snapshot and replicated tail are
	// sufficient for process recovery, not only in-memory catch-up.
	cluster.stop(lagging)
	cluster.start(lagging)
	cluster.waitApplied(lagging, 3)
	if got := cluster.get("three"); got != "3" {
		t.Fatalf("three = %q", got)
	}
}

// Automatic snapshots must also bound the state-machine WAL on every node,
// and a restart from snapshot + compacted WAL must keep the data (#13).
func TestRealClusterCompactsStateMachineWAL(t *testing.T) {
	cluster := newProcessCluster(t, 10)
	cluster.startAll()
	leader := cluster.waitForLeader("")
	for i := range 60 {
		cluster.put(fmt.Sprintf("key%02d", i), fmt.Sprint(i))
	}

	walRecords := func(id string) int {
		data, err := os.ReadFile(filepath.Join(cluster.root, "data", id, "wal.log"))
		if err != nil {
			return -1
		}
		return bytes.Count(data, []byte{'\n'})
	}
	for _, id := range []string{"node1", "node2", "node3"} {
		eventually(t, 8*time.Second, func() bool {
			n := walRecords(id)
			return n >= 0 && n <= 20
		})
	}

	cluster.stop(leader)
	cluster.start(leader)
	cluster.waitForLeader("")
	if got := cluster.get("key59"); got != "59" {
		t.Fatalf("key59 after restart = %q", got)
	}
}

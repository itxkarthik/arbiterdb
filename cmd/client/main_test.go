package main

import (
	"bytes"
	"context"
	"io"
	"net"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/itxkarthik/arbiterdb/api"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

func TestParseLearnerCommands(t *testing.T) {
	for _, test := range []struct {
		name  string
		args  []string
		want  time.Duration
		valid bool
	}{
		{"default", []string{"node4"}, 30 * time.Second, true},
		{"overall deadline above server cap is not clamped", []string{"node4", "--timeout", "45s"}, 45 * time.Second, true},
		{"equals", []string{"node4", "--timeout=250ms"}, 250 * time.Millisecond, true},
		{"missing ID", nil, 0, false},
		{"blank ID", []string{" "}, 0, false},
		{"flag before ID", []string{"--timeout", "1s", "node4"}, 0, false},
		{"missing timeout", []string{"node4", "--timeout"}, 0, false},
		{"invalid duration", []string{"node4", "--timeout", "soon"}, 0, false},
		{"zero", []string{"node4", "--timeout", "0s"}, 0, false},
		{"negative", []string{"node4", "--timeout=-1s"}, 0, false},
		{"extra argument", []string{"node4", "extra"}, 0, false},
		{"unknown flag", []string{"node4", "--other"}, 0, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			id, timeout, err := parseLearnerCommand(test.args, "WAIT-LEARNER")
			if (err == nil) != test.valid {
				t.Fatalf("parseLearnerCommand() error = %v, valid = %t", err, test.valid)
			}
			if test.valid && (id != "node4" || timeout != test.want) {
				t.Fatalf("got (%q, %s), want (node4, %s)", id, timeout, test.want)
			}
		})
	}
}

func TestValidateLearnerCommands(t *testing.T) {
	for _, command := range []string{"wait-learner", "WAIT-LEARNER", "Wait-Learner", "promote-learner", "PROMOTE-LEARNER", "Promote-Learner"} {
		if err := validateCommand([]string{command, "node4", "--timeout", "30s"}); err != nil {
			t.Fatal(err)
		}
		if err := validateCommand([]string{command, "node4", "--timeout", "0s"}); err == nil {
			t.Fatal("accepted nonpositive timeout")
		}
		if err := validateCommand([]string{command, "node4"}); err != nil {
			t.Fatalf("accepted default timeout for %s: %v", command, err)
		}
	}
}

// The admin token goes only with admin commands: the client port is
// plaintext, so KV traffic must not carry it (#23).
func TestOnlyAdminCommandsCarryTheToken(t *testing.T) {
	for command, admin := range map[string]bool{
		"get": false, "PUT": false, "DELETE": false, "STATUS": false,
		"members": true, "ADD-LEARNER": true, "WAIT-LEARNER": true, "PROMOTE-LEARNER": true, "remove-member": true, "change-voters": true,
	} {
		if got := isAdminCommand(command); got != admin {
			t.Errorf("isAdminCommand(%q) = %t, want %t", command, got, admin)
		}
	}
}

// fakeNode serves the KV and admin APIs from a map and records which calls
// carried an authorization header.
type fakeNode struct {
	api.UnimplementedKVServiceServer
	api.UnimplementedAdminServiceServer
	mu     sync.Mutex
	data   map[string]string
	tokens map[string]string
}

// startFakeNode serves a fakeNode on a local port and returns its address.
func startFakeNode(t *testing.T) (*fakeNode, string) {
	node := &fakeNode{data: map[string]string{}, tokens: map[string]string{}}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	api.RegisterKVServiceServer(server, node)
	api.RegisterAdminServiceServer(server, node)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	return node, listener.Addr().String()
}

func (f *fakeNode) seen(ctx context.Context, method string) {
	md, _ := metadata.FromIncomingContext(ctx)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.tokens[method] = strings.Join(md.Get("authorization"), ",")
}

func (f *fakeNode) Put(ctx context.Context, req *api.PutRequest) (*api.PutResponse, error) {
	f.seen(ctx, "Put")
	f.mu.Lock()
	defer f.mu.Unlock()
	f.data[req.GetKey()] = req.GetValue()
	return &api.PutResponse{Success: true}, nil
}

func (f *fakeNode) Get(ctx context.Context, req *api.GetRequest) (*api.GetResponse, error) {
	f.seen(ctx, "Get")
	f.mu.Lock()
	defer f.mu.Unlock()
	value, ok := f.data[req.GetKey()]
	return &api.GetResponse{Value: value, Exists: ok}, nil
}

func (f *fakeNode) Delete(ctx context.Context, req *api.DeleteRequest) (*api.DeleteResponse, error) {
	f.seen(ctx, "Delete")
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.data, req.GetKey())
	return &api.DeleteResponse{Success: true}, nil
}

func (f *fakeNode) Status(context.Context, *api.StatusRequest) (*api.StatusResponse, error) {
	return &api.StatusResponse{Id: "node1", State: "Leader", Term: 3, LeaderId: "node1", CommitIndex: 9, LastApplied: 9}, nil
}

func (f *fakeNode) ListMembers(ctx context.Context, _ *api.ListMembersRequest) (*api.ListMembersResponse, error) {
	f.seen(ctx, "ListMembers")
	return &api.ListMembersResponse{SelfId: "node1", SelfRole: "voter", IsLeader: true, Term: 3, CommitIndex: 9, Members: []*api.Member{
		{Id: "node2", Address: "h2:1", Role: "voter", ProgressKnown: true, MatchIndex: 9, Ready: true},
		{Id: "node3", Address: "h3:1", Role: "learner"},
	}}, nil
}

func (f *fakeNode) AddLearner(ctx context.Context, _ *api.AddLearnerRequest) (*api.AddLearnerResponse, error) {
	f.seen(ctx, "AddLearner")
	return &api.AddLearnerResponse{Success: true}, nil
}

func (f *fakeNode) WaitLearner(ctx context.Context, req *api.WaitLearnerRequest) (*api.WaitLearnerResponse, error) {
	f.seen(ctx, "WaitLearner")
	return &api.WaitLearnerResponse{Id: req.GetId(), Term: 3, TargetIndex: 9, MatchIndex: 9}, nil
}

func (f *fakeNode) PromoteLearner(ctx context.Context, _ *api.PromoteLearnerRequest) (*api.PromoteLearnerResponse, error) {
	f.seen(ctx, "PromoteLearner")
	return &api.PromoteLearnerResponse{Success: true}, nil
}

func (f *fakeNode) RemoveMember(ctx context.Context, _ *api.RemoveMemberRequest) (*api.RemoveMemberResponse, error) {
	f.seen(ctx, "RemoveMember")
	return &api.RemoveMemberResponse{Success: false}, nil // exercises the failure message
}

func (f *fakeNode) ChangeVoters(ctx context.Context, req *api.ChangeVotersRequest) (*api.ChangeVotersResponse, error) {
	f.seen(ctx, "ChangeVoters")
	f.mu.Lock()
	defer f.mu.Unlock()
	f.data["voters"] = strings.Join(req.GetVoters(), "+")
	return &api.ChangeVotersResponse{Success: true}, nil
}

// Without TLS the admin token is sent only on request, and a CA file switches
// the CLI to TLS (#40).
func TestAdminTokenNeedsTLSOrOptIn(t *testing.T) {
	_, address := startFakeNode(t)
	err := run([]string{"--nodes", address, "--token", "secret", "MEMBERS"}, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "refusing to send the admin token without TLS") {
		t.Fatalf("token over plaintext: error = %v, want a refusal", err)
	}
	if err := run([]string{"--nodes", address, "--token", "secret", "GET", "a"}, io.Discard); err != nil {
		t.Fatalf("KV command with a token set: %v", err)
	}
	err = run([]string{"--nodes", address, "--ca-file", filepath.Join(t.TempDir(), "missing.pem"), "GET", "a"}, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "read CA") {
		t.Fatalf("missing CA file: error = %v, want a read error", err)
	}
}

// Each command prints what it did, and only admin commands send the token (#26).
func TestRunCommandsAgainstANode(t *testing.T) {
	node, address := startFakeNode(t)

	for _, step := range []struct {
		args []string
		want string // stdout, or the error text when err
		err  bool
	}{
		{[]string{"PUT", "a", "1"}, "PUT operation succeeded\n", false},
		{[]string{"get", "a"}, "value: 1\n", false},
		{[]string{"DELETE", "a"}, "DELETE operation succeeded\n", false},
		{[]string{"GET", "a"}, "NOT_FOUND\n", false},
		{[]string{"STATUS"}, "node=" + address + " id=node1 state=Leader term=3 leader=node1 commit=9 applied=9\n", false},
		{[]string{"MEMBERS"}, "self_id=node1 self_role=voter is_leader=true term=3 commit_index=9 progress_scope=leader-local-only\n" +
			"id=node2 address=h2:1 role=voter progress=known match_index=9 replication_lag=0 ready=true\n" +
			"id=node3 address=h3:1 role=learner progress=unknown match_index=unknown replication_lag=unknown ready=unknown\n", false},
		{[]string{"ADD-LEARNER", "node4", "h4:1"}, "ADD-LEARNER operation succeeded\n", false},
		{[]string{"wait-learner", "node4"}, "id=node4 term=3 target_index=9 match_index=9\n", false},
		{[]string{"PROMOTE-LEARNER", "node4"}, "PROMOTE-LEARNER operation succeeded\n", false},
		{[]string{"REMOVE-MEMBER", "node4", "--timeout", "1s"}, "RPC failed: Internal: REMOVE-MEMBER operation failed", true},
		{[]string{"change-voters", "node1,node4,node5"}, "CHANGE-VOTERS operation succeeded\n", false},
		{[]string{"PUT", "a"}, "usage: client PUT key value", true},
		{[]string{"FLY"}, "unknown command: FLY", true},
		{nil, "usage: client", true},
		{[]string{"--version"}, "arbiterdb dev\n", false},
	} {
		var out bytes.Buffer
		err := run(append([]string{"--nodes", address, "--token", "secret", "--allow-plaintext-token"}, step.args...), &out)
		if step.err {
			if err == nil || !strings.Contains(err.Error(), step.want) {
				t.Fatalf("%v: error = %v, want %q", step.args, err, step.want)
			}
			continue
		}
		if err != nil || out.String() != step.want {
			t.Fatalf("%v: got (%q, %v), want %q", step.args, out.String(), err, step.want)
		}
	}
	for method, want := range map[string]string{
		"Put": "", "Get": "", "Delete": "",
		"ListMembers": "Bearer secret", "AddLearner": "Bearer secret", "WaitLearner": "Bearer secret",
		"PromoteLearner": "Bearer secret", "RemoveMember": "Bearer secret", "ChangeVoters": "Bearer secret",
	} {
		if node.tokens[method] != want {
			t.Errorf("%s carried authorization %q, want %q", method, node.tokens[method], want)
		}
	}
	if got := node.data["voters"]; got != "node1+node4+node5" {
		t.Errorf("CHANGE-VOTERS sent voters %q, want node1+node4+node5", got)
	}
}

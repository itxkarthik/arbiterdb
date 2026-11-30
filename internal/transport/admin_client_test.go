package transport

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/itxkarthik/arbiterdb/api"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

type testAdminService struct {
	api.UnimplementedAdminServiceServer
	wait    func(context.Context, *api.WaitLearnerRequest) (*api.WaitLearnerResponse, error)
	promote func(context.Context, *api.PromoteLearnerRequest) (*api.PromoteLearnerResponse, error)
	list    func(context.Context) (*api.ListMembersResponse, error)
}

func (s *testAdminService) WaitLearner(ctx context.Context, req *api.WaitLearnerRequest) (*api.WaitLearnerResponse, error) {
	return s.wait(ctx, req)
}

func (s *testAdminService) PromoteLearner(ctx context.Context, req *api.PromoteLearnerRequest) (*api.PromoteLearnerResponse, error) {
	return s.promote(ctx, req)
}

func (s *testAdminService) ListMembers(ctx context.Context, _ *api.ListMembersRequest) (*api.ListMembersResponse, error) {
	return s.list(ctx)
}

// Populate the existing connection cache so routing is exercised without TCP.
func cacheTestAdmin(t *testing.T, client *ClusterClient, address string, service api.AdminServiceServer) {
	t.Helper()
	listener := bufconn.Listen(1024 * 1024)
	server := grpc.NewServer()
	api.RegisterAdminServiceServer(server, service)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = server.Serve(listener)
	}()
	connection, err := grpc.NewClient("passthrough:///"+address,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return listener.DialContext(ctx)
		}))
	if err != nil {
		t.Fatal(err)
	}
	client.connections[address] = connection
	client.clients[address] = api.NewKVServiceClient(connection)
	t.Cleanup(func() {
		_ = connection.Close()
		server.Stop()
		_ = listener.Close()
		<-done
	})
}

func TestAdminClientWaitLearnerRedirectAndReady(t *testing.T) {
	client, err := NewClusterClient([]string{"follower"})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	var followerCalls, leaderCalls atomic.Int32
	cacheTestAdmin(t, client, "follower", &testAdminService{wait: func(ctx context.Context, _ *api.WaitLearnerRequest) (*api.WaitLearnerResponse, error) {
		followerCalls.Add(1)
		_ = grpc.SetHeader(ctx, metadata.Pairs("arbiterdb-error", "not-leader", "arbiterdb-leader-address", "leader"))
		return nil, status.Error(codes.FailedPrecondition, "not leader")
	}})
	cacheTestAdmin(t, client, "leader", &testAdminService{wait: func(_ context.Context, req *api.WaitLearnerRequest) (*api.WaitLearnerResponse, error) {
		leaderCalls.Add(1)
		if req.GetId() != "node4" {
			t.Errorf("request ID = %q", req.GetId())
		}
		return &api.WaitLearnerResponse{Id: req.GetId(), Term: 7, TargetIndex: 10, MatchIndex: 12}, nil
	}})
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	response, err := client.WaitLearner(ctx, "node4")
	if err != nil || response.GetId() != "node4" || response.GetTerm() != 7 || response.GetTargetIndex() != 10 || response.GetMatchIndex() != 12 {
		t.Fatalf("wait = %v, %v", response, err)
	}
	if followerCalls.Load() != 1 || leaderCalls.Load() != 1 || client.initialTarget() != "leader" {
		t.Fatalf("calls follower=%d leader=%d cached=%q", followerCalls.Load(), leaderCalls.Load(), client.initialTarget())
	}
}

func TestAdminClientWaitLearnerDoesNotRetryInterruptedWait(t *testing.T) {
	for _, code := range []codes.Code{codes.Aborted, codes.Unavailable, codes.FailedPrecondition, codes.NotFound, codes.InvalidArgument, codes.DeadlineExceeded, codes.Canceled} {
		t.Run(code.String(), func(t *testing.T) {
			client, err := NewClusterClient([]string{"leader", "other"})
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			var calls atomic.Int32
			cacheTestAdmin(t, client, "leader", &testAdminService{wait: func(context.Context, *api.WaitLearnerRequest) (*api.WaitLearnerResponse, error) {
				calls.Add(1)
				return nil, status.Error(code, "wait interrupted or rejected")
			}})
			cacheTestAdmin(t, client, "other", &testAdminService{wait: func(context.Context, *api.WaitLearnerRequest) (*api.WaitLearnerResponse, error) {
				calls.Add(1)
				return &api.WaitLearnerResponse{}, nil
			}})
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			_, err = client.WaitLearner(ctx, "node4")
			if status.Code(err) != code || calls.Load() != 1 {
				t.Fatalf("error=%v calls=%d", err, calls.Load())
			}
		})
	}
}

func TestAdminClientWaitLearnerDeadlineAndCancellation(t *testing.T) {
	client, err := NewClusterClient([]string{"leader"})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	var calls atomic.Int32
	cacheTestAdmin(t, client, "leader", &testAdminService{wait: func(ctx context.Context, _ *api.WaitLearnerRequest) (*api.WaitLearnerResponse, error) {
		calls.Add(1)
		<-ctx.Done()
		return nil, status.FromContextError(ctx.Err()).Err()
	}})
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	_, err = client.WaitLearner(ctx, "node4")
	if status.Code(err) != codes.DeadlineExceeded || calls.Load() != 1 {
		t.Fatalf("error=%v calls=%d", err, calls.Load())
	}
	canceled, stop := context.WithCancel(t.Context())
	stop()
	_, err = client.WaitLearner(canceled, "node4")
	if !errors.Is(err, context.Canceled) || calls.Load() != 1 {
		t.Fatalf("canceled error=%v calls=%d", err, calls.Load())
	}
}

func TestAdminClientWaitLearnerRedirectsBounded(t *testing.T) {
	client, err := NewClusterClient([]string{"follower"})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	var calls atomic.Int32
	cacheTestAdmin(t, client, "follower", &testAdminService{wait: func(ctx context.Context, _ *api.WaitLearnerRequest) (*api.WaitLearnerResponse, error) {
		calls.Add(1)
		_ = grpc.SetHeader(ctx, metadata.Pairs("arbiterdb-error", "not-leader", "arbiterdb-leader-address", "follower"))
		return nil, status.Error(codes.FailedPrecondition, "stale redirect")
	}})
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	_, err = client.WaitLearner(ctx, "node4")
	if !errors.Is(err, ErrLeaderUnavailable) || calls.Load() != 3 {
		t.Fatalf("error=%v calls=%d", err, calls.Load())
	}
}

func TestAdminClientPromoteLearnerFollowsRedirectAndIsIdempotent(t *testing.T) {
	client, err := NewClusterClient([]string{"follower"})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	var followerCalls, leaderCalls atomic.Int32
	cacheTestAdmin(t, client, "follower", &testAdminService{promote: func(ctx context.Context, _ *api.PromoteLearnerRequest) (*api.PromoteLearnerResponse, error) {
		followerCalls.Add(1)
		_ = grpc.SetHeader(ctx, metadata.Pairs("arbiterdb-error", "not-leader", "arbiterdb-leader-address", "leader"))
		return nil, status.Error(codes.FailedPrecondition, "not leader")
	}})
	cacheTestAdmin(t, client, "leader", &testAdminService{promote: func(_ context.Context, req *api.PromoteLearnerRequest) (*api.PromoteLearnerResponse, error) {
		leaderCalls.Add(1)
		if req.GetId() != "node4" {
			t.Errorf("promotion ID = %q", req.GetId())
		}
		return &api.PromoteLearnerResponse{Success: true}, nil
	}})
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := client.PromoteLearner(ctx, "node4"); err != nil {
		t.Fatal(err)
	}
	if followerCalls.Load() != 1 || leaderCalls.Load() != 1 || client.initialTarget() != "leader" {
		t.Fatalf("calls follower=%d leader=%d cached=%q", followerCalls.Load(), leaderCalls.Load(), client.initialTarget())
	}
}

func TestAdminClientListMembersKeepsLeaderCache(t *testing.T) {
	client, err := NewClusterClient([]string{"follower", "leader"})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	client.setLeader("leader")
	cacheTestAdmin(t, client, "follower", &testAdminService{list: func(context.Context) (*api.ListMembersResponse, error) {
		return &api.ListMembersResponse{SelfId: "follower", Term: 7, Members: []*api.Member{{Id: "node4", Role: "learner"}}}, nil
	}})
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	response, err := client.ListMembers(ctx)
	if err != nil || response.GetSelfId() != "follower" || response.GetIsLeader() || response.GetMembers()[0].GetProgressKnown() || client.initialTarget() != "leader" {
		t.Fatalf("members=%v error=%v cached=%q", response, err, client.initialTarget())
	}
}

// A leader's FailedPrecondition without the not-leader header is a real
// rejection: return it after one call instead of retrying every node (#18).
func TestAdminClientPromoteLearnerReturnsRejectionWithoutRetry(t *testing.T) {
	client, err := NewClusterClient([]string{"leader", "other"})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	var calls atomic.Int32
	reject := &testAdminService{promote: func(context.Context, *api.PromoteLearnerRequest) (*api.PromoteLearnerResponse, error) {
		calls.Add(1)
		return nil, status.Error(codes.FailedPrecondition, "member is not a learner")
	}}
	cacheTestAdmin(t, client, "leader", reject)
	cacheTestAdmin(t, client, "other", reject)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	err = client.PromoteLearner(ctx, "node2")
	if status.Code(err) != codes.FailedPrecondition || status.Convert(err).Message() != "member is not a learner" || calls.Load() != 1 {
		t.Fatalf("error=%v calls=%d, want the rejection after 1 call", err, calls.Load())
	}
}

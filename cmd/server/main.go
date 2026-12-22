// Command arbiterdb-server runs one ArbiterDB node: the Raft core, the
// durable KV state machine, and the client, Raft, and admin gRPC services.
package main

import (
	"cmp"
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"github.com/itxkarthik/arbiterdb/api"
	"github.com/itxkarthik/arbiterdb/config"
	"github.com/itxkarthik/arbiterdb/internal/kv"
	"github.com/itxkarthik/arbiterdb/internal/raft"
	"github.com/itxkarthik/arbiterdb/internal/snapshot"
	"github.com/itxkarthik/arbiterdb/internal/statemachine"
	"github.com/itxkarthik/arbiterdb/internal/transport"
	"github.com/itxkarthik/arbiterdb/internal/wal"
	"google.golang.org/grpc"
)

// version is stamped by release builds with -ldflags "-X main.version=...".
var version = "dev"

func main() {
	configPath := flag.String("config", "", "path to node configuration")
	printVersion := flag.Bool("version", false, "print the version and exit")
	flag.Parse()
	if *printVersion {
		fmt.Println("arbiterdb-server", version)
		return
	}
	if *configPath == "" {
		log.Fatal("--config is required")
	}

	cfg, err := config.Load(*configPath)
	if err != nil {
		log.Fatal(err)
	}
	if err := run(*cfg); err != nil {
		log.Fatal(err)
	}
}

func run(cfg config.NodeConfig) error {
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	serverLog := logger.With("node", cfg.NodeID)
	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		return fmt.Errorf("create data directory: %w", err)
	}

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	store := kv.NewStore()
	machineWAL := wal.NewWAL(filepath.Join(cfg.DataDir, "wal.log"))
	defer machineWAL.Close()
	machine := statemachine.NewKVStateMachine(store, machineWAL)
	snapshotStore, err := snapshot.NewFileStore(filepath.Join(cfg.DataDir, "snapshot"))
	if err != nil {
		return fmt.Errorf("create snapshot store: %w", err)
	}
	lastIncludedIndex := uint64(0)
	var snapshotMetadata snapshot.Metadata
	var snapshotLearners []byte
	var snapshotVoterConfiguration, snapshotPeers []byte
	if savedSnapshot, err := snapshotStore.Load(); err == nil {
		if err := machine.RestoreSnapshot(savedSnapshot.Data); err != nil {
			return fmt.Errorf("restore state-machine snapshot: %w", err)
		}
		lastIncludedIndex = savedSnapshot.Metadata.LastIncludedIndex
		snapshotMetadata = savedSnapshot.Metadata
		snapshotLearners = savedSnapshot.LearnerRecords
		snapshotVoterConfiguration = savedSnapshot.VoterConfiguration
		snapshotPeers = savedSnapshot.Peers
	} else if !errors.Is(err, snapshot.ErrNotFound) {
		return fmt.Errorf("load snapshot: %w", err)
	}
	if err := machine.RecoverAfter(lastIncludedIndex); err != nil {
		return fmt.Errorf("recover state machine: %w", err)
	}

	storage, err := raft.NewFileStorage(filepath.Join(cfg.DataDir, "raft"))
	if err != nil {
		return fmt.Errorf("create Raft storage: %w", err)
	}
	// A late write after Close reopens the file, so shutdown order is safe.
	defer storage.Close()
	if snapshotMetadata.LastIncludedIndex > 0 {
		if err := storage.ReconcileSnapshot(snapshotMetadata); err != nil {
			return fmt.Errorf("reconcile Raft storage with snapshot: %w", err)
		}
	}
	peers := make([]raft.Peer, 0, len(cfg.Peers))
	// Raft dials Raft addresses; redirects always name client (or admin) ports.
	leaderAddresses := map[string]string{cfg.NodeID: cfg.Address}
	adminAddresses := map[string]string{cfg.NodeID: cmp.Or(cfg.AdminAddress, cfg.Address)}
	for _, peer := range cfg.Peers {
		peers = append(peers, raft.Peer{ID: peer.ID, Address: cmp.Or(peer.RaftAddress, peer.Address), Role: raft.MemberRole(peer.Role)})
		leaderAddresses[peer.ID] = peer.Address
		adminAddresses[peer.ID] = cmp.Or(peer.AdminAddress, peer.Address)
	}
	var raftDialOptions []grpc.DialOption
	raftServerOptions := []grpc.ServerOption{grpc.MaxRecvMsgSize(transport.MaxRaftMessageBytes)}
	if cfg.TLS != nil {
		serverCredentials, clientCredentials, err := transport.PeerTLS(cfg.TLS.CertFile, cfg.TLS.KeyFile, cfg.TLS.CAFile)
		if err != nil {
			return err
		}
		raftDialOptions = append(raftDialOptions, grpc.WithTransportCredentials(clientCredentials))
		raftServerOptions = append(raftServerOptions, grpc.Creds(serverCredentials))
	}

	applyCh := make(chan raft.ApplyMsg, 128)
	appliedCh := make(chan raft.AppliedMsg, 128)
	snapshotRequestCh := make(chan raft.SnapshotRequest, 1)
	snapshotApplyCh := make(chan raft.SnapshotApplyMsg, 1)
	raftTransport := transport.NewGRPCRaftTransport(raftDialOptions...)
	defer raftTransport.Close()
	node, err := raft.NewNodeWithRaftTransportMembership(cfg.NodeID, raft.MemberRole(cfg.Role), peers, storage, raftTransport, applyCh, appliedCh)
	if err != nil {
		return fmt.Errorf("create Raft node: %w", err)
	}
	if err := node.RestoreSnapshotLearners(snapshotLearners, lastIncludedIndex); err != nil {
		return fmt.Errorf("restore snapshot learners: %w", err)
	}
	if err := node.RestoreSnapshotVoterConfiguration(snapshotVoterConfiguration, lastIncludedIndex); err != nil {
		return fmt.Errorf("restore snapshot voter configuration: %w", err)
	}
	if err := node.RestoreSnapshotPeers(snapshotPeers, lastIncludedIndex); err != nil {
		return fmt.Errorf("restore snapshot peers: %w", err)
	}
	node.SetLogger(logger)
	node.SetLeaderAddresses(leaderAddresses)
	node.SetSnapshotStore(snapshotStore)
	node.SetSnapshotRequestChannel(snapshotRequestCh)
	node.SetSnapshotApplyChannel(snapshotApplyCh)
	node.SetSnapshotThreshold(cfg.SnapshotThreshold)

	go runStateMachine(ctx, serverLog, machine, applyCh, appliedCh, snapshotRequestCh, snapshotApplyCh)

	// Client, Raft and admin services each get their own server when their
	// address is configured, and otherwise share the client server.
	clientOptions := []grpc.ServerOption{grpc.ChainUnaryInterceptor(transport.AdminTokenInterceptor(cfg.AdminToken))}
	if cfg.ClientTLS != nil {
		credentials, err := transport.ServerTLS(cfg.ClientTLS.CertFile, cfg.ClientTLS.KeyFile)
		if err != nil {
			return err
		}
		clientOptions = append(clientOptions, grpc.Creds(credentials))
	}
	clientServer := grpc.NewServer(append(clientOptions, grpc.MaxRecvMsgSize(transport.MaxRaftMessageBytes))...)
	api.RegisterKVServiceServer(clientServer, transport.NewGRPCServer(store, node))
	type binding struct {
		address string
		server  *grpc.Server
	}
	bindings := []binding{{cfg.Address, clientServer}}
	raftServer, adminServer := clientServer, clientServer
	if cfg.RaftAddress != "" {
		raftServer = grpc.NewServer(raftServerOptions...)
		bindings = append(bindings, binding{cfg.RaftAddress, raftServer})
	}
	if cfg.AdminAddress != "" {
		adminServer = grpc.NewServer(clientOptions...)
		bindings = append(bindings, binding{cfg.AdminAddress, adminServer})
	}
	raftService := transport.NewRaftGRPCServer(node)
	if err := raftService.SetSnapshotSpoolDir(filepath.Join(cfg.DataDir, "snapshot")); err != nil {
		return err
	}
	api.RegisterRaftServiceServer(raftServer, raftService)
	admin := transport.NewAdminGRPCServer(node)
	admin.SetAdminAddresses(adminAddresses)
	api.RegisterAdminServiceServer(adminServer, admin)

	listeners := make([]net.Listener, len(bindings))
	for i, bound := range bindings {
		listener, err := net.Listen("tcp", bound.address)
		if err != nil {
			return fmt.Errorf("listen on %s: %w", bound.address, err)
		}
		defer listener.Close()
		listeners[i] = listener
	}

	var metricsListener net.Listener
	var metricsServer *http.Server
	if cfg.MetricsAddress != "" {
		metricsListener, err = net.Listen("tcp", cfg.MetricsAddress)
		if err != nil {
			return fmt.Errorf("listen for metrics on %s: %w", cfg.MetricsAddress, err)
		}
		defer metricsListener.Close()
		metricsServer = &http.Server{
			Handler:           transport.NewMetricsHandler(node),
			ReadHeaderTimeout: 2 * time.Second,
		}
	}

	runErr := make(chan error, 1)
	go func() {
		err := node.Run(ctx)
		cancel() // a failed node also stops the servers (fail-stop)
		runErr <- err
	}()
	if metricsServer != nil {
		go func() {
			if err := metricsServer.Serve(metricsListener); err != nil && !errors.Is(err, http.ErrServerClosed) {
				serverLog.Warn("metrics_server_failed", "error", err)
			}
		}()
	}
	go func() {
		<-ctx.Done()
		var stopping sync.WaitGroup
		for _, bound := range bindings {
			stopping.Go(bound.server.GracefulStop)
		}
		stopped := make(chan struct{})
		go func() {
			stopping.Wait()
			close(stopped)
		}()
		select {
		case <-stopped:
		case <-time.After(shutdownTimeout):
			for _, bound := range bindings {
				bound.server.Stop() // close RPCs that did not finish in time
			}
		}
		if metricsServer != nil {
			shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer shutdownCancel()
			_ = metricsServer.Shutdown(shutdownCtx)
		}
	}()

	serveErr := make(chan error, len(bindings))
	var serving sync.WaitGroup
	for i, bound := range bindings {
		serving.Go(func() {
			if err := bound.server.Serve(listeners[i]); err != nil && ctx.Err() == nil {
				serveErr <- fmt.Errorf("serve %s: %w", bound.address, err)
				cancel()
			}
		})
	}
	if cfg.AdminToken == "" {
		serverLog.Warn("admin_unauthenticated", "detail", "set admin_token to require a bearer token")
	} else if cfg.ClientTLS == nil {
		serverLog.Warn("admin_token_plaintext", "detail", "set client_tls so the admin token is not sent in plaintext")
	}
	serverLog.Info("started", "address", cfg.Address, "raft_address", cmp.Or(cfg.RaftAddress, cfg.Address),
		"admin_address", cmp.Or(cfg.AdminAddress, cfg.Address), "metrics_address", cfg.MetricsAddress, "peer_tls", cfg.TLS != nil, "client_tls", cfg.ClientTLS != nil)
	serving.Wait()
	// Wait for Raft to stop writing before the deferred closes run.
	nodeErr := <-runErr
	select {
	case err := <-serveErr:
		return err
	default:
	}
	if nodeErr != nil {
		return fmt.Errorf("raft node stopped: %w", nodeErr)
	}
	return nil
}

// shutdownTimeout bounds GracefulStop so a stuck RPC cannot keep the process
// alive until the supervisor sends SIGKILL.
const shutdownTimeout = 5 * time.Second

func runStateMachine(ctx context.Context, serverLog *slog.Logger, machine *statemachine.KVStateMachine, applyCh <-chan raft.ApplyMsg, appliedCh chan<- raft.AppliedMsg, snapshotRequests <-chan raft.SnapshotRequest, snapshotApplies <-chan raft.SnapshotApplyMsg) {
	for {
		select {
		case <-ctx.Done():
			return
		case msg := <-applyCh:
			err := machine.ApplyAt(msg.Index, msg.Term, msg.Command)
			select {
			case <-ctx.Done():
				return
			case appliedCh <- raft.AppliedMsg{Index: msg.Index, Term: msg.Term, Err: err}:
			}
		case request := <-snapshotRequests:
			var data []byte
			var err error
			// Compare with the machine itself: after a restart Raft replays
			// entries the machine already applied, and a snapshot labelled with
			// the lower index would hold later state.
			if applied := machine.AppliedIndex(); request.Index != applied {
				err = fmt.Errorf("snapshot requested at index %d while state machine is at %d", request.Index, applied)
			} else {
				data, err = machine.Snapshot()
			}
			select {
			case <-ctx.Done():
				return
			case request.Result <- raft.SnapshotResult{Data: data, Err: err}:
			}
			if err != nil || request.Persisted == nil {
				continue
			}
			// Raft pauses applies while it saves, so nothing races the rewrite.
			select {
			case <-ctx.Done():
				return
			case saveErr := <-request.Persisted:
				if saveErr == nil {
					if err := machine.CompactWAL(request.Index); err != nil {
						serverLog.Warn("wal_compaction_failed", "index", request.Index, "error", err)
					}
				}
			}
		case request := <-snapshotApplies:
			err := machine.InstallSnapshot(request.LastIncludedIndex, request.Data)
			select {
			case <-ctx.Done():
				return
			case request.Result <- err:
			}
		}
	}
}

// Command arbiterdb-server runs one ArbiterDB node: the Raft core, the
// durable KV state machine, and the client, Raft, and admin gRPC services.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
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

func main() {
	configPath := flag.String("config", "", "path to node configuration")
	flag.Parse()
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
	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		return fmt.Errorf("create data directory: %w", err)
	}

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	store := kv.NewStore()
	machine := statemachine.NewKVStateMachine(store, wal.NewWAL(filepath.Join(cfg.DataDir, "wal.log")))
	snapshotStore, err := snapshot.NewFileStore(filepath.Join(cfg.DataDir, "snapshot"))
	if err != nil {
		return fmt.Errorf("create snapshot store: %w", err)
	}
	lastIncludedIndex := uint64(0)
	var snapshotMetadata snapshot.Metadata
	var snapshotLearners []byte
	var snapshotVoterConfiguration []byte
	if savedSnapshot, err := snapshotStore.Load(); err == nil {
		if err := machine.RestoreSnapshot(savedSnapshot.Data); err != nil {
			return fmt.Errorf("restore state-machine snapshot: %w", err)
		}
		lastIncludedIndex = savedSnapshot.Metadata.LastIncludedIndex
		snapshotMetadata = savedSnapshot.Metadata
		snapshotLearners = savedSnapshot.LearnerRecords
		snapshotVoterConfiguration = savedSnapshot.VoterConfiguration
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
	if snapshotMetadata.LastIncludedIndex > 0 {
		if err := storage.ReconcileSnapshot(snapshotMetadata); err != nil {
			return fmt.Errorf("reconcile Raft storage with snapshot: %w", err)
		}
	}
	peers := make([]raft.Peer, 0, len(cfg.Peers))
	leaderAddresses := map[string]string{cfg.NodeID: cfg.Address}
	for _, peer := range cfg.Peers {
		peers = append(peers, raft.Peer{ID: peer.ID, Address: peer.Address, Role: raft.MemberRole(peer.Role)})
		leaderAddresses[peer.ID] = peer.Address
	}

	applyCh := make(chan raft.ApplyMsg, 128)
	appliedCh := make(chan raft.AppliedMsg, 128)
	snapshotRequestCh := make(chan raft.SnapshotRequest, 1)
	snapshotApplyCh := make(chan raft.SnapshotApplyMsg, 1)
	raftTransport := transport.NewGRPCRaftTransport()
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
	node.SetLogger(log.Default())
	node.SetLeaderAddresses(leaderAddresses)
	node.SetSnapshotStore(snapshotStore)
	node.SetSnapshotRequestChannel(snapshotRequestCh)
	node.SetSnapshotApplyChannel(snapshotApplyCh)
	node.SetSnapshotThreshold(cfg.SnapshotThreshold)

	go runStateMachine(ctx, machine, applyCh, appliedCh, snapshotRequestCh, snapshotApplyCh, node.LastApplied())

	listener, err := net.Listen("tcp", cfg.Address)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", cfg.Address, err)
	}
	defer listener.Close()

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

	server := grpc.NewServer(grpc.MaxRecvMsgSize(transport.MaxRaftMessageBytes))
	api.RegisterKVServiceServer(server, transport.NewGRPCServer(store, node))
	api.RegisterRaftServiceServer(server, transport.NewRaftGRPCServer(node))
	api.RegisterAdminServiceServer(server, transport.NewAdminGRPCServer(node))
	runErr := make(chan error, 1)
	go func() {
		err := node.Run(ctx)
		cancel() // a failed node also stops the servers (fail-stop)
		runErr <- err
	}()
	if metricsServer != nil {
		go func() {
			if err := metricsServer.Serve(metricsListener); err != nil && !errors.Is(err, http.ErrServerClosed) {
				log.Printf("node=%s event=metrics_server_failed error=%q", cfg.NodeID, err)
			}
		}()
	}
	go func() {
		<-ctx.Done()
		stopped := make(chan struct{})
		go func() {
			server.GracefulStop()
			close(stopped)
		}()
		select {
		case <-stopped:
		case <-time.After(shutdownTimeout):
			server.Stop() // close RPCs that did not finish in time
		}
		if metricsServer != nil {
			shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer shutdownCancel()
			_ = metricsServer.Shutdown(shutdownCtx)
		}
	}()

	log.Printf("node=%s address=%s metrics_address=%s event=started", cfg.NodeID, cfg.Address, cfg.MetricsAddress)
	if err := server.Serve(listener); err != nil && ctx.Err() == nil {
		cancel()
		<-runErr
		return fmt.Errorf("serve: %w", err)
	}
	// Wait for Raft to stop writing before the deferred closes run.
	if err := <-runErr; err != nil {
		return fmt.Errorf("raft node stopped: %w", err)
	}
	return nil
}

// shutdownTimeout bounds GracefulStop so a stuck RPC cannot keep the process
// alive until the supervisor sends SIGKILL.
const shutdownTimeout = 5 * time.Second

func runStateMachine(ctx context.Context, machine *statemachine.KVStateMachine, applyCh <-chan raft.ApplyMsg, appliedCh chan<- raft.AppliedMsg, snapshotRequests <-chan raft.SnapshotRequest, snapshotApplies <-chan raft.SnapshotApplyMsg, appliedIndex uint64) {
	for {
		select {
		case <-ctx.Done():
			return
		case msg := <-applyCh:
			err := machine.ApplyAt(msg.Index, msg.Term, msg.Command)
			if err == nil {
				// An entry already covered by an installed snapshot is skipped by
				// ApplyAt and must not move the worker's index backwards.
				appliedIndex = max(appliedIndex, msg.Index)
			}
			select {
			case <-ctx.Done():
				return
			case appliedCh <- raft.AppliedMsg{Index: msg.Index, Term: msg.Term, Err: err}:
			}
		case request := <-snapshotRequests:
			var data []byte
			var err error
			if request.Index != appliedIndex {
				err = fmt.Errorf("snapshot requested at index %d while state machine is at %d", request.Index, appliedIndex)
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
						log.Printf("event=wal_compaction_failed index=%d error=%q", request.Index, err)
					}
				}
			}
		case request := <-snapshotApplies:
			err := machine.InstallSnapshot(request.LastIncludedIndex, request.Data)
			if err == nil {
				// A skipped (older) install must not move the index backwards.
				appliedIndex = machine.AppliedIndex()
			}
			select {
			case <-ctx.Done():
				return
			case request.Result <- err:
			}
		}
	}
}

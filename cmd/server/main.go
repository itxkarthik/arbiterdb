package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	"github.com/itxkarthik/arbiterdb/api"
	"github.com/itxkarthik/arbiterdb/config"
	"github.com/itxkarthik/arbiterdb/internal/kv"
	"github.com/itxkarthik/arbiterdb/internal/raft"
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
	if err := machine.Recover(); err != nil {
		return fmt.Errorf("recover state machine: %w", err)
	}

	storage, err := raft.NewFileStorage(filepath.Join(cfg.DataDir, "raft"))
	if err != nil {
		return fmt.Errorf("create Raft storage: %w", err)
	}
	peers := make([]string, 0, len(cfg.Peers))
	leaderAddresses := map[string]string{cfg.NodeID: cfg.Address}
	for _, peer := range cfg.Peers {
		peers = append(peers, peer.Address)
		leaderAddresses[peer.ID] = peer.Address
	}

	applyCh := make(chan raft.ApplyMsg, 128)
	appliedCh := make(chan raft.AppliedMsg, 128)
	raftTransport := transport.NewGRPCVoteTransport()
	defer raftTransport.Close()
	node, err := raft.NewNodeWithRaftTransport(cfg.NodeID, peers, storage, raftTransport, applyCh, appliedCh)
	if err != nil {
		return fmt.Errorf("create Raft node: %w", err)
	}
	node.SetLeaderAddresses(leaderAddresses)

	go runStateMachine(ctx, machine, applyCh, appliedCh)

	listener, err := net.Listen("tcp", cfg.Address)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", cfg.Address, err)
	}
	defer listener.Close()

	server := grpc.NewServer()
	api.RegisterKVServiceServer(server, transport.NewGRPCServer(store, node))
	api.RegisterRaftServiceServer(server, transport.NewRaftGRPCServer(node))
	go node.Run(ctx)
	go func() {
		<-ctx.Done()
		server.GracefulStop()
	}()

	log.Printf("node=%s address=%s event=started", cfg.NodeID, cfg.Address)
	if err := server.Serve(listener); err != nil && ctx.Err() == nil {
		return fmt.Errorf("serve: %w", err)
	}
	return nil
}

func runStateMachine(ctx context.Context, machine *statemachine.KVStateMachine, applyCh <-chan raft.ApplyMsg, appliedCh chan<- raft.AppliedMsg) {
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
		}
	}
}

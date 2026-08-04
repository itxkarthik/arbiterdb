package main

import (
	"context"
	"log"
	"net"

	"github.com/itxkarthik/arbiterdb/api"
	"github.com/itxkarthik/arbiterdb/internal/kv"
	"github.com/itxkarthik/arbiterdb/internal/raft"
	"github.com/itxkarthik/arbiterdb/internal/statemachine"
	"github.com/itxkarthik/arbiterdb/internal/transport"
	"github.com/itxkarthik/arbiterdb/internal/wal"
	"google.golang.org/grpc"
)

func main() {
	store := kv.NewStore()
	walLog := wal.NewWAL("data/wal.log")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	machine := statemachine.NewKVStateMachine(store, walLog)
	if err := machine.Recover(); err != nil {
		log.Fatal("failed to recover state: ", err)
	}

	raftTransport := transport.NewGRPCVoteTransport()
	defer raftTransport.Close()

	//Temporary single-node conf
	nodeID := "node1"
	peerAddresses := []string{}

	storage, err := raft.NewFileStorage("data/raft")
	if err != nil {
		log.Fatal("failed to create Raft storage: ", err)
	}
	applyCh := make(chan raft.ApplyMsg, 128)
	raftNode, err := raft.NewNodeWithRaftTransport(nodeID, peerAddresses, storage, raftTransport, applyCh)
	if err != nil {
		log.Fatal("failed to restore Raft storage: ", err)
	}

	if err := raftNode.SetStateMachine(machine); err != nil {
		log.Fatal("failed to set state machine: ", err)
	}

	kvServer := transport.NewGRPCServer(store, raftNode)
	raftService := transport.NewRaftGRPCServer(raftNode)

	listener, err := net.Listen("tcp", "localhost:8080")
	if err != nil {
		log.Fatal("failed to listen: ", err)
	}
	defer listener.Close()

	grpcServer := grpc.NewServer()

	api.RegisterKVServiceServer(grpcServer, kvServer)
	api.RegisterRaftServiceServer(grpcServer, raftService)

	go raftNode.Run(ctx)

	log.Println("gRPC server is listening on port 8080")

	if err := grpcServer.Serve(listener); err != nil {
		log.Fatal("failed to serve: ", err)
	}
}

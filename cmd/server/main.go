package main

import (
	"log"
	"net"

	"github.com/itxkarthik/arbiterdb/api"
	"github.com/itxkarthik/arbiterdb/internal/kv"
	"github.com/itxkarthik/arbiterdb/internal/transport"
	"github.com/itxkarthik/arbiterdb/internal/wal"
	"google.golang.org/grpc"
)

func main() {
	store := kv.NewStore()
	walLog := wal.NewWAL("data/wal.log")
	
	kvServer := transport.NewGRPCServer(store, walLog)

	if err := kvServer.Recover(); err != nil {
		log.Fatal("failed to recover state: ", err)
	}
	
	listener, err := net.Listen("tcp", "localhost:8080")
	if err != nil {
		log.Fatal("failed to listen: ", err)
	}
	defer listener.Close()

	grpcServer := grpc.NewServer()

	api.RegisterKVServiceServer(grpcServer, kvServer)
	
	log.Println("gRPC server is listening on port 8080")

	if err := grpcServer.Serve(listener); err != nil {
		log.Fatal("failed to serve: ", err)
	}
}
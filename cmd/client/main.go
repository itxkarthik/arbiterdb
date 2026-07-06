package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"github.com/itxkarthik/arbiterdb/internal/transport"
	"google.golang.org/grpc/status"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	// go run cmd/client/main.go PUT x 10
	args := os.Args[1:]

	if err := validateCommand(args); err != nil {
		return err
	}

	client, err := transport.NewGRPCClient("localhost:8080")
	if err != nil {
		return err
	}
	defer client.Close()

	ctx, cancel := context.WithTimeout(
		context.Background(),
		3*time.Second,
	)
	defer cancel()

	switch strings.ToUpper(args[0]) {
	case "PUT":
		success, err := client.Put(ctx, args[1], args[2])
		if err != nil {
			return formatRPCError(err)
		}
		if !success {
			return fmt.Errorf("PUT operation failed")
		}
		fmt.Println("PUT operation succeeded")
	case "GET":
		value, exists, err := client.Get(ctx, args[1])
		if err != nil {
			return formatRPCError(err)
		}
		if !exists {
			fmt.Println("NOT_FOUND")
			return nil
		}
		fmt.Println("value:", value)
	case "DELETE":
		success, err := client.Delete(ctx, args[1])
		if err != nil {
			return formatRPCError(err)
		}
		if !success {
			return fmt.Errorf("DELETE operation failed")
		}
		fmt.Println("DELETE operation succeeded")
	default:
		return fmt.Errorf("unknown command: %s", args[0])
	}
	return nil
}

func validateCommand(args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("usage: client PUT key value | GET key | DELETE key")
	}

	switch strings.ToUpper(args[0]) {
	case "PUT":
		if len(args) != 3 {
			return fmt.Errorf("usage: client PUT key value")
		}
	case "GET":
		if len(args) != 2 {
			return fmt.Errorf("usage: client GET key")
		}
	case "DELETE":
		if len(args) != 2 {
			return fmt.Errorf("usage: client DELETE key")
		}
	default:
		return fmt.Errorf("unknown command: %s", args[0])
	}
	return nil
}

func formatRPCError(err error) error {
	grpcStatus, ok := status.FromError(err)
	if !ok {
		return err
	}

	return fmt.Errorf("RPC failed: %s: %s", grpcStatus.Code(), grpcStatus.Message())
}
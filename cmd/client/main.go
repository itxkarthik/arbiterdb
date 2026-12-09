// Command arbiterdb is the cluster-aware command-line client for ArbiterDB.
// It locates the leader, follows redirects, and retries writes with a stable
// request ID.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"github.com/itxkarthik/arbiterdb/internal/transport"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	flags := flag.NewFlagSet("client", flag.ContinueOnError)
	nodesFlag := flags.String("nodes", "localhost:8080", "comma-separated node addresses (admin addresses for admin commands)")
	tokenFlag := flags.String("token", os.Getenv("ARBITERDB_ADMIN_TOKEN"), "admin bearer token (default $ARBITERDB_ADMIN_TOKEN)")
	if err := flags.Parse(os.Args[1:]); err != nil {
		return err
	}

	nodes, err := parseNodes(*nodesFlag)
	if err != nil {
		return err
	}
	args := flags.Args()
	if err := validateCommand(args); err != nil {
		return err
	}

	timeout := 3 * time.Second
	var learnerID string
	if strings.EqualFold(args[0], "WAIT-LEARNER") || strings.EqualFold(args[0], "PROMOTE-LEARNER") || strings.EqualFold(args[0], "REMOVE-MEMBER") {
		learnerID, timeout, err = parseLearnerCommand(args[1:], strings.ToUpper(args[0]))
		if err != nil {
			return err
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	// The client port is plaintext, so KV calls must never carry the token.
	if *tokenFlag != "" && isAdminCommand(args[0]) {
		ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+*tokenFlag)
	}

	switch strings.ToUpper(args[0]) {
	case "PUT":
		client, err := transport.NewClusterClient(nodes)
		if err != nil {
			return err
		}
		defer client.Close()

		success, err := client.Put(ctx, args[1], args[2])
		if err != nil {
			return formatRPCError(err)
		}
		if !success {
			return fmt.Errorf("PUT operation failed")
		}
		fmt.Println("PUT operation succeeded")
	case "GET":
		client, err := transport.NewClusterClient(nodes)
		if err != nil {
			return err
		}
		defer client.Close()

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
		client, err := transport.NewClusterClient(nodes)
		if err != nil {
			return err
		}
		defer client.Close()

		success, err := client.Delete(ctx, args[1])
		if err != nil {
			return formatRPCError(err)
		}
		if !success {
			return fmt.Errorf("DELETE operation failed")
		}
		fmt.Println("DELETE operation succeeded")
	case "STATUS":
		return printStatus(ctx, nodes)
	case "MEMBERS":
		client, err := transport.NewClusterClient(nodes)
		if err != nil {
			return err
		}
		defer client.Close()

		response, err := client.ListMembers(ctx)
		if err != nil {
			return formatRPCError(err)
		}
		fmt.Printf("self_id=%s self_role=%s is_leader=%t term=%d commit_index=%d progress_scope=leader-local-only\n", response.GetSelfId(), response.GetSelfRole(), response.GetIsLeader(), response.GetTerm(), response.GetCommitIndex())
		for _, member := range response.GetMembers() {
			fmt.Printf("id=%s address=%s role=%s", member.GetId(), member.GetAddress(), member.GetRole())
			if !member.GetProgressKnown() {
				fmt.Println(" progress=unknown match_index=unknown replication_lag=unknown ready=unknown")
				continue
			}
			fmt.Printf(" progress=known match_index=%d replication_lag=%d ready=%t\n", member.GetMatchIndex(), member.GetReplicationLag(), member.GetReady())
		}
	case "WAIT-LEARNER":
		client, err := transport.NewClusterClient(nodes)
		if err != nil {
			return err
		}
		defer client.Close()
		response, err := client.WaitLearner(ctx, learnerID)
		if err != nil {
			return formatRPCError(err)
		}
		fmt.Printf("id=%s term=%d target_index=%d match_index=%d\n", response.GetId(), response.GetTerm(), response.GetTargetIndex(), response.GetMatchIndex())
	case "PROMOTE-LEARNER":
		client, err := transport.NewClusterClient(nodes)
		if err != nil {
			return err
		}
		defer client.Close()
		if err := client.PromoteLearner(ctx, learnerID); err != nil {
			return formatRPCError(err)
		}
		fmt.Println("PROMOTE-LEARNER operation succeeded")
	case "REMOVE-MEMBER":
		client, err := transport.NewClusterClient(nodes)
		if err != nil {
			return err
		}
		defer client.Close()
		if err := client.RemoveMember(ctx, learnerID); err != nil {
			return formatRPCError(err)
		}
		fmt.Println("REMOVE-MEMBER operation succeeded")
	case "ADD-LEARNER":
		client, err := transport.NewClusterClient(nodes)
		if err != nil {
			return err
		}
		defer client.Close()

		if err := client.AddLearner(ctx, args[1], args[2]); err != nil {
			return formatRPCError(err)
		}
		fmt.Println("ADD-LEARNER operation succeeded")
	default:
		return fmt.Errorf("unknown command: %s", args[0])
	}
	return nil
}

func parseNodes(value string) ([]string, error) {
	parts := strings.Split(value, ",")
	nodes := make([]string, 0, len(parts))
	for _, part := range parts {
		node := strings.TrimSpace(part)
		if node == "" {
			return nil, fmt.Errorf("node addresses cannot be empty")
		}
		nodes = append(nodes, node)
	}
	return nodes, nil
}

func printStatus(ctx context.Context, nodes []string) error {
	available := false
	for _, node := range nodes {
		client, err := transport.NewGRPCClient(node)
		if err != nil {
			fmt.Printf("node=%s unavailable: %v\n", node, err)
			continue
		}

		response, err := client.Status(ctx)
		closeErr := client.Close()
		if err != nil {
			fmt.Printf("node=%s unavailable: %v\n", node, formatRPCError(err))
			continue
		}
		if closeErr != nil {
			return closeErr
		}

		available = true
		fmt.Printf(
			"node=%s id=%s state=%s term=%d leader=%s commit=%d applied=%d\n",
			node,
			response.GetId(),
			response.GetState(),
			response.GetTerm(),
			response.GetLeaderId(),
			response.GetCommitIndex(),
			response.GetLastApplied(),
		)
	}
	if !available {
		return fmt.Errorf("no configured nodes are available")
	}
	return nil
}

func validateCommand(args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("usage: client [--nodes address[,address...]] [--token admin-token] PUT key value | GET key | DELETE key | STATUS | MEMBERS | ADD-LEARNER nodeID address | WAIT-LEARNER nodeID [--timeout 30s] | PROMOTE-LEARNER nodeID [--timeout 30s] | REMOVE-MEMBER nodeID [--timeout 30s]")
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
	case "STATUS", "MEMBERS":
		if len(args) != 1 {
			return fmt.Errorf("usage: client %s", strings.ToUpper(args[0]))
		}
	case "WAIT-LEARNER", "PROMOTE-LEARNER", "REMOVE-MEMBER":
		_, _, err := parseLearnerCommand(args[1:], strings.ToUpper(args[0]))
		return err
	case "ADD-LEARNER":
		if len(args) != 3 {
			return fmt.Errorf("usage: client ADD-LEARNER nodeID address")
		}
	default:
		return fmt.Errorf("unknown command: %s", args[0])
	}
	return nil
}

// The node ID precedes command-specific flags, unlike the global --nodes flag.
func parseLearnerCommand(args []string, command string) (string, time.Duration, error) {
	usage := fmt.Sprintf("usage: client %s nodeID [--timeout 30s]", command)
	if len(args) == 0 || strings.TrimSpace(args[0]) == "" || strings.HasPrefix(args[0], "-") {
		return "", 0, fmt.Errorf("%s", usage)
	}
	flags := flag.NewFlagSet("wait-learner", flag.ContinueOnError)
	timeout := flags.Duration("timeout", 30*time.Second, "overall command deadline, including routing; values above 30s do not extend the server's 30s wait cap")
	if err := flags.Parse(args[1:]); err != nil {
		return "", 0, err
	}
	if flags.NArg() != 0 {
		return "", 0, fmt.Errorf("%s", usage)
	}
	if *timeout <= 0 {
		return "", 0, fmt.Errorf("timeout must be positive")
	}
	return args[0], *timeout, nil
}

func formatRPCError(err error) error {
	grpcStatus, ok := status.FromError(err)
	if !ok {
		return err
	}

	return fmt.Errorf("RPC failed: %s: %s", grpcStatus.Code(), grpcStatus.Message())
}

// isAdminCommand reports whether command is served by the admin service.
func isAdminCommand(command string) bool {
	switch strings.ToUpper(command) {
	case "MEMBERS", "ADD-LEARNER", "WAIT-LEARNER", "PROMOTE-LEARNER", "REMOVE-MEMBER":
		return true
	}
	return false
}

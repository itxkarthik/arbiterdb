// Command arbiterdb is the cluster-aware command-line client for ArbiterDB.
// It locates the leader, follows redirects, and retries writes with a stable
// request ID.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"strings"
	"time"

	"github.com/itxkarthik/arbiterdb/api"
	"github.com/itxkarthik/arbiterdb/internal/transport"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// version is stamped by release builds with -ldflags "-X main.version=...".
var version = "dev"

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		log.Fatal(err)
	}
}

// run executes one CLI command; args excludes the program name.
func run(cliArgs []string, stdout io.Writer) error {
	flags := flag.NewFlagSet("client", flag.ContinueOnError)
	nodesFlag := flags.String("nodes", "localhost:8080", "comma-separated node addresses (admin addresses for admin commands)")
	tokenFlag := flags.String("token", os.Getenv("ARBITERDB_ADMIN_TOKEN"), "admin bearer token (default $ARBITERDB_ADMIN_TOKEN)")
	caFlag := flags.String("ca-file", os.Getenv("ARBITERDB_CA_FILE"), "CA certificate that signed the nodes' client_tls certificates; dials TLS when set (default $ARBITERDB_CA_FILE)")
	plaintextToken := flags.Bool("allow-plaintext-token", false, "send the admin token without TLS, for a trusted network")
	printVersion := flags.Bool("version", false, "print the version and exit")
	if err := flags.Parse(cliArgs); err != nil {
		return err
	}
	if *printVersion {
		fmt.Fprintln(stdout, "arbiterdb", version)
		return nil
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
	if isMembershipCommand(args[0]) {
		learnerID, timeout, err = parseLearnerCommand(args[1:], strings.ToUpper(args[0]))
		if err != nil {
			return err
		}
	}
	var dialOptions []grpc.DialOption
	if *caFlag != "" {
		credentials, err := transport.ClientTLS(*caFlag)
		if err != nil {
			return err
		}
		dialOptions = append(dialOptions, grpc.WithTransportCredentials(credentials))
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	// KV calls never carry the token: they need no admin rights.
	if *tokenFlag != "" && isAdminCommand(args[0]) {
		if *caFlag == "" && !*plaintextToken {
			return fmt.Errorf("refusing to send the admin token without TLS: pass --ca-file, or --allow-plaintext-token on a trusted network")
		}
		ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+*tokenFlag)
	}

	if strings.EqualFold(args[0], "STATUS") {
		return printStatus(ctx, stdout, nodes, dialOptions)
	}
	client, err := transport.NewClusterClient(nodes, dialOptions...)
	if err != nil {
		return err
	}
	defer client.Close()
	if err := execute(ctx, stdout, client, args, learnerID); err != nil {
		return formatRPCError(err)
	}
	return nil
}

// execute runs one validated command other than STATUS and prints its result.
func execute(ctx context.Context, stdout io.Writer, client *transport.ClusterClient, args []string, learnerID string) error {
	command, success, err := strings.ToUpper(args[0]), true, error(nil)
	switch command {
	case "GET":
		value, exists, err := client.Get(ctx, args[1])
		if err != nil {
			return err
		}
		if !exists {
			fmt.Fprintln(stdout, "NOT_FOUND")
		} else {
			fmt.Fprintln(stdout, "value:", value)
		}
		return nil
	case "MEMBERS":
		response, err := client.ListMembers(ctx)
		if err != nil {
			return err
		}
		printMembers(stdout, response)
		return nil
	case "WAIT-LEARNER":
		response, err := client.WaitLearner(ctx, learnerID)
		if err != nil {
			return err
		}
		fmt.Fprintf(stdout, "id=%s term=%d target_index=%d match_index=%d\n", response.GetId(), response.GetTerm(), response.GetTargetIndex(), response.GetMatchIndex())
		return nil
	case "PUT":
		success, err = client.Put(ctx, args[1], args[2])
	case "DELETE":
		success, err = client.Delete(ctx, args[1])
	case "ADD-LEARNER":
		err = client.AddLearner(ctx, args[1], args[2])
	case "PROMOTE-LEARNER":
		err = client.PromoteLearner(ctx, learnerID)
	case "REMOVE-MEMBER":
		err = client.RemoveMember(ctx, learnerID)
	case "CHANGE-VOTERS":
		err = client.ChangeVoters(ctx, strings.Split(learnerID, ","))
	default:
		return fmt.Errorf("unknown command: %s", args[0])
	}
	if err != nil {
		return err
	}
	if !success {
		return fmt.Errorf("%s operation failed", command)
	}
	fmt.Fprintf(stdout, "%s operation succeeded\n", command)
	return nil
}

func printMembers(stdout io.Writer, response *api.ListMembersResponse) {
	fmt.Fprintf(stdout, "self_id=%s self_role=%s is_leader=%t term=%d commit_index=%d progress_scope=leader-local-only\n", response.GetSelfId(), response.GetSelfRole(), response.GetIsLeader(), response.GetTerm(), response.GetCommitIndex())
	for _, member := range response.GetMembers() {
		fmt.Fprintf(stdout, "id=%s address=%s role=%s", member.GetId(), member.GetAddress(), member.GetRole())
		if !member.GetProgressKnown() {
			fmt.Fprintln(stdout, " progress=unknown match_index=unknown replication_lag=unknown ready=unknown")
			continue
		}
		fmt.Fprintf(stdout, " progress=known match_index=%d replication_lag=%d ready=%t\n", member.GetMatchIndex(), member.GetReplicationLag(), member.GetReady())
	}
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

func printStatus(ctx context.Context, stdout io.Writer, nodes []string, dialOptions []grpc.DialOption) error {
	available := false
	for _, node := range nodes {
		client, err := transport.NewGRPCClient(node, dialOptions...)
		if err != nil {
			fmt.Fprintf(stdout, "node=%s unavailable: %v\n", node, err)
			continue
		}

		response, err := client.Status(ctx)
		closeErr := client.Close()
		if err != nil {
			fmt.Fprintf(stdout, "node=%s unavailable: %v\n", node, formatRPCError(err))
			continue
		}
		if closeErr != nil {
			return closeErr
		}

		available = true
		fmt.Fprintf(stdout,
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
		return fmt.Errorf("usage: client [--nodes address[,address...]] [--token admin-token] [--ca-file ca.pem] [--allow-plaintext-token] PUT key value | GET key | DELETE key | STATUS | MEMBERS | ADD-LEARNER nodeID address | WAIT-LEARNER nodeID [--timeout 30s] | PROMOTE-LEARNER nodeID [--timeout 30s] | REMOVE-MEMBER nodeID [--timeout 30s] | CHANGE-VOTERS nodeID,nodeID,... [--timeout 30s]")
	}

	if isMembershipCommand(args[0]) {
		_, _, err := parseLearnerCommand(args[1:], strings.ToUpper(args[0]))
		return err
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
	case "MEMBERS", "ADD-LEARNER", "WAIT-LEARNER", "PROMOTE-LEARNER", "REMOVE-MEMBER", "CHANGE-VOTERS":
		return true
	}
	return false
}

// isMembershipCommand reports whether command takes a node ID (or, for
// CHANGE-VOTERS, a comma-separated voter set) and a --timeout flag.
func isMembershipCommand(command string) bool {
	switch strings.ToUpper(command) {
	case "WAIT-LEARNER", "PROMOTE-LEARNER", "REMOVE-MEMBER", "CHANGE-VOTERS":
		return true
	}
	return false
}

package transport

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/itxkarthik/arbiterdb/internal/raft"
)

func TestMetricsHandlerExportsRaftSnapshot(t *testing.T) {
	storage, err := raft.NewFileStorage(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	node, err := raft.NewNode("node-a", nil, storage, make(chan raft.ApplyMsg, 1), make(chan raft.AppliedMsg, 1))
	if err != nil {
		t.Fatal(err)
	}

	request := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	response := httptest.NewRecorder()
	NewMetricsHandler(node).ServeHTTP(response, request)

	if response.Code != http.StatusOK {
		t.Fatalf("status = %d", response.Code)
	}
	body := response.Body.String()
	for _, expected := range []string{
		"# TYPE arbiterdb_raft_current_term gauge",
		"arbiterdb_raft_current_term{node_id=\"node-a\"} 0",
		"arbiterdb_raft_state{node_id=\"node-a\",state=\"follower\"} 1",
		"arbiterdb_raft_proposals_total{node_id=\"node-a\"} 0",
		"arbiterdb_raft_snapshots_installed_total{node_id=\"node-a\"} 0",
	} {
		if !strings.Contains(body, expected) {
			t.Fatalf("metrics response missing %q:\n%s", expected, body)
		}
	}
}

func TestMetricsHandlerRejectsMissingNode(t *testing.T) {
	request := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	response := httptest.NewRecorder()
	NewMetricsHandler(nil).ServeHTTP(response, request)
	if response.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d", response.Code)
	}
}

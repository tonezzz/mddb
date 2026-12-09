package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	json "mddb/internal/jsonx"
)

// getReady fires GET /ready (or /v1/ready) against the handler and decodes
// the JSON body.
func getReady(t *testing.T, s *Server, path string) (int, map[string]any) {
	t.Helper()
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, path, nil)
	s.handleReady(rec, req)
	var body map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("ready response is not JSON: %v (body=%q)", err, rec.Body.String())
	}
	return rec.Code, body
}

// /ready must answer 503 warming_up while the vector index is still loading,
// then flip to 200 once loadVectorIndex finishes — that flip is the whole
// point of the endpoint.
func TestHandleReady_FlipsAfterVectorLoad(t *testing.T) {
	s, cleanup := newHandlerTestServer(t)
	defer cleanup()

	code, body := getReady(t, s, "/ready")
	if code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 before vector load, got %d: %v", code, body)
	}
	if body["status"] != "warming_up" {
		t.Errorf("expected status warming_up, got %v", body["status"])
	}
	if body["phase"] != "vector_index" {
		t.Errorf("expected phase vector_index, got %v", body["phase"])
	}
	vi, ok := body["vectorIndex"].(map[string]any)
	if !ok {
		t.Fatalf("expected vectorIndex object, got %v", body["vectorIndex"])
	}
	if vi["ready"] != false {
		t.Errorf("expected vectorIndex.ready=false, got %v", vi["ready"])
	}

	// /health stays live while /ready warms — readiness must not leak into
	// the liveness probe's status.
	healthRec := httptest.NewRecorder()
	s.handleHealth(healthRec, httptest.NewRequest(http.MethodGet, "/health", nil))
	if healthRec.Code != http.StatusOK {
		t.Fatalf("/health returned %d while /ready warms; health must stay liveness-only", healthRec.Code)
	}

	s.loadVectorIndex()

	code, body = getReady(t, s, "/ready")
	if code != http.StatusOK {
		t.Fatalf("expected 200 after vector load, got %d: %v", code, body)
	}
	if body["status"] != "ready" {
		t.Errorf("expected status ready, got %v", body["status"])
	}
}

// Before initialization completes /ready reports the init phase.
func TestHandleReady_InitPhase(t *testing.T) {
	s, cleanup := newHandlerTestServer(t)
	defer cleanup()
	s.Ready = false

	code, body := getReady(t, s, "/v1/ready")
	if code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503, got %d", code)
	}
	if body["phase"] != "init" {
		t.Errorf("expected phase init, got %v", body["phase"])
	}
}

// A follower applying a replication snapshot is not ready even though init
// and the vector load are done — the DB handle is being swapped.
func TestHandleReady_FollowerSnapshotInProgress(t *testing.T) {
	s, cleanup := newHandlerTestServer(t)
	defer cleanup()
	s.loadVectorIndex()

	rc := &ReplicationClient{}
	s.replClient = rc

	rc.snapshotInProgress.Store(true)
	code, body := getReady(t, s, "/ready")
	if code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 during snapshot apply, got %d", code)
	}
	if body["phase"] != "replication_snapshot" {
		t.Errorf("expected phase replication_snapshot, got %v", body["phase"])
	}

	rc.snapshotInProgress.Store(false)
	code, _ = getReady(t, s, "/ready")
	if code != http.StatusOK {
		t.Fatalf("expected 200 after snapshot apply, got %d", code)
	}
}

// Both spellings of the endpoint must be registered, beside /health.
func TestReadyRoutesAreRegistered(t *testing.T) {
	srv, cleanup := routeServer(t)
	defer cleanup()

	mux := http.NewServeMux()
	srv.registerRoutes(mux, false)

	for _, path := range []string{"/ready", "/v1/ready"} {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		if rec.Code == http.StatusNotFound {
			t.Errorf("%s is not registered", path)
		}
		if !strings.Contains(rec.Body.String(), "warming_up") && rec.Code != http.StatusOK {
			t.Errorf("%s returned unexpected body: %s", path, rec.Body.String())
		}
	}
}

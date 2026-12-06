package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// MEM-1904: the HTTP write surface spelled the body "contentMd" while MCP
// and protobuf callers naturally send "content_md". The unknown key
// decoded to "" and the write returned 200 with an empty document.
// Both spellings are now accepted; a payload with neither is a 400.

func TestHandleAdd_ContentMdSnakeAlias(t *testing.T) {
	s, cleanup := newHandlerTestServer(t)
	defer cleanup()

	body := `{"collection":"blog","key":"snake","lang":"en","content_md":"# snake case body","meta":{"tag":["x"]}}`
	rec := httptest.NewRecorder()
	s.handleAdd(rec, httptest.NewRequest(http.MethodPost, "/v1/add", strings.NewReader(body)))

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d; body=%s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "# snake case body") {
		t.Fatalf("content_md was not mapped onto the stored doc: %s", rec.Body.String())
	}
}

func TestHandleAdd_ContentFieldRequired(t *testing.T) {
	s, cleanup := newHandlerTestServer(t)
	defer cleanup()

	body := `{"collection":"blog","key":"nocontent","lang":"en","meta":{"tag":["x"]}}`
	rec := httptest.NewRecorder()
	s.handleAdd(rec, httptest.NewRequest(http.MethodPost, "/v1/add", strings.NewReader(body)))

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d; body=%s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "contentMd") {
		t.Fatalf("error should name the accepted fields: %s", rec.Body.String())
	}
}

func TestHandleAdd_ContentCanonicalWins(t *testing.T) {
	s, cleanup := newHandlerTestServer(t)
	defer cleanup()

	body := `{"collection":"blog","key":"both","lang":"en","contentMd":"# canonical","content_md":"# snake"}`
	rec := httptest.NewRecorder()
	s.handleAdd(rec, httptest.NewRequest(http.MethodPost, "/v1/add", strings.NewReader(body)))

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d; body=%s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "# canonical") ||
		strings.Contains(rec.Body.String(), "# snake") {
		t.Fatalf("canonical contentMd should win over content_md: %s", rec.Body.String())
	}
}

func TestHandleAddBatch_ContentMdSnakeAlias(t *testing.T) {
	s, cleanup := newHandlerTestServer(t)
	defer cleanup()

	body := `{"collection":"blog","documents":[` +
		`{"key":"b1","lang":"en","content_md":"# one"},` +
		`{"key":"b2","lang":"en","contentMd":"# two"}]}`
	rec := httptest.NewRecorder()
	s.handleAddBatch(rec, httptest.NewRequest(http.MethodPost, "/v1/add-batch", strings.NewReader(body)))

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d; body=%s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), `"added":2`) &&
		!strings.Contains(rec.Body.String(), `"updated":2`) {
		t.Fatalf("expected both docs stored: %s", rec.Body.String())
	}
}

func TestHandleAddBatch_MemberWithoutContentFails(t *testing.T) {
	s, cleanup := newHandlerTestServer(t)
	defer cleanup()

	body := `{"collection":"blog","documents":[` +
		`{"key":"ok","lang":"en","contentMd":"# fine"},` +
		`{"key":"bad","lang":"en","meta":{"tag":["x"]}}]}`
	rec := httptest.NewRecorder()
	s.handleAddBatch(rec, httptest.NewRequest(http.MethodPost, "/v1/add-batch", strings.NewReader(body)))

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for content-less member, got %d; body=%s", rec.Code, rec.Body.String())
	}
}

func TestHandleUpdate_ContentMdSnakeAlias(t *testing.T) {
	s, cleanup := newHandlerTestServer(t)
	defer cleanup()

	addDocUpdate(t, s, `{"collection":"blog","key":"p1","lang":"en","contentMd":"old body"}`)

	rec := httptest.NewRecorder()
	s.handleUpdate(rec, httptest.NewRequest(http.MethodPatch, "/v1/update",
		strings.NewReader(`{"collection":"blog","key":"p1","lang":"en","content_md":"# new snake body"}`)))

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d; body=%s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "# new snake body") {
		t.Fatalf("content_md alias did not reach the stored doc: %s", rec.Body.String())
	}
}

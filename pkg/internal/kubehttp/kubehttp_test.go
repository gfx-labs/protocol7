package kubehttp

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

func TestClientDoAndStatusError(t *testing.T) {
	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("secret-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Authorization"); got != "Bearer secret-token" {
			t.Errorf("Authorization = %q, want Bearer secret-token", got)
		}
		switch r.URL.Path {
		case "/ok":
			if r.Header.Get("Content-Type") != "application/merge-patch+json" {
				t.Errorf("Content-Type = %q", r.Header.Get("Content-Type"))
			}
			var in map[string]int
			if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
				t.Fatal(err)
			}
			_ = json.NewEncoder(w).Encode(map[string]int{"replicas": in["replicas"]})
		case "/conflict":
			w.WriteHeader(http.StatusConflict)
			_, _ = w.Write([]byte(`{"message":"already exists"}`))
		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte("missing"))
		}
	}))
	t.Cleanup(server.Close)

	c, err := New(Config{APIServer: server.URL, TokenFile: tokenFile})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	var out map[string]int
	if err := c.DoAs(ctx, http.MethodPatch, "/ok", "application/merge-patch+json", map[string]int{"replicas": 1}, &out); err != nil {
		t.Fatal(err)
	}
	if out["replicas"] != 1 {
		t.Fatalf("got %v, want replicas=1", out)
	}
	err = c.Do(ctx, http.MethodPost, "/conflict", map[string]string{"a": "b"}, nil)
	if !IsStatus(err, http.StatusConflict) {
		t.Fatalf("got %v, want 409 StatusError", err)
	}
	err = c.Do(ctx, http.MethodGet, "/missing", nil, nil)
	if !IsStatus(err, http.StatusNotFound) {
		t.Fatalf("got %v, want 404 StatusError", err)
	}
}

func TestNewRequiresClusterEnvWhenAPIServerEmpty(t *testing.T) {
	t.Setenv("KUBERNETES_SERVICE_HOST", "")
	t.Setenv("KUBERNETES_SERVICE_PORT", "")
	if _, err := New(Config{}); err == nil {
		t.Fatal("expected error outside cluster")
	}
}

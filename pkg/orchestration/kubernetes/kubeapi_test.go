package kubernetes_test

import (
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gfx-labs/protocol7/pkg/orchestration/kubernetes"
)

const (
	fakePodsPrefix   = "/api/v1/namespaces/p7/pods"
	fakeLeasesPrefix = "/apis/coordination.k8s.io/v1/namespaces/p7/leases"
)

// fakeKubeAPI is an in-memory stand-in for the Kubernetes pod and lease APIs
// used across the kubernetes package tests.
type fakeKubeAPI struct {
	mu               sync.Mutex
	pods             map[string]map[string]any
	deleted          []string
	leases           map[string]map[string]any
	version          int
	created          int
	reads            int
	linger           map[string]int
	deleteGraceReads int
	wantAuth         string
	onBadAuth        func(method, path, got string)

	// gate, when set, holds pod creation POSTs until closed.
	gate atomic.Pointer[chan struct{}]
}

func newFakeKubeAPI() *fakeKubeAPI {
	return &fakeKubeAPI{
		pods:   map[string]map[string]any{},
		leases: map[string]map[string]any{},
		linger: map[string]int{},
	}
}

func (f *fakeKubeAPI) start(t *testing.T) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(f)
	t.Cleanup(server.Close)
	return server
}

func toAnyMap(in map[string]string) map[string]any {
	out := make(map[string]any, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func (f *fakeKubeAPI) addPod(name string, labels, annotations map[string]string, created time.Time, ready *bool, readySince time.Time) {
	metadata := map[string]any{
		"name":              name,
		"uid":               "uid-" + name,
		"labels":            toAnyMap(labels),
		"annotations":       toAnyMap(annotations),
		"creationTimestamp": created.UTC().Format(time.RFC3339),
	}
	status := map[string]any{}
	if ready != nil {
		condition := "False"
		if *ready {
			condition = "True"
		}
		status["conditions"] = []any{map[string]any{
			"type":               "Ready",
			"status":             condition,
			"lastTransitionTime": readySince.UTC().Format(time.RFC3339),
		}}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.pods[name] = map[string]any{"metadata": metadata, "status": status}
}

func (f *fakeKubeAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if f.wantAuth != "" {
		if got := r.Header.Get("Authorization"); got != f.wantAuth && f.onBadAuth != nil {
			f.onBadAuth(r.Method, r.URL.Path, got)
		}
	}
	if gate := f.gate.Load(); gate != nil && r.Method == http.MethodPost && r.URL.Path == fakePodsPrefix {
		select {
		case <-*gate:
		case <-r.Context().Done():
			return
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	fail := func(code int, message string) {
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(map[string]any{"message": message})
	}
	switch {
	case strings.HasPrefix(r.URL.Path, fakeLeasesPrefix):
		f.serveLease(w, r, strings.Trim(strings.TrimPrefix(r.URL.Path, fakeLeasesPrefix), "/"))
	case r.Method == http.MethodPost && r.URL.Path == fakePodsPrefix:
		var pod map[string]any
		body, _ := io.ReadAll(r.Body)
		if err := json.Unmarshal(body, &pod); err != nil {
			fail(http.StatusBadRequest, err.Error())
			return
		}
		metadata := pod["metadata"].(map[string]any)
		podName := metadata["name"].(string)
		if _, exists := f.pods[podName]; exists {
			fail(http.StatusConflict, "exists")
			return
		}
		f.created++
		metadata["uid"] = "uid-" + strconv.Itoa(f.created)
		metadata["creationTimestamp"] = time.Now().UTC().Format(time.RFC3339)
		f.pods[podName] = pod
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{}`))
	case r.Method == http.MethodGet && r.URL.Path == fakePodsPrefix:
		key, value, _ := strings.Cut(r.URL.Query().Get("labelSelector"), "=")
		var items []any
		for _, pod := range f.pods {
			labels, _ := pod["metadata"].(map[string]any)["labels"].(map[string]any)
			if labels[key] == value {
				items = append(items, pod)
			}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"items": items})
	case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, fakePodsPrefix+"/"):
		name := strings.TrimPrefix(r.URL.Path, fakePodsPrefix+"/")
		f.reads++
		pod, ok := f.pods[name]
		if !ok {
			fail(http.StatusNotFound, "not found")
			return
		}
		if remaining, lingering := f.linger[name]; lingering {
			if remaining > 0 {
				f.linger[name] = remaining - 1
				_ = json.NewEncoder(w).Encode(pod)
				return
			}
			delete(f.pods, name)
			delete(f.linger, name)
			fail(http.StatusNotFound, "gone")
			return
		}
		_ = json.NewEncoder(w).Encode(pod)
	case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, fakePodsPrefix+"/"):
		name := strings.TrimPrefix(r.URL.Path, fakePodsPrefix+"/")
		pod, ok := f.pods[name]
		if !ok {
			fail(http.StatusNotFound, "not found")
			return
		}
		var options struct {
			Preconditions struct {
				UID string `json:"uid"`
			} `json:"preconditions"`
		}
		_ = json.NewDecoder(r.Body).Decode(&options)
		if uid := options.Preconditions.UID; uid != "" && uid != pod["metadata"].(map[string]any)["uid"] {
			fail(http.StatusConflict, "uid")
			return
		}
		f.deleted = append(f.deleted, name)
		if f.deleteGraceReads > 0 {
			f.linger[name] = f.deleteGraceReads
		} else {
			delete(f.pods, name)
		}
		_, _ = w.Write([]byte(`{}`))
	default:
		http.Error(w, "unexpected "+r.Method+" "+r.URL.Path, http.StatusNotImplemented)
	}
}

// serveLease serves get, create and update of a lease the way the API server
// does: an update that does not carry the current resourceVersion is a 409.
func (f *fakeKubeAPI) serveLease(w http.ResponseWriter, r *http.Request, name string) {
	fail := func(code int, message string) {
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(map[string]any{"message": message})
	}
	write := func(lease map[string]any) {
		_ = json.NewEncoder(w).Encode(lease)
	}
	store := func(lease map[string]any) {
		f.version++
		lease["metadata"].(map[string]any)["resourceVersion"] = fmt.Sprint(f.version)
		f.leases[lease["metadata"].(map[string]any)["name"].(string)] = lease
	}
	var lease map[string]any
	if r.Method == http.MethodPost || r.Method == http.MethodPut {
		if err := json.NewDecoder(r.Body).Decode(&lease); err != nil {
			fail(http.StatusBadRequest, err.Error())
			return
		}
		// The API server refuses a time that is not a MicroTime.
		spec, _ := lease["spec"].(map[string]any)
		for _, field := range []string{"acquireTime", "renewTime"} {
			if value, ok := spec[field].(string); ok {
				if _, err := time.Parse("2006-01-02T15:04:05.000000Z07:00", value); err != nil || len(value) != 27 {
					fail(http.StatusUnprocessableEntity, field+" is not a MicroTime: "+value)
					return
				}
			}
		}
	}
	existing, found := f.leases[name]
	switch {
	case r.Method == http.MethodGet && name != "":
		if !found {
			fail(http.StatusNotFound, "not found")
			return
		}
		write(existing)
	case r.Method == http.MethodPost && name == "":
		metadata, _ := lease["metadata"].(map[string]any)
		created, _ := metadata["name"].(string)
		if _, exists := f.leases[created]; exists {
			fail(http.StatusConflict, "exists")
			return
		}
		store(lease)
		write(lease)
	case r.Method == http.MethodPut && found:
		sent, _ := lease["metadata"].(map[string]any)["resourceVersion"].(string)
		if sent != existing["metadata"].(map[string]any)["resourceVersion"] {
			fail(http.StatusConflict, "the object has been modified")
			return
		}
		store(lease)
		write(lease)
	default:
		fail(http.StatusNotImplemented, "unexpected "+r.Method+" "+r.URL.Path)
	}
}

func (f *fakeKubeAPI) names() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var names []string
	for name := range f.pods {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

func (f *fakeKubeAPI) pod(name string) map[string]any {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.pods[name]
}

func (f *fakeKubeAPI) remove(name string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.pods, name)
}

func (f *fakeKubeAPI) deletedPods() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.deleted...)
}

func (f *fakeKubeAPI) podReads() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.reads
}

// holder is the identity that holds the lease, or "".
func (f *fakeKubeAPI) holder(name string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	spec, _ := f.leases[name]["spec"].(map[string]any)
	holder, _ := spec["holderIdentity"].(string)
	return holder
}

// newTestPods writes token and pod template files into t.TempDir and returns a
// *kubernetes.Pods targeting apiServer.
func newTestPods(t *testing.T, apiServer, templateJSON string, cfg kubernetes.Config, logger *slog.Logger) *kubernetes.Pods {
	t.Helper()
	dir := t.TempDir()
	tokenFile := filepath.Join(dir, "token")
	templateFile := filepath.Join(dir, "pod.json")
	if templateJSON == "" {
		templateJSON = "{}"
	}
	if err := os.WriteFile(tokenFile, []byte("tok\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(templateFile, []byte(templateJSON), 0o600); err != nil {
		t.Fatal(err)
	}
	if cfg.Namespace == "" {
		cfg.Namespace = "p7"
	}
	if cfg.SessionContainer == "" {
		cfg.SessionContainer = "session"
	}
	cfg.TemplateFile = templateFile
	cfg.APIServer = apiServer
	cfg.TokenFile = tokenFile
	pods, err := kubernetes.New(cfg, logger)
	if err != nil {
		t.Fatal(err)
	}
	return pods
}

func waitFor(t *testing.T, what string, within time.Duration, condition func() bool) time.Duration {
	t.Helper()
	start := time.Now()
	for time.Now().Before(start.Add(within)) {
		if condition() {
			return time.Since(start)
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("after %v: %s", within, what)
	return 0
}

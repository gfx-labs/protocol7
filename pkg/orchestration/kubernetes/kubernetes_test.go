package kubernetes_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/testsuite"

	"github.com/gfx-labs/protocol7/pkg/domain"
	"github.com/gfx-labs/protocol7/pkg/execution/snapshot"
	"github.com/gfx-labs/protocol7/pkg/execution/snapshot/snapshottest"
	"github.com/gfx-labs/protocol7/pkg/orchestration/kubernetes"
)

// Starting a session's pod posts the template with the session's name,
// labels, owner and environment, keeps what the template set, and a second
// start of the same session is not an error. Deleting a pod that is gone is
// not an error either.
func TestStartAndDeleteASessionPod(t *testing.T) {
	var posted map[string]any
	created := false
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer tok" {
			t.Errorf("%s %s sent %q, want the token", r.Method, r.URL.Path, r.Header.Get("Authorization"))
		}
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/namespaces/p7/pods":
			if created {
				w.WriteHeader(http.StatusConflict)
				_, _ = w.Write([]byte(`{"message":"exists"}`))
				return
			}
			body, _ := io.ReadAll(r.Body)
			if err := json.Unmarshal(body, &posted); err != nil {
				t.Fatal(err)
			}
			created = true
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{}`))
		case r.Method == http.MethodDelete && r.URL.Path == "/api/v1/namespaces/p7/pods/p7-session-s1":
			if !created {
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte(`{"message":"not found"}`))
				return
			}
			created = false
			_, _ = w.Write([]byte(`{}`))
		default:
			t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(server.Close)
	dir := t.TempDir()
	token, template := filepath.Join(dir, "token"), filepath.Join(dir, "pod.json")
	if err := os.WriteFile(token, []byte("tok\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	pod := `{"metadata":{"labels":{"app":"p7-session"},"resourceVersion":"9"},"spec":{"serviceAccountName":"p7-session","subdomain":"p7-session",
		"containers":[{"name":"forward"},{"name":"session","image":"img","env":[{"name":"P7_SESSION","value":"stale"},{"name":"KEEP","value":"1"}]}]}}`
	if err := os.WriteFile(template, []byte(pod), 0o600); err != nil {
		t.Fatal(err)
	}
	pods, err := kubernetes.New(kubernetes.Config{Namespace: "p7", TemplateFile: template, SessionContainer: "session", APIServer: server.URL, TokenFile: token}, nil)
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	request := domain.PodRequest{Session: "s1", Owner: "chat-x", OpenTimeout: 10 * time.Minute}
	handle, err := pods.Start(ctx, request)
	if err != nil {
		t.Fatal(err)
	}
	if handle.Name != "p7-session-s1" || handle.TaskQueue != "p7-session-s1" {
		t.Errorf("handle %+v", handle)
	}
	metadata := posted["metadata"].(map[string]any)
	labels := metadata["labels"].(map[string]any)
	if metadata["name"] != "p7-session-s1" || metadata["resourceVersion"] != nil || labels["app"] != "p7-session" ||
		labels[kubernetes.LabelSession] != "s1" || metadata["annotations"].(map[string]any)[kubernetes.AnnotationOwner] != "chat-x" ||
		metadata["annotations"].(map[string]any)[kubernetes.AnnotationOpenTimeout] != "10m0s" {
		t.Errorf("metadata %v", metadata)
	}
	// Without a hostname Kubernetes publishes no DNS name for the pod, and its
	// file server cannot be found as p7-session-s1.p7-session.
	if spec := posted["spec"].(map[string]any); spec["hostname"] != "p7-session-s1" || spec["subdomain"] != "p7-session" {
		t.Errorf("hostname %v, subdomain %v", spec["hostname"], spec["subdomain"])
	}
	session := posted["spec"].(map[string]any)["containers"].([]any)[1].(map[string]any)
	env := map[string]string{}
	for _, variable := range session["env"].([]any) {
		named := variable.(map[string]any)
		if _, seen := env[named["name"].(string)]; seen {
			t.Errorf("%s set twice", named["name"])
		}
		env[named["name"].(string)] = named["value"].(string)
	}
	if env[kubernetes.EnvSession] != "s1" || env[kubernetes.EnvTaskQueue] != "p7-session-s1" || env["KEEP"] != "1" {
		t.Errorf("env %v", env)
	}

	if _, err := pods.Start(ctx, request); err != nil {
		t.Errorf("a second start: %v", err)
	}
	for range 2 {
		if err := pods.Delete(ctx, request); err != nil {
			t.Errorf("delete: %v", err)
		}
	}
}

// With snapshots, deleting a pod waits until the pod is gone, and then
// deletes the session's snapshot, so that the worker of a pod that is
// ending cannot write it again afterwards.
func TestDeletingAPodDeletesItsSnapshotOnceThePodIsGone(t *testing.T) {
	s3 := snapshottest.Start(t)
	t.Setenv("AWS_ACCESS_KEY_ID", "test")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test")
	snapshots := snapshot.Config{Endpoint: s3.URL, Bucket: snapshottest.Bucket, Prefix: "p7", PathStyle: true}
	store, err := snapshot.New(snapshots, nil)
	if err != nil {
		t.Fatal(err)
	}
	root := filepath.Join(t.TempDir(), "s1")
	if err := os.MkdirAll(root, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "file"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if _, err := store.Save(ctx, "s1", root); err != nil {
		t.Fatal(err)
	}

	var reads atomic.Int32
	deleted := false
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodDelete:
			deleted = true
			_, _ = w.Write([]byte(`{}`))
		case http.MethodGet:
			// The pod ends gracefully: it is there for two more reads.
			if reads.Add(1) <= 2 {
				_, _ = w.Write([]byte(`{}`))
				return
			}
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"message":"gone"}`))
		}
	}))
	t.Cleanup(server.Close)
	dir := t.TempDir()
	token, template := filepath.Join(dir, "token"), filepath.Join(dir, "pod.json")
	if err := os.WriteFile(token, []byte("tok"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(template, []byte(`{"spec":{"containers":[{"name":"session"}]}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	pods, err := kubernetes.New(kubernetes.Config{
		Namespace: "p7", TemplateFile: template, SessionContainer: "session", APIServer: server.URL, TokenFile: token, Snapshots: snapshots,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	// Run as an activity, which is how the workflow calls it: it heartbeats
	// while it waits, so that a pod that ends slowly is not taken for a hang.
	env := (&testsuite.WorkflowTestSuite{}).NewTestActivityEnvironment()
	var beats atomic.Int32
	env.SetOnActivityHeartbeatListener(func(*activity.Info, converter.EncodedValues) { beats.Add(1) })
	env.RegisterActivity(pods.Delete)
	if _, err := env.ExecuteActivity(pods.Delete, domain.PodRequest{Session: "s1"}); err != nil {
		t.Fatal(err)
	}
	if beats.Load() < 1 {
		t.Errorf("the delete heartbeat %d times while it waited, want at least 1", beats.Load())
	}
	if !deleted || reads.Load() != 3 {
		t.Errorf("pod deleted %v and read %d times, want deleted and read until it was gone", deleted, reads.Load())
	}
	if found, err := store.Restore(ctx, "s1", filepath.Join(t.TempDir(), "x"), nil); err != nil || found {
		t.Errorf("the snapshot is still there: %v, %v", found, err)
	}
}

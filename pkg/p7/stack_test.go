package p7_test

import (
	"fmt"
	"log/slog"
	"os"
	"sync/atomic"
	"testing"

	"go.temporal.io/sdk/client"

	"github.com/gfx-labs/protocol7/pkg/execution/session"
	"github.com/gfx-labs/protocol7/pkg/orchestration/coreworker"
	"github.com/gfx-labs/protocol7/pkg/p7"
	"github.com/gfx-labs/protocol7/pkg/support/temporaltest"
)

var stackSeq atomic.Int64

// uniqueID returns a package-unique identifier with prefix so tests sharing
// one Temporal server never collide on task queues, hosts or workflow IDs.
func uniqueID(prefix string) string {
	return fmt.Sprintf("%s-%d", prefix, stackSeq.Add(1))
}

func shortDir(t *testing.T) string {
	t.Helper()
	// The shim's socket path is under it and may be at most 107 bytes.
	root, err := os.MkdirTemp("", "p7")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	return root
}

// testStack is a running core worker and consumer worker on the shared
// Temporal dev server, each on its own unique task queue.
type testStack struct {
	client client.Client
	host   string
	queue  string
}

// startStack runs a core worker whose harness is this test binary as the
// scripted agent named by agentVar, and a consumer worker with the workflows
// register adds, both on unique queues on the shared Temporal dev server.
// It skips the test when the temporal CLI is not on PATH.
func startStack(t *testing.T, agentVar string, register func(*p7.Worker)) *testStack {
	t.Helper()
	return startStackWith(t, agentVar, p7.WorkerConfig{}, register)
}

// startStackWith is startStack with the consumer worker's configuration. Its
// task queue and Temporal address are set here.
func startStackWith(t *testing.T, agentVar string, config p7.WorkerConfig, register func(*p7.Worker)) *testStack {
	t.Helper()
	server := temporaltest.Shared(t)
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	temporalClient := server.Client()
	root := shortDir(t)
	host := uniqueID("host")
	queue := uniqueID("consumer")

	manager, err := session.NewManager(session.Config{
		Root: root, ShimBinary: binary,
		Harness: session.Harness{Command: binary, Env: []string{agentVar + "=1"}},
		Tools:   coreworker.ToolCalls{Temporal: temporalClient},
	})
	if err != nil {
		t.Fatal(err)
	}
	core, err := coreworker.New(coreworker.Config{Host: host}, temporalClient, coreworker.NewSessions(manager), slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	if err := core.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(core.Stop)

	config.TaskQueue, config.TemporalAddress = queue, server.FrontendHostPort()
	consumer, err := p7.NewWorker(config)
	if err != nil {
		t.Fatal(err)
	}
	register(consumer)
	if err := consumer.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(consumer.Stop)
	return &testStack{client: temporalClient, host: host, queue: queue}
}

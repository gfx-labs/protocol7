package kubernetes_test

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/testsuite"
)

var (
	temporalOnce       sync.Once
	temporalServer     *testsuite.DevServer
	temporalSkipReason string
	temporalStartErr   error
	testSeq            atomic.Uint64
)

// TestMain stops the shared Temporal development server once all tests finish.
func TestMain(m *testing.M) {
	code := m.Run()
	if temporalServer != nil {
		_ = temporalServer.Stop()
	}
	os.Exit(code)
}

// sharedTemporalClient lazily starts one Temporal development server for the
// package and returns its client. Tests sharing it use unique workflow IDs,
// pool names, and non-shared task queues, and terminate open workflows on
// cleanup.
func sharedTemporalClient(t *testing.T) client.Client {
	t.Helper()
	temporalOnce.Do(func() {
		temporalCLI, err := exec.LookPath("temporal")
		if err != nil {
			temporalSkipReason = "the temporal CLI is not on PATH"
			return
		}
		server, err := testsuite.StartDevServer(context.Background(), testsuite.DevServerOptions{
			ExistingPath: temporalCLI, LogLevel: "error", Stdout: os.Stderr, Stderr: os.Stderr,
		})
		if err != nil {
			temporalStartErr = err
			return
		}
		temporalServer = server
	})
	if temporalSkipReason != "" {
		t.Skip(temporalSkipReason)
	}
	if temporalStartErr != nil {
		t.Fatal(temporalStartErr)
	}
	return temporalServer.Client()
}

func uniqueID(prefix string) string {
	return fmt.Sprintf("%s-%d", prefix, testSeq.Add(1))
}

// uniquePool returns a valid pool name (8 to 32 chars of a-z and 0-9) unique
// to this call.
func uniquePool(tag string) string {
	return fmt.Sprintf("p%08x%s", testSeq.Add(1), tag)
}

func terminateWorkflow(c client.Client, workflowID string) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = c.TerminateWorkflow(ctx, workflowID, "", "test cleanup")
}

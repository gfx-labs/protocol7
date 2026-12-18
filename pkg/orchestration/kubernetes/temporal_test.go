package kubernetes_test

import (
	"context"
	"fmt"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"go.temporal.io/sdk/client"

	"github.com/gfx-labs/protocol7/pkg/support/temporaltest"
)

var testSeq atomic.Uint64

// TestMain stops the shared Temporal development server once all tests finish.
func TestMain(m *testing.M) {
	code := m.Run()
	temporaltest.StopShared()
	os.Exit(code)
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

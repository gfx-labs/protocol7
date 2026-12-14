// Package temporaltest starts a Temporal development server for tests that
// need a real one, with the Temporal CLI found on PATH.
//
// A test that needs the CLI skips when it is missing or cannot run. A binary
// that exists and cannot start, such as a version manager's shim with no
// version set, is probed once with "temporal --version" under a short
// deadline, so that it skips the test and does not hang the test binary.
package temporaltest

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"go.temporal.io/sdk/testsuite"
)

const (
	// probeTimeout bounds "temporal --version", which a working CLI answers at once.
	probeTimeout = 10 * time.Second
	// startTimeout bounds a development server's start until it accepts connections.
	startTimeout = 60 * time.Second
)

var (
	findOnce sync.Once
	foundCLI string
	foundErr error
)

// find returns the Temporal CLI on PATH after checking that it runs. It does
// so once for the test binary, so a broken CLI costs one probe and not one for
// each test.
func find() (string, error) {
	findOnce.Do(func() {
		path, err := exec.LookPath("temporal")
		if err != nil {
			foundErr = fmt.Errorf("the temporal CLI is not on PATH")
			return
		}
		if foundErr = probe(path, probeTimeout); foundErr == nil {
			foundCLI = path
		}
	})
	return foundCLI, foundErr
}

// probe runs "<path> --version" and fails when it does not succeed within the
// timeout.
func probe(path string, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	command := exec.CommandContext(ctx, path, "--version")
	// A shim's child may keep the output pipe open after the kill.
	command.WaitDelay = time.Second
	output, err := command.CombinedOutput()
	if err == nil {
		return nil
	}
	reason := strings.TrimSpace(string(output))
	if ctx.Err() != nil {
		reason = fmt.Sprintf("no answer within %s", timeout)
	}
	return fmt.Errorf("the temporal CLI at %s cannot run (%v): %s", path, err, reason)
}

// Start skips the test when the Temporal CLI is missing or cannot run, and
// otherwise starts a development server that stops when the test ends. A
// server that is not ready in time fails the test.
func Start(t testing.TB) *testsuite.DevServer {
	t.Helper()
	path, err := find()
	if err != nil {
		t.Skip(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), startTimeout)
	defer cancel()
	server, err := testsuite.StartDevServer(ctx, testsuite.DevServerOptions{
		ExistingPath: path, LogLevel: "error", Stdout: os.Stderr, Stderr: os.Stderr,
	})
	if err != nil {
		t.Fatalf("start the temporal development server: %v", err)
	}
	t.Cleanup(func() { _ = server.Stop() })
	return server
}

// Package temporaltest starts a Temporal development server for tests that
// need a real one, with the Temporal CLI found on PATH.
//
// A test that needs the CLI skips when it is missing or cannot run, unless
// RequireEnv is set, as CI sets it, in which case the test fails. A binary
// that exists and cannot start, such as a version manager's shim with no
// version set, is probed once with "temporal --version" under a short
// deadline, so that it does not hang the test binary.
package temporaltest

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"go.temporal.io/sdk/testsuite"
)

// RequireEnv, when set to any value, makes a missing or broken CLI fail the
// test instead of skipping it, so that an environment that installs the CLI
// cannot pass without running the tests that need it.
const RequireEnv = "P7_TEST_REQUIRE_TEMPORAL"

const (
	// cli is the name of the Temporal CLI on PATH.
	cli = "temporal"
	// probeTimeout bounds "temporal --version", which a working CLI answers at once.
	probeTimeout = 10 * time.Second
	// probeWaitDelay bounds the wait for the output pipe after the probe is
	// killed, which a shim's child process may hold open.
	probeWaitDelay = time.Second
	// startTimeout bounds a development server's start until it accepts connections.
	startTimeout = 60 * time.Second
)

// find returns the Temporal CLI on PATH after checking that it runs. It does
// so once for the test binary, so a broken CLI costs one probe and not one for
// each test.
var find = sync.OnceValues(func() (string, error) {
	path, err := exec.LookPath(cli)
	if err != nil {
		return "", errors.New("the temporal CLI is not on PATH")
	}
	if err := probe(path, probeTimeout); err != nil {
		return "", err
	}
	return path, nil
})

// probe runs "<path> --version" and fails when it does not succeed within the
// timeout.
func probe(path string, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	command := exec.CommandContext(ctx, path, "--version")
	command.WaitDelay = probeWaitDelay
	output, err := command.CombinedOutput()
	switch {
	case err == nil:
		return nil
	case ctx.Err() != nil:
		return fmt.Errorf("the temporal CLI at %s gave no answer within %s", path, timeout)
	default:
		return fmt.Errorf("the temporal CLI at %s cannot run (%w): %s", path, err, strings.TrimSpace(string(output)))
	}
}

// start finds the CLI and starts a development server, skipping the test, or
// failing it when RequireEnv is set, if the CLI is missing or cannot run.
func start(t testing.TB) *testsuite.DevServer {
	t.Helper()
	path, err := find()
	if err != nil {
		if os.Getenv(RequireEnv) != "" {
			t.Fatalf("%v (%s is set)", err, RequireEnv)
		}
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
	return server
}

// Start starts a development server that stops when the test ends. When the
// Temporal CLI is missing or cannot run it skips the test, or fails it when
// RequireEnv is set. A server that is not ready in time fails the test.
func Start(t testing.TB) *testsuite.DevServer {
	t.Helper()
	server := start(t)
	t.Cleanup(func() { _ = server.Stop() })
	return server
}

var (
	shared   *testsuite.DevServer
	sharedMu sync.Mutex
)

// Shared returns one development server for the whole test binary, started on
// first use, for packages whose tests isolate themselves with unique IDs. A
// package's TestMain calls StopShared after its tests run.
func Shared(t testing.TB) *testsuite.DevServer {
	t.Helper()
	sharedMu.Lock()
	defer sharedMu.Unlock()
	if shared == nil {
		shared = start(t)
	}
	return shared
}

// StopShared stops the server that Shared started, if any.
func StopShared() {
	sharedMu.Lock()
	defer sharedMu.Unlock()
	if shared != nil {
		_ = shared.Stop()
		shared = nil
	}
}

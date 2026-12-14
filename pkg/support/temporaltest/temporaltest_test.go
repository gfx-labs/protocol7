package temporaltest

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func script(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "temporal")
	if err := os.WriteFile(path, []byte("#!/bin/sh\n"+body+"\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestProbeFailsForACLIThatCannotRunAndPassesForOneThatCan(t *testing.T) {
	if err := probe(script(t, "echo temporal version 1.9.1"), time.Second); err != nil {
		t.Errorf("a working CLI: %v", err)
	}
	err := probe(script(t, "echo 'No version is set for shim' >&2; exit 1"), time.Second)
	if err == nil || !strings.Contains(err.Error(), "No version is set for shim") {
		t.Errorf("a failing CLI: %v", err)
	}
}

func TestProbeGivesUpOnACLIThatHangs(t *testing.T) {
	start := time.Now()
	err := probe(script(t, "sleep 30"), 200*time.Millisecond)
	if err == nil || !strings.Contains(err.Error(), "no answer within") {
		t.Errorf("a hanging CLI: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Errorf("the probe took %s", elapsed)
	}
}

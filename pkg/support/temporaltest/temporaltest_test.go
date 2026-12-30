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

func TestProbe(t *testing.T) {
	for _, test := range []struct {
		name    string
		body    string
		timeout time.Duration
		wantErr string // empty for a CLI that runs
	}{
		{name: "a working CLI", body: "echo temporal version 1.9.1", timeout: 5 * time.Second},
		{name: "a failing CLI", body: "echo 'No version is set for shim' >&2; exit 1", timeout: 5 * time.Second, wantErr: "No version is set for shim"},
		// The probe's own bound, and not the script's sleep, ends the run.
		{name: "a hanging CLI", body: "sleep 30", timeout: 200 * time.Millisecond, wantErr: "no answer within 200ms"},
	} {
		t.Run(test.name, func(t *testing.T) {
			start := time.Now()
			err := probe(script(t, test.body), test.timeout)
			switch {
			case test.wantErr == "" && err != nil:
				t.Errorf("probe: %v", err)
			case test.wantErr != "" && (err == nil || !strings.Contains(err.Error(), test.wantErr)):
				t.Errorf("probe: %v, want an error with %q", err, test.wantErr)
			}
			// Slack for a busy runner, still well under the script's sleep.
			if elapsed := time.Since(start); elapsed > test.timeout+probeWaitDelay+10*time.Second {
				t.Errorf("the probe took %s", elapsed)
			}
		})
	}
}

package cli

import (
	"log/slog"
	"testing"

	"github.com/alecthomas/kong"
	"go.uber.org/fx"

	"github.com/gfx-labs/protocol7/pkg/orchestration/build"
	"github.com/gfx-labs/protocol7/pkg/support/config"
)

// fx resolves a command's components when the process starts, so a
// constructor that asks for something no option provides is not a compile
// error. This checks each command's graph without building or starting
// anything.
func TestEveryCommandHasWhatItsComponentsAskFor(t *testing.T) {
	commands := map[string]interface{ options() (fx.Option, error) }{
		"worker":                  &workerCommand{NATSURL: "nats://127.0.0.1:4222", StateDir: "/state"},
		"worker without a stream": &workerCommand{StateDir: "/state"},
		"dev":                     &devCommand{DataDir: "/data", NATSPort: 4222},
		"session":                 &sessionCommand{Worker: workerCommand{NATSURL: "nats://127.0.0.1:4222", StateDir: "/state"}, SessionID: "s1", Queue: "p7-session-s1"},
		"session with snapshots": &sessionCommand{
			Worker:    workerCommand{StateDir: "/state", Snapshots: snapshotFlags{Endpoint: "http://s3:8333", Bucket: "b", PathStyle: true, Exclude: []string{"node_modules", ""}}},
			SessionID: "s1", Queue: "p7-session-s1",
		},
		"pool worker with snapshots": &sessionCommand{
			Worker: workerCommand{StateDir: "/state", Snapshots: snapshotFlags{Endpoint: "http://s3:8333", Bucket: "b", Prefix: "sessions", PathStyle: true}},
			Pool:   "0123456789abcdef", WorkerNum: "2", Queue: "p7-pool-0123456789abcdef-2",
		},
		"pods with snapshots":  &podsCommand{Namespace: "p7", Template: "/template.json", Container: "session", Snapshots: snapshotFlags{Bucket: "b"}},
		"pods":                 &podsCommand{Namespace: "p7", Template: "/template.json", Container: "session"},
		"files":                &filesCommand{StateDir: "/state"},
		"files with artifacts": &filesCommand{StateDir: "/state", Host: "h", Artifacts: artifactFlags{Dir: t.TempDir(), Retention: "24h"}},
		"builder": &builderCommand{
			PDP:               pdpFlags{SPIFFESocket: "unix:///spiffe.sock", Gateway: "pdp:8443", GatewayID: "spiffe://example/pdp"},
			GitHubPlaceholder: "ghp_placeholder",
			BuildKit:          "tcp://buildkitd:1234",
			Repository:        "org/repo",
			Inputs:            []string{"cmd"},
			Images:            []build.ImageSpec{{Name: "app", Package: "org/app", Dockerfile: "Dockerfile"}},
		},
		"builder with hooks": &builderCommand{
			PDP:               pdpFlags{SPIFFESocket: "unix:///spiffe.sock", Gateway: "pdp:8443", GatewayID: "spiffe://example/pdp"},
			GitHubPlaceholder: "ghp_placeholder",
			BuildKit:          "tcp://buildkitd:1234",
			HooksURL:          "nats://hooks:4222",
			HooksConsumer:     "hooks-tenant-build",
			HooksServerID:     "spiffe://example/hooks",
			Repository:        "org/repo",
			Inputs:            []string{"cmd"},
			Images:            []build.ImageSpec{{Name: "app", Package: "org/app", Dockerfile: "Dockerfile"}},
		},
		"pinner": &pinnerCommand{
			PDP:               pdpFlags{SPIFFESocket: "unix:///spiffe.sock", Gateway: "pdp:8443", GatewayID: "spiffe://example/pdp"},
			GitHubPlaceholder: "ghp_placeholder",
			Repository:        "org/repo",
			Registry:          "zot:5000",
			CIWorkflow:        "ci.yml",
		},
		"pinner with merge binding": &pinnerCommand{
			PDP:               pdpFlags{SPIFFESocket: "unix:///spiffe.sock", Gateway: "pdp:8443", GatewayID: "spiffe://example/pdp"},
			GitHubPlaceholder: "ghp_placeholder",
			MergePlaceholder:  "ghp_merge",
			Repository:        "org/repo",
			Registry:          "zot:5000",
			CIWorkflow:        "ci.yml",
		},
	}
	for name, command := range commands {
		options, err := command.options()
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		// p7fx.Run supplies the logger.
		if err := fx.ValidateApp(fx.NopLogger, fx.Supply(slog.Default()), options); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// A pool worker keeps each session's snapshot under the pool's prefix, serves
// the queue of its own slot and no other, and a command names a session or a
// pool and not both.
func TestAPoolWorkerSnapshotsUnderThePoolsPrefix(t *testing.T) {
	command := &sessionCommand{
		Worker: workerCommand{StateDir: "/state", Snapshots: snapshotFlags{Bucket: "b", Prefix: "sessions"}},
		Pool:   "0123456789abcdef", WorkerNum: "3", Queue: "p7-pool-0123456789abcdef-3",
	}
	if _, err := command.options(); err != nil {
		t.Fatal(err)
	}
	if got, want := command.Worker.Snapshots.Prefix, "sessions/pools/0123456789abcdef"; got != want {
		t.Errorf("prefix %q, want %q", got, want)
	}
	if command.Worker.session != "" || command.Worker.Host != "pool-0123456789abcdef-3" {
		t.Errorf("session %q, host %q: a pool worker restores no session at start", command.Worker.session, command.Worker.Host)
	}
	for name, bad := range map[string]*sessionCommand{
		"both":                  {SessionID: "s1", Pool: "0123456789abcdef", WorkerNum: "1", Queue: "q"},
		"neither":               {Queue: "q"},
		"a pool that is no key": {Pool: "../x", WorkerNum: "1", Queue: "q"},
		"no slot":               {Pool: "0123456789abcdef", Queue: "p7-pool-0123456789abcdef-1"},
		"a slot too high":       {Pool: "0123456789abcdef", WorkerNum: "17", Queue: "p7-pool-0123456789abcdef-17"},
		"another slot's queue":  {Pool: "0123456789abcdef", WorkerNum: "1", Queue: "p7-pool-0123456789abcdef-2"},
	} {
		if _, err := bad.options(); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
}

// Builder and pinner embed temporalFlags and pdpFlags without losing any
// existing CLI flag or YAML config key, and fall back to --spiffe-socket for
// Temporal when --temporal-spiffe-socket is unset.
func TestBuilderAndPinnerFlagsParse(t *testing.T) {
	var builderRoot root
	parser, err := kong.New(&builderRoot, config.Option())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := parser.Parse([]string{
		"builder",
		"--temporal-address=temporal:7233",
		"--temporal-namespace=tenant",
		"--temporal-server-spiffe-id=spiffe://example/temporal",
		"--pdp-gateway=pdp:8443",
		"--pdp-gateway-id=spiffe://example/pdp",
		"--pdp-ca-file=/ca.pem",
		"--github-placeholder=ghp_read",
		"--buildkit=tcp://buildkitd:1234",
		"--repository=org/repo",
		"--inputs=cmd",
		"--image=app:org/app:Dockerfile",
	}); err != nil {
		t.Fatalf("parse builder: %v", err)
	}
	b := builderRoot.Builder
	tc := b.Temporal.configWithSPIFFESocket(b.PDP.SPIFFESocket)
	if tc.Address != "temporal:7233" || tc.Namespace != "tenant" || tc.SPIFFE.ServerID != "spiffe://example/temporal" {
		t.Fatalf("builder temporal config = %+v", tc)
	}
	if got, want := tc.SPIFFE.Socket, "unix:///spiffe-workload-api/spire-agent.sock"; got != want {
		t.Fatalf("builder temporal SPIFFE socket = %q, want %q", got, want)
	}
	if b.PDP.Gateway != "pdp:8443" || b.PDP.GatewayID != "spiffe://example/pdp" || b.PDP.CAFile != "/ca.pem" {
		t.Fatalf("builder pdp flags = %+v", b.PDP)
	}

	var pinnerRoot root
	parser, err = kong.New(&pinnerRoot, config.Option())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := parser.Parse([]string{
		"pinner",
		"--temporal-address=temporal:7233",
		"--temporal-namespace=tenant",
		"--temporal-spiffe-socket=unix:///override.sock",
		"--spiffe-socket=unix:///custom.sock",
		"--pdp-gateway=pdp:8443",
		"--pdp-gateway-id=spiffe://example/pdp",
		"--github-placeholder=ghp_pr",
		"--repository=org/repo",
		"--registry=zot:5000",
		"--ci-workflow=ci.yml",
	}); err != nil {
		t.Fatalf("parse pinner: %v", err)
	}
	p := pinnerRoot.Pinner
	ptc := p.Temporal.configWithSPIFFESocket(p.PDP.SPIFFESocket)
	if got, want := ptc.SPIFFE.Socket, "unix:///override.sock"; got != want {
		t.Fatalf("pinner temporal SPIFFE socket override = %q, want %q", got, want)
	}
	if got, want := p.PDP.config().WorkloadAPI, "unix:///custom.sock"; got != want {
		t.Fatalf("pinner PDP workload API = %q, want %q", got, want)
	}
}

package cli

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"time"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/log"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"golang.org/x/sync/errgroup"

	"github.com/gfx-labs/protocol7/pkg/orchestration/build"
	"github.com/gfx-labs/protocol7/pkg/p7"
	"github.com/gfx-labs/protocol7/pkg/transport/egress"
	"github.com/gfx-labs/protocol7/pkg/transport/githubapi"
)

// pinnerCommand runs a tenant's pin worker: build.DeployOnPush on the pin
// queue, started by the builder's push subscriber. It is the only part of the
// image pipeline with pull request credentials, and it holds them as
// placeholders that PDP swaps. It builds nothing and never reads zot.
type pinnerCommand struct {
	TemporalAddress   string `name:"temporal-address" required:"" help:"Temporal frontend, host:port."`
	TemporalNamespace string `name:"temporal-namespace" required:"" help:"The tenant's Temporal namespace."`
	TemporalServerID  string `name:"temporal-server-spiffe-id" env:"TEMPORAL_SERVER_SPIFFE_ID" help:"SPIFFE ID the Temporal frontend must present. Empty connects in plaintext."`
	SPIFFESocket      string `name:"spiffe-socket" default:"unix:///spiffe-workload-api/spire-agent.sock" help:"SPIFFE Workload API socket."`

	PDPGateway        string `name:"pdp-gateway" required:"" help:"PDP's SPIFFE listener, host:port."`
	PDPGatewayID      string `name:"pdp-gateway-id" required:"" help:"PDP's SPIFFE ID."`
	PDPCAFile         string `name:"pdp-ca-file" help:"PEM file of PDP's interception root."`
	GitHubPlaceholder string `name:"github-placeholder" required:"" help:"Placeholder of the binding that reads, branches, opens and comments on pull requests."`
	MergePlaceholder  string `name:"github-merge-placeholder" help:"Placeholder of the binding that merges, when the other refuses merging. Empty merges with --github-placeholder."`

	Repository string `name:"repository" required:"" help:"owner/name of the repository whose pushes are deployed."`
	// The node-reachable registry the manifests pin, not the builder's push address.
	Registry   string `name:"registry" required:"" help:"host:port that the manifests' image references use, build.Image.Reference."`
	CIWorkflow string `name:"ci-workflow" required:"" help:"Workflow file, such as ci.yml, whose exact-head pull_request run must succeed before a pin pull request is merged."`
}

// Run starts the pin worker and blocks until ctx ends.
func (c *pinnerCommand) Run(ctx context.Context, logger *slog.Logger) error {
	if _, err := url.Parse("https://" + c.Registry); err != nil {
		return fmt.Errorf("pinner: registry %q: %w", c.Registry, err)
	}
	pdp, err := egress.New(ctx, egress.Config{WorkloadAPI: c.SPIFFESocket, Gateway: c.PDPGateway, GatewayID: c.PDPGatewayID, CAFile: c.PDPCAFile})
	if err != nil {
		return err
	}
	defer pdp.Close()
	through := func(placeholder string) *githubapi.Client {
		github := githubapi.NewThroughPDP(placeholder, "")
		github.UseHTTP(pdp.Client(30 * time.Second))
		return github
	}
	activities := &build.PullActivities{
		GitHub:                through(c.GitHubPlaceholder),
		Registry:              c.Registry,
		Repositories:          []string{c.Repository},
		AutoMergeRepositories: []string{c.Repository},
		CIWorkflow:            c.CIWorkflow,
	}
	if c.MergePlaceholder != "" {
		activities.MergeGitHub = through(c.MergePlaceholder)
	}

	temporalClient, closeClient, err := p7.NewTemporalClient(client.Options{
		HostPort: c.TemporalAddress, Namespace: c.TemporalNamespace, Logger: log.NewStructuredLogger(logger),
	}, p7.TemporalSPIFFE{Socket: c.SPIFFESocket, ServerID: c.TemporalServerID})
	if err != nil {
		return err
	}
	defer closeClient()
	w := worker.New(temporalClient, build.DeployTaskQueue, worker.Options{})
	w.RegisterWorkflowWithOptions(build.DeployOnPush, workflow.RegisterOptions{Name: build.DeployWorkflowName})
	activities.RegisterOn(registrar{w})

	group, ctx := errgroup.WithContext(ctx)
	group.Go(func() error {
		if err := w.Start(); err != nil {
			return err
		}
		<-ctx.Done()
		w.Stop()
		return nil
	})
	logger.Info("pinner started", "repository", c.Repository, "queue", build.DeployTaskQueue, "merge binding", c.MergePlaceholder != "")
	if err := group.Wait(); err != nil && !errors.Is(err, context.Canceled) {
		return err
	}
	return nil
}

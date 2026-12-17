package cli

import (
	"context"
	"fmt"
	"log/slog"
	"net/url"
	"time"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"go.uber.org/fx"

	"github.com/gfx-labs/protocol7/pkg/orchestration/build"
	"github.com/gfx-labs/protocol7/pkg/p7/p7fx"
	"github.com/gfx-labs/protocol7/pkg/transport/githubapi"
)

// pinnerCommand runs a tenant's pin worker: build.DeployOnPush on the pin
// queue, started by the builder's push subscriber. It is the only part of the
// image pipeline with pull request credentials, and it holds them as
// placeholders that PDP swaps. It builds nothing and never reads zot.
type pinnerCommand struct {
	Temporal temporalFlags `embed:""`
	PDP      pdpFlags      `embed:""`

	GitHubPlaceholder string `name:"github-placeholder" required:"" help:"Placeholder of the binding that reads, branches, opens and comments on pull requests."`
	MergePlaceholder  string `name:"github-merge-placeholder" help:"Placeholder of the binding that merges, when the other refuses merging. Empty merges with --github-placeholder."`

	Repository string `name:"repository" required:"" help:"owner/name of the repository whose pushes are deployed."`
	// The node-reachable registry the manifests pin, not the builder's push address.
	Registry   string `name:"registry" required:"" help:"host:port that the manifests' image references use, build.Image.Reference."`
	CIWorkflow string `name:"ci-workflow" required:"" help:"Workflow file, such as ci.yml, whose exact-head pull_request run must succeed before a pin pull request is merged."`
}

func (c *pinnerCommand) options() (fx.Option, error) {
	if _, err := url.Parse("https://" + c.Registry); err != nil {
		return nil, fmt.Errorf("pinner: registry %q: %w", c.Registry, err)
	}
	return fx.Options(
		fx.StartTimeout(pdpStartTimeout),
		fx.StopTimeout(stopTimeout),
		fx.Supply(
			c.Temporal.configWithSPIFFESocket(c.PDP.SPIFFESocket),
			c.PDP.config(),
			*c,
		),
		p7fx.TemporalClient,
		pdpModule,
		pinnerModule,
	), nil
}

// Run starts the pin worker and blocks until ctx ends.
func (c *pinnerCommand) Run(ctx context.Context, logger *slog.Logger) error {
	options, err := c.options()
	if err != nil {
		return err
	}
	return p7fx.Run(ctx, logger, options)
}

var pinnerModule = fx.Module("pinner",
	fx.Invoke(runPinner),
)

func runPinner(
	lifecycle fx.Lifecycle, c pinnerCommand, temporalClient client.Client, pdp *pdpClient, logger *slog.Logger,
) {
	github := githubapi.NewThroughPDP(c.GitHubPlaceholder, "")
	activities := &build.PullActivities{
		GitHub:                github,
		Registry:              c.Registry,
		Repositories:          []string{c.Repository},
		AutoMergeRepositories: []string{c.Repository},
		CIWorkflow:            c.CIWorkflow,
	}
	var mergeGitHub *githubapi.Client
	if c.MergePlaceholder != "" {
		mergeGitHub = githubapi.NewThroughPDP(c.MergePlaceholder, "")
		activities.MergeGitHub = mergeGitHub
	}

	w := worker.New(temporalClient, build.DeployTaskQueue, worker.Options{})
	w.RegisterWorkflowWithOptions(build.DeployOnPush, workflow.RegisterOptions{Name: build.DeployWorkflowName})
	activities.RegisterOn(w)

	lifecycle.Append(fx.StartStopHook(
		func() error {
			httpClient := pdp.Client(30 * time.Second)
			github.UseHTTP(httpClient)
			if mergeGitHub != nil {
				mergeGitHub.UseHTTP(httpClient)
			}
			if err := w.Start(); err != nil {
				return err
			}
			logger.Info("pinner started", "repository", c.Repository, "queue", build.DeployTaskQueue, "merge binding", c.MergePlaceholder != "")
			return nil
		},
		w.Stop,
	))
}

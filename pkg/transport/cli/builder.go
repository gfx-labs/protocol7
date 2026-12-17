package cli

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"go.uber.org/fx"

	"github.com/gfx-labs/protocol7/pkg/orchestration/build"
	"github.com/gfx-labs/protocol7/pkg/p7/p7fx"
	"github.com/gfx-labs/protocol7/pkg/transport/githubapi"
	"github.com/gfx-labs/protocol7/pkg/transport/hooks"
)

// builderCommand runs a tenant's image builder (protocol7-selfdev
// docs/image-builder.md): the build.Build workflow and its activities on the
// tenant's build queue, and main builds for pushes from the webhook bus.
type builderCommand struct {
	Temporal temporalFlags `embed:""`
	PDP      pdpFlags      `embed:""`

	GitHubPlaceholder string `name:"github-placeholder" required:"" help:"Placeholder of the tenant's GitHub binding, which PDP swaps for a read token."`

	Registry       string `name:"registry" default:"zot.registry.svc:5000" help:"zot host:port that builds push to."`
	RegistryCAFile string `name:"registry-ca-file" help:"PEM file of zot's CA."`

	BuildKit            string        `name:"buildkit" required:"" help:"buildkitd address, tcp://buildkitd.<namespace>.svc:1234."`
	BuildKitStatefulSet string        `name:"buildkit-statefulset" help:"namespace/name of the buildkitd StatefulSet the builder scales between 0 and 1. Empty leaves it alone."`
	BuildKitIdleAfter   time.Duration `name:"buildkit-idle-after" default:"30m" help:"Idle time after which buildkitd is scaled to zero."`

	HooksURL      string `name:"hooks-url" help:"Webhook bus. Empty builds no pushes."`
	HooksConsumer string `name:"hooks-consumer" help:"Durable consumer granted to the builder, hooks-<tenant>-build."`
	HooksServerID string `name:"hooks-server-id" help:"The bus's SPIFFE ID."`

	Repository   string            `name:"repository" required:"" help:"owner/name of the repository this builder builds."`
	Branch       string            `name:"branch" default:"main" help:"The branch whose pushes are built to warm the cache."`
	DeployOnPush bool              `name:"deploy-on-push" help:"Start build.DeployOnPush on the pin queue for each push in place of the plain main build. A pinner (p7 pinner) must serve that queue."`
	Inputs       []string          `name:"inputs" required:"" help:"Paths whose contents determine the images."`
	Images       []build.ImageSpec `name:"image" required:"" help:"name:package:dockerfile[:target], one per image."`
	WorkDir      string            `name:"work-dir" default:"/work" help:"Directory for checkouts."`
	MaxBuilds    int               `name:"max-concurrent-builds" default:"1" help:"Builds run at once on this tenant's buildkitd."`
	BuildTimeout time.Duration     `name:"build-timeout" default:"30m" help:"Longest single build."`
}

func (c *builderCommand) options() (fx.Option, error) {
	if c.HooksURL != "" && (c.HooksConsumer == "" || c.HooksServerID == "") {
		return nil, errors.New("builder: hooks-url needs hooks-consumer and hooks-server-id")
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
		builderModule,
	), nil
}

// Run starts the builder and blocks until ctx ends.
func (c *builderCommand) Run(ctx context.Context, logger *slog.Logger) error {
	options, err := c.options()
	if err != nil {
		return err
	}
	return p7fx.Run(ctx, logger, options)
}

var builderModule = fx.Module("builder",
	fx.Provide(newBuilderForwarder),
	fx.Invoke(runBuilder),
)

func newBuilderForwarder(lifecycle fx.Lifecycle, shutdowner fx.Shutdowner, pdp *pdpClient, logger *slog.Logger) (*build.Forwarder, error) {
	forwarder, err := build.NewForwarder(pdp)
	if err != nil {
		return nil, err
	}
	var cancel context.CancelFunc
	done := make(chan struct{})
	lifecycle.Append(fx.Hook{
		OnStart: func(context.Context) error {
			var ctx context.Context
			ctx, cancel = context.WithCancel(context.Background())
			go func() {
				defer close(done)
				if err := forwarder.Serve(ctx); err != nil && ctx.Err() == nil {
					logger.Error("builder forwarder stopped", "error", err)
					_ = shutdowner.Shutdown(fx.ExitCode(1))
				}
			}()
			return nil
		},
		OnStop: func(ctx context.Context) error {
			cancel()
			err := forwarder.Close()
			select {
			case <-done:
				return err
			case <-ctx.Done():
				return errors.Join(err, ctx.Err())
			}
		},
	})
	return forwarder, nil
}

func runBuilder(
	lifecycle fx.Lifecycle, shutdowner fx.Shutdowner, c builderCommand,
	temporalClient client.Client, pdp *pdpClient, forwarder *build.Forwarder, logger *slog.Logger,
) error {
	var packages []string
	for _, image := range c.Images {
		packages = append(packages, image.Package)
	}
	github := githubapi.NewThroughPDP(c.GitHubPlaceholder, "")
	gitEnv := []string{"PATH=" + os.Getenv("PATH"), "HTTPS_PROXY=" + forwarder.ProxyURL(), "https_proxy=" + forwarder.ProxyURL()}
	if c.PDP.CAFile != "" {
		gitEnv = append(gitEnv, "GIT_SSL_CAINFO="+c.PDP.CAFile)
	}
	credential := build.WorkloadCredential(c.PDP.SPIFFESocket)
	registryTransport, err := build.TrustingTransport(c.RegistryCAFile)
	if err != nil {
		return fmt.Errorf("builder: registry CA: %w", err)
	}
	solver := build.BuildKit{Address: c.BuildKit, RegistryHost: c.Registry, Credential: credential}
	var scaler *build.Scaler
	if c.BuildKitStatefulSet != "" {
		if scaler, err = build.NewInClusterScaler(c.BuildKitStatefulSet, c.BuildKitIdleAfter); err != nil {
			return err
		}
		solver.Wake = scaler.Wake
	}
	var running atomic.Int64
	activities := &build.Activities{
		Repository: c.Repository, Inputs: c.Inputs, RegistryHost: c.Registry, Packages: packages, WorkDir: c.WorkDir,
		Source:   build.GitSource{ListTree: build.GitHubTree(github), Placeholder: c.GitHubPlaceholder, Env: gitEnv},
		Registry: build.Zot{Host: c.Registry, Credential: credential, Transport: registryTransport},
		Solver:   countingSolver{solver: solver, running: &running},
	}
	builder := &build.Builder{Repository: c.Repository, Images: c.Images, BuildTimeout: c.BuildTimeout}

	w := worker.New(temporalClient, build.TaskQueue, worker.Options{MaxConcurrentActivityExecutionSize: max(c.MaxBuilds, 1) + 3})
	w.RegisterWorkflowWithOptions(builder.Workflow, workflow.RegisterOptions{Name: build.WorkflowName})
	activities.RegisterOn(w)

	var cancel context.CancelFunc
	var wg sync.WaitGroup
	lifecycle.Append(fx.Hook{
		OnStart: func(context.Context) error {
			github.UseHTTP(pdp.Client(30 * time.Second))
			if err := w.Start(); err != nil {
				return err
			}
			var runCtx context.Context
			runCtx, cancel = context.WithCancel(context.Background())
			if scaler != nil {
				wg.Add(1)
				go func() {
					defer wg.Done()
					if err := scaler.Run(runCtx, func() bool { return running.Load() > 0 }); err != nil && runCtx.Err() == nil {
						logger.Error("builder scaler stopped", "error", err)
						_ = shutdowner.Shutdown(fx.ExitCode(1))
					}
				}()
			}
			if c.HooksURL != "" {
				handler := build.PushHandler{Repository: c.Repository, Branch: c.Branch, Inputs: c.Inputs, Temporal: temporalClient, Deploy: c.DeployOnPush}
				// The bus only warms the cache for pushes. A builder that cannot reach
				// it still serves the build queue, so a failure is logged and tried
				// again, and never ends the builder.
				wg.Add(1)
				go func() {
					defer wg.Done()
					if err := hooks.SubscribeRetrying(runCtx, logger,
						hooks.SubscriberConfig{URL: c.HooksURL, Consumer: c.HooksConsumer, SPIFFESocket: c.PDP.SPIFFESocket, ServerID: c.HooksServerID},
						pushDelivery(handler)); err != nil && runCtx.Err() == nil {
						logger.Error("builder push subscriber stopped", "error", err)
						_ = shutdowner.Shutdown(fx.ExitCode(1))
					}
				}()
			}
			logger.Info("builder started", "repository", c.Repository, "images", len(c.Images), "queue", build.TaskQueue)
			return nil
		},
		OnStop: func(ctx context.Context) error {
			cancel()
			w.Stop()
			done := make(chan struct{})
			go func() { defer close(done); wg.Wait() }()
			select {
			case <-done:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		},
	})
	return nil
}

// pushDelivery hands a bus delivery from GitHub to the push handler and
// acknowledges every other one. The receiver sets Hook-Source to the route a
// delivery came in on ("/github/gfx-agent", "/github/oku-trade"), so a GitHub
// delivery is told by that prefix and by its bus subject, hooks.github.*.
func pushDelivery(handler interface {
	Handle(ctx context.Context, event string, body []byte) error
}) func(context.Context, hooks.Delivery) error {
	return func(ctx context.Context, delivery hooks.Delivery) error {
		if !fromGitHub(delivery) {
			return nil
		}
		return handler.Handle(ctx, delivery.Event, delivery.Body)
	}
}

func fromGitHub(delivery hooks.Delivery) bool {
	return delivery.Source == "github" || strings.HasPrefix(delivery.Source, "/github/") || strings.HasPrefix(delivery.Subject, "hooks.github.")
}

// countingSolver counts running solves, so buildkitd is not scaled down
// under a build.
type countingSolver struct {
	solver  build.Solver
	running *atomic.Int64
}

func (s countingSolver) Solve(ctx context.Context, job build.SolveJob, progress func(string)) (string, error) {
	s.running.Add(1)
	defer s.running.Add(-1)
	return s.solver.Solve(ctx, job, progress)
}

// Package kubernetes is the kubernetes backend: one pod per session, or the
// worker pods of a pool that many sessions share (see pool.go). Its
// worker polls the queue p7-kubernetes and only creates and deletes pods. The
// session's activities then run in the session's pod, where `p7
// session` runs the host session manager for that one session on its own
// queue.
//
// It calls the Kubernetes API with plain HTTP and the pod's service account
// token, because it needs three calls: create, read and delete a pod.
package kubernetes

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/gfx-labs/protocol7/pkg/domain"
	"github.com/gfx-labs/protocol7/pkg/execution/snapshot"
	"github.com/gfx-labs/protocol7/pkg/internal/kubehttp"
)

// Labels and annotations every session pod carries.
const (
	// LabelSession holds the session ID. A ClusterSPIFFEID can render the
	// pod's identity from it, and only this worker sets it.
	LabelSession = "p7.gfx-labs.io/session"
	// LabelPool holds the name of the pool whose worker a pod is. It carries
	// no LabelSession: the pod's identity is the pool's. LabelWorker holds the
	// worker's slot. Only this worker sets them.
	LabelPool   = "p7.gfx-labs.io/pool"
	LabelWorker = "p7.gfx-labs.io/worker"
	// LabelManaged marks a pod this backend created.
	LabelManaged = "p7.gfx-labs.io/managed"
	// AnnotationOwner holds the ID of the workflow that opened the session.
	AnnotationOwner = "p7.gfx-labs.io/owner"
	// AnnotationOpenTimeout holds how long the pod may take to become ready,
	// as a Go duration.
	AnnotationOpenTimeout = "p7.gfx-labs.io/open-timeout"
	// EnvSession and EnvTaskQueue tell `p7 session` which session it
	// serves and which queue it polls.
	EnvSession = "P7_SESSION"
	// EnvPool and EnvWorker replace EnvSession in a pool worker's pod: the
	// pool it serves and its slot.
	EnvPool      = "P7_POOL"
	EnvWorker    = "P7_WORKER"
	EnvTaskQueue = "P7_TASK_QUEUE"
)

// Config configures the backend.
type Config struct {
	// Namespace is where session pods are created.
	Namespace string
	// TemplateFile holds a pod manifest in JSON, the deployment's template
	// for every session pod. The worker sets its name, its labels, the owner
	// annotation and the two environment variables of the container named
	// SessionContainer. It is read once per pod, so a new template applies
	// to the next session.
	TemplateFile string
	// SessionContainer names the container that runs `p7 session`.
	SessionContainer string
	// APIServer is the Kubernetes API. Empty is the in-cluster address.
	APIServer string
	// TokenFile and CAFile are the service account's. Empty are the
	// in-cluster paths.
	TokenFile string
	CAFile    string
	// Snapshots is where the sessions' snapshots are kept, if they are.
	// Deleting a session's pod then also deletes its snapshot, which the
	// pod's worker only writes while the session is open.
	Snapshots snapshot.Config
	// ReconcileInterval is how often the worker looks for pods that nothing
	// owns. Zero is five minutes.
	ReconcileInterval time.Duration
	// OpenTimeout is the time a pod may take to become ready when its
	// request named none. Zero is fifteen minutes.
	OpenTimeout time.Duration
	// LeaseName is the Lease, in Namespace, that the replicas of `p7 pods`
	// campaign for: the holder reconciles and the others wait. Empty is
	// p7-pods-reconciler.
	LeaseName string
	// LeaseDuration is how long a replica that died keeps the lease before
	// another takes over. The holder renews it about every LeaseDuration/7.5,
	// and one that stops cleanly releases it. Zero is fifteen seconds.
	LeaseDuration time.Duration
	// Identity names this replica in the lease. Empty is the host name and a
	// random suffix.
	Identity string
}

// Pods creates and deletes session pods.
type Pods struct {
	config    Config
	api       *kubehttp.Client
	logger    *slog.Logger
	snapshots *snapshot.Store
	identity  string
}

// New returns the backend. It reads the CA file now and the token on each
// call, since the kubelet replaces it.
func New(config Config, logger *slog.Logger) (*Pods, error) {
	if config.Namespace == "" || config.TemplateFile == "" || config.SessionContainer == "" {
		return nil, errors.New("kubernetes backend: Namespace, TemplateFile and SessionContainer are required")
	}
	api, err := kubehttp.New(kubehttp.Config{
		APIServer: config.APIServer,
		TokenFile: config.TokenFile,
		CAFile:    config.CAFile,
	})
	if err != nil {
		return nil, fmt.Errorf("kubernetes backend: %w", err)
	}
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	pods := &Pods{config: config, api: api, logger: logger, identity: config.Identity}
	if pods.identity == "" {
		pods.identity = newIdentity()
	}
	if err := config.Snapshots.Validate(); err != nil {
		return nil, fmt.Errorf("kubernetes backend: %w", err)
	}
	if config.Snapshots.Enabled() {
		var err error
		if pods.snapshots, err = snapshot.New(config.Snapshots, logger); err != nil {
			return nil, fmt.Errorf("kubernetes backend: %w", err)
		}
	}
	return pods, nil
}

// PodName is the name of a session's pod.
func PodName(session string) string { return "p7-session-" + session }

// Register adds the backend's activities to a worker.
func (p *Pods) Register(w worker.Worker) {
	w.RegisterActivityWithOptions(p.Start, activity.RegisterOptions{Name: domain.ActivityStartSessionPod})
	w.RegisterActivityWithOptions(p.Delete, activity.RegisterOptions{Name: domain.ActivityDeleteSessionPod})
}

// NewWorker returns a Temporal worker on the backend's queue.
func NewWorker(temporalClient client.Client, pods *Pods) worker.Worker {
	w := worker.New(temporalClient, domain.KubernetesQueue, worker.Options{})
	pods.Register(w)
	w.RegisterWorkflowWithOptions(ProbeSessionPod, workflow.RegisterOptions{Name: domain.WorkflowProbeSessionPod})
	registerPools(w, pods, temporalClient)
	return w
}

// Start creates a session's pod, unless it exists. It returns once the
// API server accepted it. The session's worker polls the returned queue once
// the pod runs.
func (p *Pods) Start(ctx context.Context, request domain.PodRequest) (domain.PodHandle, error) {
	handle := domain.PodHandle{Name: PodName(request.Session), TaskQueue: domain.SessionQueue(request.Session)}
	annotations := map[string]string{}
	if request.Owner != "" {
		annotations[AnnotationOwner] = request.Owner
	}
	if request.OpenTimeout > 0 {
		annotations[AnnotationOpenTimeout] = request.OpenTimeout.String()
	}
	created, err := p.createPod(ctx, podSpec{
		name:        handle.Name,
		labels:      map[string]string{LabelSession: request.Session},
		annotations: annotations,
		env:         map[string]string{EnvSession: request.Session, EnvTaskQueue: handle.TaskQueue},
	})
	if err != nil {
		return handle, err
	}
	if created {
		p.logger.Info("session pod created", "session", request.Session, "pod", handle.Name, "owner", request.Owner)
	}
	return handle, nil
}

// Delete deletes a session's pod. A pod that is gone is not an error.
//
// With snapshots it waits until the pod is gone, which is after its worker
// has stopped, and then deletes the session's snapshot. A worker that is
// stopping writes snapshots of its open sessions, so the snapshot of a
// session that was not closed first would otherwise come back. It
// heartbeats while it waits, and the workflow allows it 20 minutes.
func (p *Pods) Delete(ctx context.Context, request domain.PodRequest) error {
	err := p.deletePod(ctx, PodName(request.Session), "")
	if err != nil {
		return err
	}
	p.logger.Info("session pod deleted", "session", request.Session, "pod", PodName(request.Session))
	return p.deleteSnapshotWhenGone(ctx, request.Session)
}

// deletePod deletes a pod. With a uid it deletes that pod only, not one
// that took its name. A pod that is gone is not an error.
func (p *Pods) deletePod(ctx context.Context, name, uid string) error {
	var body any
	if uid != "" {
		body = map[string]any{"preconditions": map[string]any{"uid": uid}}
	}
	err := p.do(ctx, http.MethodDelete, p.podsPath()+"/"+name, body, nil)
	if isStatus(err, http.StatusNotFound) || (uid != "" && isStatus(err, http.StatusConflict)) {
		return nil
	}
	return err
}

// deleteSnapshotWhenGone waits until the session's pod is gone, and deletes
// the session's snapshot. It does nothing without snapshots.
func (p *Pods) deleteSnapshotWhenGone(ctx context.Context, session string) error {
	if p.snapshots == nil {
		return nil
	}
	if err := p.waitGone(ctx, PodName(session)); err != nil {
		return err
	}
	return p.snapshots.Delete(ctx, session)
}

// waitGone waits until a read of the pod finds nothing, and heartbeats
// while it does.
func (p *Pods) waitGone(ctx context.Context, name string) error {
	path := p.podsPath() + "/" + name
	var err error
	for err == nil {
		// The pod is still there until a read finds nothing.
		select {
		case <-ctx.Done():
			return fmt.Errorf("wait for the pod %s to end: %w", name, ctx.Err())
		case <-time.After(podPoll):
		}
		if activity.IsActivity(ctx) {
			activity.RecordHeartbeat(ctx)
		}
		err = p.do(ctx, http.MethodGet, path, nil, nil)
	}
	if !isStatus(err, http.StatusNotFound) {
		return err
	}
	return nil
}

// podPoll is how often Delete looks for a pod that is ending.
const podPoll = time.Second

func (p *Pods) podsPath() string { return "/api/v1/namespaces/" + p.config.Namespace + "/pods" }

// podSpec describes per-pod metadata and container mutations applied on top of
// the pod template for either a session pod or a pool worker pod.
type podSpec struct {
	name        string
	labels      map[string]string
	annotations map[string]string
	env         map[string]string
	customize   func(container map[string]any) error
}

// createPod renders spec from the template and posts it to the API server.
// created is false with a nil error when a pod with the same name already exists.
func (p *Pods) createPod(ctx context.Context, spec podSpec) (created bool, err error) {
	pod, err := p.renderPod(spec)
	if err != nil {
		return false, temporal.NewNonRetryableApplicationError(err.Error(), "PodTemplate", err)
	}
	err = p.do(ctx, http.MethodPost, p.podsPath(), pod, nil)
	switch {
	case err == nil:
		return true, nil
	case isStatus(err, http.StatusConflict):
		return false, nil
	default:
		return false, err
	}
}

// renderPod makes a pod manifest from the template with spec applied.
func (p *Pods) renderPod(spec podSpec) (map[string]any, error) {
	pod, container, err := p.template()
	if err != nil {
		return nil, err
	}
	metadata := namePod(pod, spec.name)
	labels := object(metadata, "labels")
	labels[LabelManaged] = "true"
	for k, v := range spec.labels {
		labels[k] = v
	}
	if len(spec.annotations) > 0 {
		annotations := object(metadata, "annotations")
		for k, v := range spec.annotations {
			annotations[k] = v
		}
	}
	setEnv(container, spec.env)
	if spec.customize != nil {
		if err := spec.customize(container); err != nil {
			return nil, err
		}
	}
	return pod, nil
}

// namePod names a pod and returns its metadata. A template with a subdomain also
// gets the name as its hostname: Kubernetes publishes the DNS name
// <hostname>.<subdomain> of a pod only when spec.hostname is set, and the pod
// name alone gives none. The file server in a session's pod is found by that
// name (http://p7-session-<session>.p7-session:8788). A name that is no DNS
// label is left without a hostname, which the API server would refuse.
func namePod(pod map[string]any, podName string) map[string]any {
	metadata := object(pod, "metadata")
	metadata["name"] = podName
	spec := object(pod, "spec")
	if subdomain, _ := spec["subdomain"].(string); subdomain != "" && len(podName) <= 63 {
		spec["hostname"] = podName
	}
	return metadata
}

// template reads the pod template and returns it with the container that
// runs `p7 session`. The pod has the namespace, no status, and none of the
// fields that a template copied from a live pod could carry.
func (p *Pods) template() (pod, container map[string]any, err error) {
	raw, err := os.ReadFile(p.config.TemplateFile)
	if err != nil {
		return nil, nil, fmt.Errorf("read the session pod template: %w", err)
	}
	if err := json.Unmarshal(raw, &pod); err != nil {
		return nil, nil, fmt.Errorf("the session pod template %s is not JSON: %w", p.config.TemplateFile, err)
	}
	pod["apiVersion"], pod["kind"] = "v1", "Pod"
	metadata := object(pod, "metadata")
	for _, field := range []string{"generateName", "resourceVersion", "uid", "creationTimestamp", "ownerReferences"} {
		delete(metadata, field)
	}
	metadata["namespace"] = p.config.Namespace
	labels := object(metadata, "labels")
	// The labels that name what the pod serves are set by the caller.
	for _, label := range []string{LabelSession, LabelPool, LabelWorker} {
		delete(labels, label)
	}
	delete(pod, "status")
	containers, _ := object(pod, "spec")["containers"].([]any)
	for _, entry := range containers {
		if named, ok := entry.(map[string]any); ok && named["name"] == p.config.SessionContainer {
			return pod, named, nil
		}
	}
	return nil, nil, fmt.Errorf("the session pod template has no container named %q", p.config.SessionContainer)
}

// setEnv sets variables of a container, and removes those of the template
// that name what the pod serves.
func setEnv(container map[string]any, set map[string]string) {
	env, _ := container["env"].([]any)
	var kept []any
	for _, variable := range env {
		if named, ok := variable.(map[string]any); ok {
			switch named["name"] {
			case EnvSession, EnvPool, EnvWorker, EnvTaskQueue:
				continue
			}
		}
		kept = append(kept, variable)
	}
	for _, name := range []string{EnvSession, EnvPool, EnvWorker, EnvTaskQueue} {
		if value, ok := set[name]; ok {
			kept = append(kept, map[string]any{"name": name, "value": value})
		}
	}
	container["env"] = kept
}

func object(parent map[string]any, key string) map[string]any {
	if child, ok := parent[key].(map[string]any); ok {
		return child
	}
	child := map[string]any{}
	parent[key] = child
	return child
}

func isStatus(err error, code int) bool {
	return kubehttp.IsStatus(err, code)
}

func (p *Pods) do(ctx context.Context, method, path string, body, result any) error {
	err := p.api.Do(ctx, method, path, body, result)
	var status *kubehttp.StatusError
	if errors.As(err, &status) {
		// A request the API server refuses is refused on every retry.
		switch status.Code {
		case http.StatusBadRequest, http.StatusUnauthorized, http.StatusForbidden, http.StatusUnprocessableEntity:
			return temporal.NewNonRetryableApplicationError(status.Error(), "KubernetesRefused", status)
		}
	}
	return err
}

package build

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net/url"
	"path"
	"strconv"
	"strings"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/gfx-labs/protocol7/pkg/transport/githubapi"
)

// Deploy on push: a push to the deploy branch is built, and when the build
// changes the digests that the manifests pin, a pull request that rewrites only
// those "# p7-image:" lines is opened and merged under the pin-only auto-merge
// rules of AutoMergePull. The builder's push subscriber (PushHandler) starts
// DeployWorkflowName in place of the main build, and the workflow runs on the
// pin queue, in a worker with the tenant's pull request credentials
// (PullActivities). The builder itself still only reads.
const (
	// DeployWorkflowName is the registered name of the deploy workflow.
	DeployWorkflowName = "build.DeployOnPush"
	// DeployTaskQueue is the queue of the worker that runs it, next to the build queue.
	DeployTaskQueue = "pin"

	ActivityClassifyPush    = "build.ClassifyPush"
	ActivityPlanPin         = "build.PlanPin"
	ActivityEnsurePinBranch = "build.EnsurePinBranch"
	ActivityOpenPinPull     = "build.OpenPinPull"
	ActivityCommentPinPull  = "build.CommentPinPull"
)

// PinBranchPrefix starts the name of every branch the deploy workflow opens. It
// starts with "chat/", which is what MergePinPull accepts as a PR maker's own
// branch.
const PinBranchPrefix = "chat/pin-"

// maxRetargets bounds how often a deploy follows a moving branch head.
const maxRetargets = 3

// PinBranchName is the branch that pins the images built at a commit.
func PinBranchName(commit string) string { return PinBranchPrefix + commit[:12] }

// DeployRequest names the push to deploy.
type DeployRequest struct {
	// Repository is owner/name.
	Repository string
	// Branch is the deploy branch, which must be the repository's default branch.
	Branch string
	// Commit is the head of the push, the full lowercase SHA.
	Commit string
	// Before is the branch's head before the push, which a push of several
	// commits is classified against. Empty or all zeros (a new branch) uses the
	// commit's only parent.
	Before string
}

// Validate rejects a malformed request.
func (r DeployRequest) Validate() error {
	switch {
	case !repositoryPattern.MatchString(r.Repository):
		return fmt.Errorf("build: repository %q is not owner/name", r.Repository)
	case !commitPattern.MatchString(r.Commit):
		return fmt.Errorf("build: commit %q is not a full lowercase SHA", r.Commit)
	case r.Branch == "" || strings.Contains(r.Branch, ".."):
		return fmt.Errorf("build: branch %q is not a branch name", r.Branch)
	}
	return nil
}

// Outcomes of DeployOnPush.
const (
	// OutcomeSkippedPinRewrite: the push is itself a pin rewrite, so nothing is built into another.
	OutcomeSkippedPinRewrite = "skipped-pin-rewrite"
	// OutcomePinsCurrent: the manifests already pin the built digests.
	OutcomePinsCurrent = "pins-current"
	// OutcomeSuperseded: the branch moved past the commit and kept moving, so the
	// deploy gave up after following it (maxRetargets times).
	OutcomeSuperseded = "superseded"
	// OutcomeDisabled: pin-only auto-merge is not enabled for the repository.
	OutcomeDisabled = "disabled"
	// OutcomeMerged: the pin pull request was merged.
	OutcomeMerged = "merged"
	// OutcomeOpen: the pin pull request was opened and left for normal review.
	OutcomeOpen = "open"
)

// DeployResult is what DeployOnPush returns.
type DeployResult struct {
	Outcome     string
	PullRequest int
	Reason      string
	// Build is the build of the pushed commit, empty when the push was skipped before it.
	Build Result
}

// ClassifyRequest asks ActivityClassifyPush about a pushed commit.
type ClassifyRequest struct {
	Repository string
	Commit     string
	// Before is DeployRequest.Before.
	Before string
}

// PushClass is the answer of ActivityClassifyPush.
type PushClass struct {
	// PinRewrite is true when the commit's tree differs from its only parent's
	// in nothing but the references of marked image lines (IsPinRewrite).
	PinRewrite bool
	// CommittedAt is the commit's committer time, the start of the deploy clock.
	CommittedAt time.Time
}

// PlanRequest asks ActivityPlanPin whether a build's pins need a pull request.
type PlanRequest struct {
	DeployRequest
	Result Result
}

// PinPlan is the answer of ActivityPlanPin.
type PinPlan struct {
	// Outcome is empty when a pin pull request is needed, and an Outcome otherwise.
	Outcome string
	Reason  string
	// Head is the branch's head when the outcome is OutcomeSuperseded.
	Head string
}

// OpenPullRequest asks ActivityOpenPinPull to open the pin pull request.
type OpenPullRequest struct {
	DeployRequest
	// Head is the pin commit on PinBranchName(Commit).
	Head   string
	Result Result
}

// CommentRequest asks ActivityCommentPinPull to comment on the pin pull request.
type CommentRequest struct {
	Repository string
	Number     int
	Body       string
}

// DeployOnPush builds a pushed commit and, when the manifests do not pin the
// built digests, opens and merges the pull request that does. It never loops:
// the push of a pin pull request's own merge is a pin rewrite and is skipped
// after its (reused) build. The merge follows AutoMergePull's rules.
func DeployOnPush(ctx workflow.Context, request DeployRequest) (DeployResult, error) {
	started := workflow.Now(ctx)
	if err := request.Validate(); err != nil {
		return DeployResult{}, temporal.NewNonRetryableApplicationError(err.Error(), ErrorNotAllowed, err)
	}
	quick := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 5 * time.Minute,
		RetryPolicy:         &temporal.RetryPolicy{MaximumAttempts: 3},
	})
	var class PushClass
	if err := workflow.ExecuteActivity(quick, ActivityClassifyPush, ClassifyRequest{Repository: request.Repository, Commit: request.Commit, Before: request.Before}).Get(ctx, &class); err != nil {
		return DeployResult{}, err
	}
	// The commit that is built and pinned. It is the push's head, and moves to
	// the branch's head when the branch moved while the build ran: the pin goes
	// on the head, whose inputs may differ from the pushed commit's, and a build
	// of the head is the build of everything that landed since. A push that
	// touched no input starts no deploy of its own, so nobody else would do it.
	var (
		result   Result
		built    time.Time
		plan     PinPlan
		deployed DeployResult
	)
	for retarget := 0; ; retarget++ {
		var err error
		// The main build of the push, as the builder's own subscriber ran it
		// before: it warms the cache and tags main-<commit>-<name>. For a pin
		// rewrite it finds the inputs tags and only adds the tag.
		result, err = Build(ctx, Request{Repository: request.Repository, Commit: request.Commit, Trigger: TriggerMain}, BuildOptions{Timeout: time.Hour})
		if err != nil {
			return DeployResult{}, err
		}
		deployed.Build = result
		if retarget == 0 && class.PinRewrite {
			deployed.Outcome, deployed.Reason = OutcomeSkippedPinRewrite, "the push only rewrites image pins"
			return deployed, nil
		}
		built = workflow.Now(ctx)
		if err := workflow.ExecuteActivity(quick, ActivityPlanPin, PlanRequest{DeployRequest: request, Result: result}).Get(ctx, &plan); err != nil {
			return DeployResult{}, err
		}
		if plan.Outcome != OutcomeSuperseded || plan.Head == "" || retarget == maxRetargets {
			break
		}
		request.Commit, request.Before = plan.Head, ""
	}
	if plan.Outcome != "" {
		deployed.Outcome, deployed.Reason = plan.Outcome, plan.Reason
		return deployed, nil
	}
	branch := BranchRequest{Repository: request.Repository, Branch: PinBranchName(request.Commit)}
	if err := workflow.ExecuteActivity(quick, ActivityEnsurePinBranch, PlanRequest{DeployRequest: request, Result: result}).Get(ctx, nil); err != nil {
		return DeployResult{}, err
	}
	var head string
	if err := workflow.ExecuteActivity(quick, ActivityPinBranch, PinRequest{BranchRequest: branch, Result: result}).Get(ctx, &head); err != nil {
		return DeployResult{}, err
	}
	var number int
	if err := workflow.ExecuteActivity(quick, ActivityOpenPinPull, OpenPullRequest{DeployRequest: request, Head: head, Result: result}).Get(ctx, &number); err != nil {
		return DeployResult{}, err
	}
	if number == 0 {
		deployed.Outcome, deployed.Reason = OutcomeSuperseded, "the branch moved on while the pin was made"
		return deployed, nil
	}
	deployed.PullRequest = number
	opened := workflow.Now(ctx)
	status, err := AutoMergePull(ctx, PullRequest{BranchRequest: branch, Number: number, Head: head}, time.Hour)
	if err != nil {
		return DeployResult{}, err
	}
	deployed.Outcome, deployed.Reason = OutcomeOpen, status.Reason
	if status.Merged {
		deployed.Outcome = OutcomeMerged
	}
	finished := workflow.Now(ctx)
	// The clock the issue asked for, on the pull request itself: how long the
	// push waited for its build, for the pull request and for its merge. The
	// rollout that follows the merge is Flux's, and is read from the cluster.
	body := fmt.Sprintf("Deploy on push of %s (%s).\n\n- committed at %s\n- build finished after %s (reused: %t, build %s)\n- pull request opened after %s\n- %s after %s\n\nThe rollout starts when Flux applies the merge commit.",
		request.Commit, request.Branch, class.CommittedAt.UTC().Format(time.RFC3339),
		built.Sub(started).Round(time.Second), result.Reused, result.Duration.Round(time.Second),
		opened.Sub(started).Round(time.Second), deployed.Outcome, finished.Sub(started).Round(time.Second))
	if class.CommittedAt.After(time.Time{}) {
		body += fmt.Sprintf(" From the commit to the end of this workflow: %s.", finished.Sub(class.CommittedAt).Round(time.Second))
	}
	if err := workflow.ExecuteActivity(quick, ActivityCommentPinPull, CommentRequest{Repository: request.Repository, Number: number, Body: body}).Get(ctx, nil); err != nil {
		// A missing comment must not undo a merge.
		workflow.GetLogger(ctx).Warn("deploy timing comment failed", "error", err)
	}
	return deployed, nil
}

// RegisterOn registers the pin and merge activities under the contract's names.
func (a *PullActivities) RegisterOn(worker Register) {
	worker.RegisterActivity(ActivityBranchHead, a.BranchHead)
	worker.RegisterActivity(ActivityPinBranch, a.PinBranch)
	worker.RegisterActivity(ActivityPinMergeEnabled, a.PinMergeEnabled)
	worker.RegisterActivity(ActivityMergePinPull, a.MergePinPull)
	worker.RegisterActivity(ActivityClassifyPush, a.ClassifyPush)
	worker.RegisterActivity(ActivityPlanPin, a.PlanPin)
	worker.RegisterActivity(ActivityEnsurePinBranch, a.EnsurePinBranch)
	worker.RegisterActivity(ActivityOpenPinPull, a.OpenPinPull)
	worker.RegisterActivity(ActivityCommentPinPull, a.CommentPinPull)
}

// ClassifyPush says whether a pushed commit is a pin rewrite of its parent. A
// commit with no parent or several (a merge commit) is not.
func (a *PullActivities) ClassifyPush(ctx context.Context, request ClassifyRequest) (PushClass, error) {
	if !a.enabled(request.Repository) || !commitPattern.MatchString(request.Commit) {
		return PushClass{}, temporal.NewNonRetryableApplicationError("build: classify request is not enabled or has no valid commit", ErrorNotAllowed, nil)
	}
	prefix := "/repos/" + request.Repository
	var commit struct {
		Parents   []struct{ SHA string } `json:"parents"`
		Committer struct {
			Date time.Time `json:"date"`
		} `json:"committer"`
	}
	if err := a.GitHub.Do(ctx, "GET", prefix+"/git/commits/"+request.Commit, nil, &commit); err != nil {
		return PushClass{}, githubapi.Settle(err)
	}
	class := PushClass{CommittedAt: commit.Committer.Date}
	// The push is compared with the branch as it was before it, so a push of
	// several commits is a pin rewrite only as a whole. Without a usable
	// "before" it is the head commit and its only parent.
	base := ""
	if commitPattern.MatchString(request.Before) && request.Before != strings.Repeat("0", 40) {
		base = request.Before
	} else if len(commit.Parents) == 1 {
		base = commit.Parents[0].SHA
	}
	if base == "" {
		return class, nil
	}
	before, after, err := a.changedTrees(ctx, prefix, base, request.Commit)
	if githubapi.IsStatus(err, 404) || githubapi.IsStatus(err, 422) {
		// A forced push can leave "before" unknown to GitHub: not a pin rewrite.
		return class, nil
	}
	if err != nil {
		return PushClass{}, err
	}
	class.PinRewrite = IsPinRewrite(before, after)
	return class, nil
}

// changedTrees is pinTrees for a diff: the YAML blobs under kubernetes/ that
// differ are read in full, and every other entry, equal or not, is its mode,
// type and object ID, so a push that touches few files reads few blobs.
func (a *PullActivities) changedTrees(ctx context.Context, prefix, base, head string) (map[string]string, map[string]string, error) {
	type entry struct{ Path, SHA, Mode, Type string }
	list := func(commit string) (map[string]entry, error) {
		var tree struct {
			Truncated bool
			Tree      []entry
		}
		if err := a.GitHub.Do(ctx, "GET", prefix+"/git/trees/"+commit+"?recursive=1", nil, &tree); err != nil {
			return nil, githubapi.Settle(err)
		}
		if tree.Truncated {
			return nil, fmt.Errorf("build: push tree is truncated")
		}
		entries := make(map[string]entry, len(tree.Tree))
		for _, e := range tree.Tree {
			if e.Type != "tree" {
				entries[e.Path] = e
			}
		}
		return entries, nil
	}
	before, err := list(base)
	if err != nil {
		return nil, nil, err
	}
	after, err := list(head)
	if err != nil {
		return nil, nil, err
	}
	read := func(e entry, other entry, ok bool) (string, error) {
		value := e.Mode + ":" + e.Type + ":" + e.SHA
		differs := !ok || other.SHA != e.SHA || other.Mode != e.Mode || other.Type != e.Type
		if !differs || !strings.HasPrefix(e.Path, "kubernetes/") || (path.Ext(e.Path) != ".yaml" && path.Ext(e.Path) != ".yml") || e.Type != "blob" || e.Mode != "100644" {
			return value, nil
		}
		var blob struct{ Content, Encoding string }
		if err := a.GitHub.Do(ctx, "GET", prefix+"/git/blobs/"+e.SHA, nil, &blob); err != nil {
			return "", githubapi.Settle(err)
		}
		if blob.Encoding != "base64" {
			return "", fmt.Errorf("build: unsupported blob encoding %q", blob.Encoding)
		}
		content, err := base64.StdEncoding.DecodeString(strings.ReplaceAll(blob.Content, "\n", ""))
		return string(content), err
	}
	files := func(entries, others map[string]entry) (map[string]string, error) {
		out := make(map[string]string, len(entries))
		for name, e := range entries {
			other, ok := others[name]
			value, err := read(e, other, ok)
			if err != nil {
				return nil, err
			}
			out[name] = value
		}
		return out, nil
	}
	beforeFiles, err := files(before, after)
	if err != nil {
		return nil, nil, err
	}
	afterFiles, err := files(after, before)
	return beforeFiles, afterFiles, err
}

// PlanPin decides whether the build's digests need a pull request. It needs one
// only when pin-only merging is enabled, the commit is still the branch's head
// and PinFiles changes at least one line of its manifests.
func (a *PullActivities) PlanPin(ctx context.Context, request PlanRequest) (PinPlan, error) {
	if err := request.Validate(); err != nil || request.Result.Commit != request.Commit || len(request.Result.Images) == 0 || !a.enabled(request.Repository) {
		return PinPlan{}, temporal.NewNonRetryableApplicationError("build: pin plan is not enabled or has no valid build", ErrorNotAllowed, nil)
	}
	if enabled, _ := a.PinMergeEnabled(ctx, request.Repository); !enabled {
		return PinPlan{Outcome: OutcomeDisabled, Reason: "pin-only auto-merge is not enabled"}, nil
	}
	head, err := a.BranchHead(ctx, BranchRequest{Repository: request.Repository, Branch: request.Branch})
	if err != nil {
		return PinPlan{}, err
	}
	if head != request.Commit {
		return PinPlan{Outcome: OutcomeSuperseded, Reason: "the branch moved on to " + head, Head: head}, nil
	}
	files, _, _, err := a.manifestFiles(ctx, "/repos/"+request.Repository+"/git/", request.Commit)
	if err != nil {
		return PinPlan{}, err
	}
	changed, err := PinFiles(files, a.Registry, request.Result.Images)
	if err != nil {
		return PinPlan{}, temporal.NewNonRetryableApplicationError(err.Error(), ErrorNotAllowed, err)
	}
	if len(changed) == 0 {
		return PinPlan{Outcome: OutcomePinsCurrent, Reason: "the manifests already pin the built digests"}, nil
	}
	return PinPlan{}, nil
}

// EnsurePinBranch creates the pin branch at the built commit. A branch that
// exists is left to PinBranch, which accepts it only at the commit or at its
// own pin commit.
func (a *PullActivities) EnsurePinBranch(ctx context.Context, request PlanRequest) error {
	if err := request.Validate(); err != nil || !a.enabled(request.Repository) {
		return temporal.NewNonRetryableApplicationError("build: pin branch is not enabled or has no valid commit", ErrorNotAllowed, nil)
	}
	err := a.GitHub.Do(ctx, "POST", "/repos/"+request.Repository+"/git/refs", map[string]any{"ref": "refs/heads/" + PinBranchName(request.Commit), "sha": request.Commit}, nil)
	if githubapi.IsStatus(err, 422) {
		return nil
	}
	return githubapi.Settle(err)
}

// OpenPinPull opens the pull request of the pin branch, or returns the open
// one, and closes the pin pull requests of earlier pushes that nobody merged.
func (a *PullActivities) OpenPinPull(ctx context.Context, request OpenPullRequest) (int, error) {
	if err := request.Validate(); err != nil || !commitPattern.MatchString(request.Head) || !a.enabled(request.Repository) || len(request.Result.Images) == 0 {
		return 0, temporal.NewNonRetryableApplicationError("build: pin pull request is not enabled or has no valid head", ErrorNotAllowed, nil)
	}
	// A deploy that lost the race to a newer head must not open (or close) pull
	// requests: zero tells the workflow to follow the branch.
	if head, err := a.BranchHead(ctx, BranchRequest{Repository: request.Repository, Branch: request.Branch}); err != nil {
		return 0, err
	} else if head != request.Commit {
		return 0, nil
	}
	prefix := "/repos/" + request.Repository
	branch := PinBranchName(request.Commit)
	var open []struct {
		Number int
		Head   struct {
			Ref  string
			Repo struct {
				FullName string `json:"full_name"`
			}
		}
	}
	query := url.Values{"state": {"open"}, "base": {request.Branch}, "per_page": {"100"}}
	if err := a.GitHub.Do(ctx, "GET", prefix+"/pulls?"+query.Encode(), nil, &open); err != nil {
		return 0, githubapi.Settle(err)
	}
	number := 0
	var earlier []int
	for _, pull := range open {
		if !strings.HasPrefix(pull.Head.Ref, PinBranchPrefix) || !strings.EqualFold(pull.Head.Repo.FullName, request.Repository) {
			continue
		}
		if pull.Head.Ref == branch {
			number = pull.Number
		} else {
			earlier = append(earlier, pull.Number)
		}
	}
	if number == 0 {
		var lines []string
		for _, image := range request.Result.Images {
			lines = append(lines, fmt.Sprintf("- `%s`: `%s`", image.Name, image.Digest))
		}
		body := "Pins the images built from " + request.Commit + " (`" + request.Branch + "`). Only the `# p7-image:` lines under `kubernetes/` change, and the builder's own pin-only auto-merge merges it once the exact-head CI passes.\n\n" + strings.Join(lines, "\n")
		var created struct{ Number int }
		err := a.GitHub.Do(ctx, "POST", prefix+"/pulls", map[string]any{
			"title": "pin: builder images for " + request.Commit[:12],
			"head":  branch, "base": request.Branch, "body": body,
		}, &created)
		if err != nil {
			return 0, githubapi.Settle(err)
		}
		number = created.Number
	}
	// Close the pin pull requests that came before this one and were not merged.
	// A newer one (a higher number, opened by a newer deploy) is left alone.
	for _, other := range earlier {
		if other >= number {
			continue
		}
		note := "Superseded by the pin of " + request.Commit + " in #" + strconv.Itoa(number) + "."
		if err := a.GitHub.Do(ctx, "POST", fmt.Sprintf("%s/issues/%d/comments", prefix, other), map[string]string{"body": note}, nil); err != nil {
			return 0, githubapi.Settle(err)
		}
		if err := a.GitHub.Do(ctx, "PATCH", fmt.Sprintf("%s/pulls/%d", prefix, other), map[string]string{"state": "closed"}, nil); err != nil {
			return 0, githubapi.Settle(err)
		}
	}
	return number, nil
}

// CommentPinPull comments on the pin pull request.
func (a *PullActivities) CommentPinPull(ctx context.Context, request CommentRequest) error {
	if !a.enabled(request.Repository) || request.Number <= 0 || request.Body == "" {
		return errors.New("build: comment request is not enabled")
	}
	return githubapi.Settle(a.GitHub.Do(ctx, "POST", fmt.Sprintf("/repos/%s/issues/%d/comments", request.Repository, request.Number), map[string]string{"body": request.Body}, nil))
}

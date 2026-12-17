package build_test

import (
	"context"
	"crypto/sha1"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/gfx-labs/protocol7/pkg/orchestration/build"
	"github.com/gfx-labs/protocol7/pkg/transport/githubapi"
)

const (
	registry = "10.10.20.21:30500"
	oldSum   = "sha256:0000000000000000000000000000000000000000000000000000000000000000"
	newSum   = "sha256:1111111111111111111111111111111111111111111111111111111111111111"
)

func sha(label string) string {
	sum := sha1.Sum([]byte(label))
	return hex.EncodeToString(sum[:])
}

type fakeCommit struct {
	parents []string
	tree    string
	message string
}

type fakePull struct {
	Number int
	Head   fakeRef
	Base   fakeRef
	State  string
}

type fakeRef struct {
	Ref  string `json:"ref"`
	SHA  string `json:"sha"`
	Repo struct {
		FullName string `json:"full_name"`
	} `json:"repo"`
}

// fakeGitHub is the part of the git data and pull request APIs that the pin
// activities use, over one repository.
type fakeGitHub struct {
	mu       sync.Mutex
	t        *testing.T
	repo     string
	commits  map[string]fakeCommit
	trees    map[string]map[string]string // tree -> path -> blob
	blobs    map[string]string            // blob -> content
	branches map[string]string
	pulls    []*fakePull
	comments map[int][]string
	merged   []int
	next     int
}

func newFakeGitHub(t *testing.T, repo string) (*fakeGitHub, *githubapi.Client) {
	f := &fakeGitHub{t: t, repo: repo, commits: map[string]fakeCommit{}, trees: map[string]map[string]string{}, blobs: map[string]string{}, branches: map[string]string{}, comments: map[int][]string{}}
	server := httptest.NewServer(f)
	t.Cleanup(server.Close)
	return f, githubapi.NewWithSource(githubapi.PlaceholderToken("fake"), server.URL, "fake")
}

// treeID is content addressed, as Git's is.
func treeID(tree map[string]string) string {
	var paths []string
	for path := range tree {
		paths = append(paths, path)
	}
	slices.Sort(paths)
	var content strings.Builder
	for _, path := range paths {
		content.WriteString(path + "=" + tree[path] + "\n")
	}
	return sha("tree:" + content.String())
}

func (f *fakeGitHub) id(prefix string) string {
	f.next++
	return sha(prefix + strconv.Itoa(f.next))
}

// commit stores a commit of the given files (path -> content) on top of parents.
func (f *fakeGitHub) commit(name string, files map[string]string, parents ...string) string {
	tree := map[string]string{}
	for path, content := range files {
		blob := sha("blob:" + content)
		f.blobs[blob] = content
		tree[path] = blob
	}
	treeSHA := treeID(tree)
	f.trees[treeSHA] = tree
	commit := sha("commit:" + name)
	f.commits[commit] = fakeCommit{parents: parents, tree: treeSHA}
	return commit
}

func (f *fakeGitHub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if strings.Contains(r.URL.EscapedPath(), "%") {
		f.t.Errorf("an encoded path reaches GitHub: %s", r.URL.EscapedPath())
	}
	prefix := "/repos/" + f.repo
	path := strings.TrimPrefix(r.URL.Path, prefix)
	var body map[string]any
	if r.Body != nil {
		_ = json.NewDecoder(r.Body).Decode(&body)
	}
	reply := func(code int, value any) {
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(value)
	}
	switch {
	case r.Method == "GET" && path == "":
		reply(200, map[string]string{"default_branch": "main"})
	case r.Method == "GET" && strings.HasPrefix(path, "/git/commits/"):
		commit, ok := f.commits[strings.TrimPrefix(path, "/git/commits/")]
		if !ok {
			reply(404, map[string]string{"message": "no commit"})
			return
		}
		var parents []map[string]string
		for _, parent := range commit.parents {
			parents = append(parents, map[string]string{"sha": parent})
		}
		reply(200, map[string]any{"parents": parents, "tree": map[string]string{"sha": commit.tree}, "message": commit.message, "committer": map[string]string{"date": "2026-12-08T10:00:00Z"}})
	case r.Method == "GET" && strings.HasPrefix(path, "/git/trees/"):
		name := strings.TrimPrefix(path, "/git/trees/")
		treeSHA := name
		if commit, ok := f.commits[name]; ok {
			treeSHA = commit.tree
		}
		var entries []map[string]string
		for file, blob := range f.trees[treeSHA] {
			entries = append(entries, map[string]string{"path": file, "mode": "100644", "type": "blob", "sha": blob})
		}
		reply(200, map[string]any{"sha": treeSHA, "tree": entries})
	case r.Method == "GET" && strings.HasPrefix(path, "/git/blobs/"):
		reply(200, map[string]string{"content": base64.StdEncoding.EncodeToString([]byte(f.blobs[strings.TrimPrefix(path, "/git/blobs/")])), "encoding": "base64"})
	case r.Method == "POST" && path == "/git/trees":
		tree := map[string]string{}
		for file, blob := range f.trees[body["base_tree"].(string)] {
			tree[file] = blob
		}
		for _, raw := range body["tree"].([]any) {
			entry := raw.(map[string]any)
			content := entry["content"].(string)
			blob := sha("blob:" + content)
			f.blobs[blob] = content
			tree[entry["path"].(string)] = blob
		}
		treeSHA := treeID(tree)
		f.trees[treeSHA] = tree
		reply(201, map[string]string{"sha": treeSHA})
	case r.Method == "POST" && path == "/git/commits":
		var parents []string
		for _, parent := range body["parents"].([]any) {
			parents = append(parents, parent.(string))
		}
		commit := f.id("commit")
		f.commits[commit] = fakeCommit{parents: parents, tree: body["tree"].(string), message: body["message"].(string)}
		reply(201, map[string]string{"sha": commit})
	case r.Method == "POST" && path == "/git/refs":
		branch := strings.TrimPrefix(body["ref"].(string), "refs/heads/")
		if _, exists := f.branches[branch]; exists {
			reply(422, map[string]string{"message": "Reference already exists"})
			return
		}
		f.branches[branch] = body["sha"].(string)
		reply(201, map[string]string{"ref": body["ref"].(string)})
	case r.Method == "PATCH" && strings.HasPrefix(path, "/git/refs/heads/"):
		f.branches[strings.TrimPrefix(path, "/git/refs/heads/")] = body["sha"].(string)
		reply(200, map[string]string{})
	case r.Method == "GET" && strings.HasPrefix(path, "/branches/"):
		head, ok := f.branches[strings.TrimPrefix(path, "/branches/")]
		if !ok {
			reply(404, map[string]string{"message": "Branch not found"})
			return
		}
		reply(200, map[string]any{"commit": map[string]string{"sha": head}})
	case r.Method == "GET" && path == "/pulls":
		var open []*fakePull
		for _, pull := range f.pulls {
			if pull.State == "open" {
				open = append(open, pull)
			}
		}
		reply(200, open)
	case r.Method == "POST" && path == "/pulls":
		pull := &fakePull{Number: len(f.pulls) + 1, State: "open"}
		pull.Head = fakeRef{Ref: body["head"].(string), SHA: f.branches[body["head"].(string)]}
		pull.Head.Repo.FullName = f.repo
		pull.Base = fakeRef{Ref: body["base"].(string)}
		pull.Base.Repo.FullName = f.repo
		f.pulls = append(f.pulls, pull)
		reply(201, pull)
	case r.Method == "PATCH" && strings.HasPrefix(path, "/pulls/"):
		number, _ := strconv.Atoi(strings.TrimPrefix(path, "/pulls/"))
		f.pulls[number-1].State = body["state"].(string)
		reply(200, f.pulls[number-1])
	case r.Method == "GET" && strings.HasPrefix(path, "/pulls/"):
		number, _ := strconv.Atoi(strings.TrimPrefix(path, "/pulls/"))
		reply(200, f.pulls[number-1])
	case r.Method == "PUT" && strings.HasPrefix(path, "/pulls/") && strings.HasSuffix(path, "/merge"):
		number, _ := strconv.Atoi(strings.Split(path, "/")[2])
		f.merged = append(f.merged, number)
		reply(200, map[string]any{"merged": true, "message": "merged"})
	case r.Method == "GET" && strings.HasPrefix(path, "/actions/workflows/") && strings.HasSuffix(path, "/runs"):
		reply(200, map[string]any{"workflow_runs": []map[string]string{{"head_sha": r.URL.Query().Get("head_sha"), "event": "pull_request", "status": "completed", "conclusion": "success"}}})
	case r.Method == "POST" && strings.HasPrefix(path, "/issues/") && strings.HasSuffix(path, "/comments"):
		number, _ := strconv.Atoi(strings.Split(path, "/")[2])
		f.comments[number] = append(f.comments[number], body["body"].(string))
		reply(201, map[string]string{})
	default:
		f.t.Errorf("unexpected GitHub call %s %s", r.Method, r.URL)
		reply(500, map[string]string{"message": "unexpected"})
	}
}

func manifest(digest string) string {
	return "apiVersion: apps/v1\nspec:\n  image: " + registry + "/oku-trade/oku-development@" + digest + " # p7-image: app\n"
}

func images(digest string) []build.Image {
	return []build.Image{{Name: "app", Package: "oku-trade/oku-development", Digest: digest, Tag: "main-x-app"}}
}

func activities(github *githubapi.Client) *build.PullActivities {
	return &build.PullActivities{GitHub: github, Registry: registry, Repositories: []string{"oku-trade/oku-development"}, AutoMergeRepositories: []string{"oku-trade/oku-development"}, CIWorkflow: "ci.yml"}
}

func TestClassifyPush(t *testing.T) {
	const repo = "oku-trade/oku-development"
	fake, github := newFakeGitHub(t, repo)
	base := fake.commit("base", map[string]string{"kubernetes/app.yaml": manifest(oldSum), "cmd/main.go": "package main\n"})
	pin := fake.commit("pin", map[string]string{"kubernetes/app.yaml": manifest(newSum), "cmd/main.go": "package main\n"}, base)
	code := fake.commit("code", map[string]string{"kubernetes/app.yaml": manifest(oldSum), "cmd/main.go": "package main // changed\n"}, base)
	both := fake.commit("both", map[string]string{"kubernetes/app.yaml": manifest(newSum), "cmd/main.go": "package main // changed\n"}, base)
	merge := fake.commit("merge", map[string]string{"kubernetes/app.yaml": manifest(newSum), "cmd/main.go": "package main\n"}, base, code)
	root := fake.commit("root", map[string]string{"kubernetes/app.yaml": manifest(newSum)})
	a := activities(github)
	// A push of two commits, a code change and then a pin of the old digest: the
	// head alone rewrites a pin of its parent, the push does not.
	twoCommits := fake.commit("two", map[string]string{"kubernetes/app.yaml": manifest(newSum), "cmd/main.go": "package main // changed\n"}, code)
	for name, test := range map[string]struct {
		before string
		want   bool
	}{"the head against its parent": {"", true}, "the push against its before": {base, false}, "a new branch's zero before": {strings.Repeat("0", 40), true}} {
		class, err := a.ClassifyPush(context.Background(), build.ClassifyRequest{Repository: repo, Commit: twoCommits, Before: test.before})
		if err != nil || class.PinRewrite != test.want {
			t.Errorf("%s: %+v, %v, want %v", name, class, err, test.want)
		}
	}
	for name, want := range map[string]bool{pin: true, code: false, both: false, merge: false, root: false} {
		class, err := a.ClassifyPush(context.Background(), build.ClassifyRequest{Repository: repo, Commit: name})
		if err != nil {
			t.Fatal(err)
		}
		if class.PinRewrite != want {
			t.Errorf("commit %s: pin rewrite %v, want %v", name, class.PinRewrite, want)
		}
		if !class.CommittedAt.Equal(time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)) {
			t.Errorf("committed at %v", class.CommittedAt)
		}
	}
	if _, err := a.ClassifyPush(context.Background(), build.ClassifyRequest{Repository: "other/repo", Commit: pin}); err == nil {
		t.Error("classified a repository that is not configured")
	}
}

func TestPinPlanAndPull(t *testing.T) {
	const repo = "oku-trade/oku-development"
	fake, github := newFakeGitHub(t, repo)
	head := fake.commit("head", map[string]string{"kubernetes/app.yaml": manifest(oldSum), "cmd/main.go": "package main\n"})
	fake.branches["main"] = head
	a := activities(github)
	request := build.PlanRequest{DeployRequest: build.DeployRequest{Repository: repo, Branch: "main", Commit: head}, Result: build.Result{Commit: head, Images: images(newSum)}}
	ctx := context.Background()

	// The manifests pin the old digest: a pull request is needed.
	plan, err := a.PlanPin(ctx, request)
	if err != nil || plan.Outcome != "" {
		t.Fatalf("plan %+v, %v", plan, err)
	}
	// The same digest is current.
	current := request
	current.Result.Images = images(oldSum)
	if plan, err = a.PlanPin(ctx, current); err != nil || plan.Outcome != build.OutcomePinsCurrent {
		t.Fatalf("current plan %+v, %v", plan, err)
	}
	// A newer head of the branch supersedes this push.
	fake.branches["main"] = sha("newer")
	if plan, err = a.PlanPin(ctx, request); err != nil || plan.Outcome != build.OutcomeSuperseded || plan.Head != sha("newer") {
		t.Fatalf("superseded plan %+v, %v", plan, err)
	}
	fake.branches["main"] = head
	// Without the opt-in nothing is planned.
	off := activities(github)
	off.AutoMergeRepositories = nil
	if plan, err = off.PlanPin(ctx, request); err != nil || plan.Outcome != build.OutcomeDisabled {
		t.Fatalf("disabled plan %+v, %v", plan, err)
	}

	// Branch, pin commit and pull request, each repeatable.
	for range 2 {
		if err := a.EnsurePinBranch(ctx, request); err != nil {
			t.Fatal(err)
		}
	}
	branch := build.PinBranchName(head)
	pinned, err := a.PinBranch(ctx, build.PinRequest{BranchRequest: build.BranchRequest{Repository: repo, Branch: branch}, Result: request.Result})
	if err != nil || pinned == head {
		t.Fatalf("pin commit %s, %v", pinned, err)
	}
	again, err := a.PinBranch(ctx, build.PinRequest{BranchRequest: build.BranchRequest{Repository: repo, Branch: branch}, Result: request.Result})
	if err != nil || again != pinned {
		t.Fatalf("repeated pin commit %s, %v", again, err)
	}
	pinnedFiles := fake.trees[fake.commits[pinned].tree]
	if got := fake.blobs[pinnedFiles["kubernetes/app.yaml"]]; got != manifest(newSum) || fake.blobs[pinnedFiles["cmd/main.go"]] != "package main\n" {
		t.Fatalf("pinned manifest: %q", got)
	}
	// The pin commit is itself a pin rewrite of the commit it pins.
	class, err := a.ClassifyPush(ctx, build.ClassifyRequest{Repository: repo, Commit: pinned})
	if err != nil || !class.PinRewrite {
		t.Fatalf("the pin commit is not a pin rewrite: %+v, %v", class, err)
	}

	// An earlier pin pull request that nobody merged is closed.
	older := &fakePull{Number: 1, State: "open", Head: fakeRef{Ref: build.PinBranchPrefix + "aaaaaaaaaaaa"}}
	older.Head.Repo.FullName = repo
	fake.pulls = append(fake.pulls, older)
	other := &fakePull{Number: 2, State: "open", Head: fakeRef{Ref: "chat/feature"}}
	other.Head.Repo.FullName = repo
	fake.pulls = append(fake.pulls, other)
	open := build.OpenPullRequest{DeployRequest: request.DeployRequest, Head: pinned, Result: request.Result}
	number, err := a.OpenPinPull(ctx, open)
	if err != nil || number != 3 {
		t.Fatalf("pull request %d, %v", number, err)
	}
	// A pin pull request of a newer deploy is not closed by this one.
	newer := &fakePull{Number: 4, State: "open", Head: fakeRef{Ref: build.PinBranchPrefix + "bbbbbbbbbbbb"}}
	newer.Head.Repo.FullName = repo
	fake.pulls = append(fake.pulls, newer)
	if again, err := a.OpenPinPull(ctx, open); err != nil || again != number || newer.State != "open" {
		t.Fatalf("repeated pull request %d, newer %q, %v", again, newer.State, err)
	}
	// The branch moved on: nothing is opened or closed.
	fake.branches["main"] = sha("moved")
	if moved, err := a.OpenPinPull(ctx, open); err != nil || moved != 0 {
		t.Fatalf("pull request %d for a stale commit, %v", moved, err)
	}
	fake.branches["main"] = head
	if older.State != "closed" || other.State != "open" || len(fake.comments[1]) != 1 {
		t.Fatalf("superseded pull request %q, unrelated pull request %q, comments %v", older.State, other.State, fake.comments)
	}
}

func TestDeployWorkflow(t *testing.T) {
	const repo = "oku-trade/oku-development"
	commit := sha("pushed")
	request := build.DeployRequest{Repository: repo, Branch: "main", Commit: commit}
	result := build.Result{Commit: commit, Images: images(newSum), Duration: 90 * time.Second}

	var built []string
	run := func(t *testing.T, class build.PushClass, plan build.PinPlan, status build.PinMergeStatus) (build.DeployResult, *testsuite.TestWorkflowEnvironment, []string) {
		built = nil
		var env *testsuite.TestWorkflowEnvironment
		env = new(testsuite.WorkflowTestSuite).NewTestWorkflowEnvironment()
		var order []string
		track := func(name string) { order = append(order, name) }
		env.RegisterWorkflowWithOptions(func(_ workflow.Context, request build.Request) (build.Result, error) {
			track("build")
			built = append(built, request.Commit)
			out := result
			out.Commit = request.Commit
			return out, nil
		}, workflow.RegisterOptions{Name: build.WorkflowName})
		env.RegisterWorkflowWithOptions(build.DeployOnPush, workflow.RegisterOptions{Name: build.DeployWorkflowName})
		register := func(name string, function any) {
			env.RegisterActivityWithOptions(function, activity.RegisterOptions{Name: name})
		}
		register(build.ActivityClassifyPush, func(context.Context, build.ClassifyRequest) (build.PushClass, error) {
			track("classify")
			return class, nil
		})
		register(build.ActivityPlanPin, func(_ context.Context, request build.PlanRequest) (build.PinPlan, error) {
			track("plan")
			// A superseded plan follows the branch once, to the head it names.
			if plan.Outcome == build.OutcomeSuperseded && request.Commit == plan.Head {
				return build.PinPlan{}, nil
			}
			return plan, nil
		})
		register(build.ActivityEnsurePinBranch, func(context.Context, build.PlanRequest) error { track("branch"); return nil })
		register(build.ActivityPinBranch, func(context.Context, build.PinRequest) (string, error) { track("pin"); return sha("pin head"), nil })
		register(build.ActivityOpenPinPull, func(context.Context, build.OpenPullRequest) (int, error) { track("open"); return 7, nil })
		register(build.ActivityPinMergeEnabled, func(context.Context, string) (bool, error) { return true, nil })
		register(build.ActivityMergePinPull, func(context.Context, build.MergePinRequest) (build.PinMergeStatus, error) {
			track("merge")
			return status, nil
		})
		register(build.ActivityCommentPinPull, func(_ context.Context, comment build.CommentRequest) error {
			track("comment: " + comment.Body)
			return nil
		})
		env.ExecuteWorkflow(build.DeployWorkflowName, request)
		if !env.IsWorkflowCompleted() {
			t.Fatal("workflow did not complete")
		}
		var deployed build.DeployResult
		if err := env.GetWorkflowResult(&deployed); err != nil {
			t.Fatal(err)
		}
		return deployed, env, order
	}

	t.Run("a pin rewrite is built and not pinned again", func(t *testing.T) {
		deployed, _, order := run(t, build.PushClass{PinRewrite: true}, build.PinPlan{}, build.PinMergeStatus{})
		if deployed.Outcome != build.OutcomeSkippedPinRewrite || strings.Join(order, ",") != "classify,build" {
			t.Fatalf("%+v after %v", deployed, order)
		}
	})
	t.Run("current pins open nothing", func(t *testing.T) {
		deployed, _, order := run(t, build.PushClass{}, build.PinPlan{Outcome: build.OutcomePinsCurrent}, build.PinMergeStatus{})
		if deployed.Outcome != build.OutcomePinsCurrent || strings.Join(order, ",") != "classify,build,plan" {
			t.Fatalf("%+v after %v", deployed, order)
		}
	})
	t.Run("a push becomes a merged pin pull request", func(t *testing.T) {
		deployed, _, order := run(t, build.PushClass{CommittedAt: time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)}, build.PinPlan{}, build.PinMergeStatus{Merged: true})
		if deployed.Outcome != build.OutcomeMerged || deployed.PullRequest != 7 {
			t.Fatalf("%+v", deployed)
		}
		if got := strings.Join(order[:len(order)-1], ","); got != "classify,build,plan,branch,pin,open,build,merge" {
			t.Fatalf("order %v", order)
		}
		last := order[len(order)-1]
		if !strings.HasPrefix(last, "comment: Deploy on push of "+commit) || !strings.Contains(last, "merged after") {
			t.Fatalf("timing comment %q", last)
		}
	})
	t.Run("a branch that moved is followed to its head", func(t *testing.T) {
		newer := sha("newer head")
		deployed, _, order := run(t, build.PushClass{}, build.PinPlan{Outcome: build.OutcomeSuperseded, Head: newer}, build.PinMergeStatus{Merged: true})
		if deployed.Outcome != build.OutcomeMerged || len(built) < 2 || built[0] != commit || built[1] != newer {
			t.Fatalf("%+v built %v after %v", deployed, built, order)
		}
	})
	t.Run("a rejected pin pull request stays open", func(t *testing.T) {
		deployed, _, _ := run(t, build.PushClass{}, build.PinPlan{}, build.PinMergeStatus{Reason: "exact-head CI did not succeed"})
		if deployed.Outcome != build.OutcomeOpen || deployed.Reason != "exact-head CI did not succeed" {
			t.Fatalf("%+v", deployed)
		}
	})
}

type pushStarter struct {
	options client.StartWorkflowOptions
	name    any
	args    []any
}

func (s *pushStarter) ExecuteWorkflow(_ context.Context, options client.StartWorkflowOptions, workflow any, args ...any) (client.WorkflowRun, error) {
	s.options, s.name, s.args = options, workflow, args
	return nil, nil
}

func TestPushStartsTheDeploy(t *testing.T) {
	commit := sha("pushed")
	before := sha("before")
	body := `{"ref":"refs/heads/main","before":"` + before + `","after":"` + commit + `","repository":{"full_name":"oku-trade/oku-development"},"commits":[{"modified":["pkg/a.go"]}]}`
	starter := &pushStarter{}
	handler := build.PushHandler{Repository: "oku-trade/oku-development", Branch: "main", Inputs: []string{"pkg"}, Temporal: starter, Deploy: true}
	if err := handler.Handle(context.Background(), "push", []byte(body)); err != nil {
		t.Fatal(err)
	}
	if starter.name != build.DeployWorkflowName || starter.options.TaskQueue != build.DeployTaskQueue || starter.options.ID != build.DeployWorkflowID("oku-trade/oku-development", commit) || starter.options.WorkflowIDConflictPolicy != enums.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING {
		t.Fatalf("started %v with %+v", starter.name, starter.options)
	}
	if request, ok := starter.args[0].(build.DeployRequest); !ok || request != (build.DeployRequest{Repository: "oku-trade/oku-development", Branch: "main", Commit: commit, Before: before}) {
		t.Fatalf("request %+v", starter.args)
	}
	// Without Deploy the push is the plain main build, as before.
	starter = &pushStarter{}
	handler.Temporal = starter
	handler.Deploy = false
	if err := handler.Handle(context.Background(), "push", []byte(body)); err != nil {
		t.Fatal(err)
	}
	if starter.name != build.WorkflowName || starter.options.TaskQueue != build.TaskQueue {
		t.Fatalf("started %v with %+v", starter.name, starter.options)
	}
	// A push that touches no input starts nothing.
	starter = &pushStarter{}
	handler.Temporal = starter
	handler.Deploy = true
	if err := handler.Handle(context.Background(), "push", []byte(strings.Replace(body, "pkg/a.go", "kubernetes/app.yaml", 1))); err != nil || starter.name != nil {
		t.Fatalf("started %v for a manifest-only push, %v", starter.name, err)
	}
}

func TestGitHubTreeAndMergePinPull(t *testing.T) {
	const repo = "oku-trade/oku-development"
	fake, github := newFakeGitHub(t, repo)
	workerManifest := func(digest string) string {
		return "apiVersion: apps/v1\nspec:\n  image: " + registry + "/oku-trade/oku-development@" + digest + " # p7-image: worker\n"
	}
	base := fake.commit("base", map[string]string{
		"kubernetes/app.yaml":    manifest(newSum),
		"kubernetes/worker.yaml": workerManifest(oldSum),
		"cmd/main.go":            "package main\n",
	})
	head := fake.commit("head", map[string]string{
		"kubernetes/app.yaml":    manifest(newSum),
		"kubernetes/worker.yaml": workerManifest(newSum),
		"cmd/main.go":            "package main\n",
	}, base)
	codeHead := fake.commit("code-head", map[string]string{
		"kubernetes/app.yaml":    manifest(newSum),
		"kubernetes/worker.yaml": workerManifest(newSum),
		"cmd/main.go":            "package main // extra\n",
	}, base)

	tree, err := build.GitHubTree(github)(context.Background(), repo, base)
	if err != nil {
		t.Fatal(err)
	}
	if len(tree) != 3 || tree["cmd/main.go"] != sha("blob:package main\n") {
		t.Fatalf("unexpected tree %+v", tree)
	}

	builtImages := []build.Image{
		{Name: "app", Package: "oku-trade/oku-development", Digest: newSum, Tag: "main-x-app"},
		{Name: "worker", Package: "oku-trade/oku-development", Digest: newSum, Tag: "main-x-worker"},
	}
	addPull := func(headSHA, branch string) int {
		p := &fakePull{Number: len(fake.pulls) + 1, State: "open", Head: fakeRef{Ref: branch, SHA: headSHA}, Base: fakeRef{Ref: "main", SHA: base}}
		p.Head.Repo.FullName = repo
		p.Base.Repo.FullName = repo
		fake.pulls = append(fake.pulls, p)
		return p.Number
	}

	a := activities(github)
	// Even though kubernetes/app.yaml did not change between base and head,
	// MergePinPull must read all manifests so PinOnly validates every image marker.
	pinPR := addPull(head, "chat/pin-1")
	status, err := a.MergePinPull(context.Background(), build.MergePinRequest{
		PullRequest: build.PullRequest{BranchRequest: build.BranchRequest{Repository: repo, Branch: "chat/pin-1"}, Number: pinPR, Head: head},
		Result:      build.Result{Commit: head, Images: builtImages},
	})
	if err != nil || !status.Merged || !slices.Equal(fake.merged, []int{pinPR}) {
		t.Fatalf("pin-only PR status=%+v err=%v merged=%v", status, err, fake.merged)
	}

	// Changing a non-manifest file fails closed without merging.
	mixedPR := addPull(codeHead, "chat/pin-2")
	status, err = a.MergePinPull(context.Background(), build.MergePinRequest{
		PullRequest: build.PullRequest{BranchRequest: build.BranchRequest{Repository: repo, Branch: "chat/pin-2"}, Number: mixedPR, Head: codeHead},
		Result:      build.Result{Commit: codeHead, Images: builtImages},
	})
	if err != nil || status.Merged || status.Pending || !slices.Equal(fake.merged, []int{pinPR}) {
		t.Fatalf("mixed PR status=%+v err=%v merged=%v", status, err, fake.merged)
	}
}

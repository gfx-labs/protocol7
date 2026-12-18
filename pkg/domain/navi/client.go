package navi

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"google.golang.org/protobuf/proto"

	"github.com/gfx-labs/protocol7/pkg/domain/scope"
)

// MaxPicks bounds the picked elements of one Message.
const MaxPicks = 8

// IssueIntakeRunTimeout is the run timeout navi starts IssueIntakeWorkflow
// with: the worst case of the intake's label write and its retries, and a
// minute for the workflow's own tasks.
const IssueIntakeRunTimeout = 6*time.Minute + 30*time.Second

// LearningListLimit bounds the learnings one ListLearnings returns.
const LearningListLimit = 500

// ChatMemo is the memo a chat's workflow starts with.
func ChatMemo(request *ChatRequest) map[string]any {
	memo := map[string]any{MemoTitle: request.GetTitle(), MemoContractVersion: ContractVersion}
	if targets := request.GetRequestTargets(); len(targets) > 0 {
		memo[MemoRequestTargets] = targets
	}
	return memo
}

// ChatInput is the input a chat's workflow starts with: the state without
// the fields that a worker of an earlier build cannot decode and that ChatMemo
// carries instead (the projects the chat may ask). The worker puts them back.
// A new field in a message that navi sends to workers goes the same way, or
// waits until every tenant's worker decodes unknown fields (p7.DataConverter).
func ChatInput(state *ChatState) *ChatState {
	if len(state.GetRequest().GetRequestTargets()) == 0 {
		return state
	}
	input := proto.Clone(state).(*ChatState)
	input.Request.RequestTargets = nil
	return input
}

// ChatSearchAttributes are the search attributes a chat's workflow starts
// with.
func ChatSearchAttributes(request *ChatRequest) temporal.SearchAttributes {
	updates := []temporal.SearchAttributeUpdate{AttributeKind.ValueSet(string(KindOf(request)))}
	if request.StartedBy != nil {
		updates = append(updates, AttributeStartedBy.ValueSet(request.StartedBy.Login))
	}
	if request.Owner != "" {
		updates = append(updates, AttributeOwner.ValueSet(request.Owner))
	}
	if request.Issue != nil {
		updates = append(updates, AttributeIssue.ValueSet(fmt.Sprintf("%s#%d", request.Issue.Repo, request.Issue.Number)))
	}
	if request.Project != "" {
		updates = append(updates, AttributeProject.ValueSet(request.Project))
	}
	if request.Parent != "" {
		updates = append(updates, AttributeParent.ValueSet(request.Parent))
	}
	return temporal.NewSearchAttributes(updates...)
}

// ChatBranch is the branch every clone of a chat is checked out on.
func ChatBranch(chatID string) string { return "chat/" + chatID }

// GitHubRepo is owner/name of a github.com clone URL, or false for a URL
// that is not one.
func GitHubRepo(cloneURL string) (string, bool) {
	for _, prefix := range []string{"https://github.com/", "git@github.com:", "ssh://git@github.com/"} {
		if rest, ok := strings.CutPrefix(cloneURL, prefix); ok {
			rest = strings.TrimSuffix(strings.TrimSuffix(rest, "/"), ".git")
			if owner, name, ok := strings.Cut(rest, "/"); ok && owner != "" && name != "" && !strings.Contains(name, "/") {
				return owner + "/" + name, true
			}
		}
	}
	return "", false
}

// ScopedRepositories are the repositories of a chat that its scope reaches. A
// repository that is not on github.com, or is not in the scope, is not
// cloned. Without a scope, every repository is kept.
func ScopedRepositories(repositories []*Repository, held *scope.Scope) []*Repository {
	if held == nil {
		return repositories
	}
	kept := make([]*Repository, 0, len(repositories))
	for _, repository := range repositories {
		if repo, ok := GitHubRepo(repository.GetUrl()); ok && scope.HasRepository(held, repo) {
			kept = append(kept, repository)
		}
	}
	return kept
}

// ReviewCanMerge says whether the review's scope lets it merge: the pull
// request's repository with write on pull requests and contents. A review
// without a scope may.
func ReviewCanMerge(request ReviewRequest) bool {
	held := request.Scope
	return held == nil || (scope.HasRepository(held, request.Repo) && scope.Allows(held, "pull_requests", "write") && scope.Allows(held, "contents", "write"))
}

// ParseReviewURL reads a pull request's address,
// https://github.com/owner/name/pull/N.
func ParseReviewURL(address string) (repo string, number int, err error) {
	parsed, err := url.Parse(strings.TrimSpace(address))
	if err != nil || parsed.Host != "github.com" {
		return "", 0, fmt.Errorf("%q is not a github.com pull request address", address)
	}
	parts := strings.Split(strings.Trim(parsed.Path, "/"), "/")
	if len(parts) < 4 || parts[2] != "pull" {
		return "", 0, fmt.Errorf("%q is not a pull request address, want https://github.com/owner/name/pull/N", address)
	}
	number, err = strconv.Atoi(parts[3])
	if err != nil || number <= 0 {
		return "", 0, fmt.Errorf("%q has no pull request number", address)
	}
	return parts[0] + "/" + parts[1], number, nil
}

// FileReview files the review of a pull request. A pull request that already
// has a running review gets SignalRereview instead of a second review, so
// filing it again after a push asks for another look.
func FileReview(ctx context.Context, temporalClient client.Client, request ReviewRequest) (workflowID string, err error) {
	if request.Repo == "" || request.Number <= 0 {
		return "", errors.New("a review needs a repository and a pull request number")
	}
	workflowID = ReviewWorkflowID(request.Repo, request.Number)
	_, err = temporalClient.SignalWithStartWorkflow(ctx, workflowID, SignalRereview, nil, client.StartWorkflowOptions{
		ID:        workflowID,
		TaskQueue: TaskQueue,
		Memo:      map[string]any{"repo": request.Repo, "number": request.Number, MemoContractVersion: ContractVersion},
	}, ReviewWorkflow, ReviewState{Request: request})
	if err != nil {
		return "", fmt.Errorf("file the review of %s#%d: %w", request.Repo, request.Number, err)
	}
	return workflowID, nil
}

var learningIDPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)

// ValidLearningID says whether id can be a learning's ID.
func ValidLearningID(id string) bool { return learningIDPattern.MatchString(id) }

// LearningQueryRunning lists the learnings whose workflow runs: the open,
// accepted and applied ones. LearningQueryAll lists the covered, rejected and
// retired ones too, while Temporal's retention holds them. Both leave out runs
// that continued as new, which hold an older state under the same workflow ID.
const (
	LearningQueryRunning = "WorkflowType = '" + LearningWorkflow + "' AND ExecutionStatus = 'Running'"
	LearningQueryAll     = "WorkflowType = '" + LearningWorkflow + "' AND (ExecutionStatus = 'Running' OR ExecutionStatus = 'Completed')"
)

// DecodeLearningExecution decodes a learning workflow's memo into target and
// returns its indexed LearningState from search attributes (empty when unset).
// It returns false when the execution has no decodable learning memo.
func DecodeLearningExecution(execution *workflowpb.WorkflowExecutionInfo, target any) (LearningState, bool) {
	payload := execution.GetMemo().GetFields()[MemoLearningEntry]
	if payload == nil {
		return "", false
	}
	data := converter.GetDefaultDataConverter()
	if err := data.FromPayload(payload, target); err != nil {
		return "", false
	}
	if attr, ok := execution.GetSearchAttributes().GetIndexedFields()[AttributeLearningState.GetName()]; ok {
		var state string
		if data.FromPayload(attr, &state) == nil && state != "" {
			return LearningState(state), true
		}
	}
	return "", true
}

// ListLearningExecutions reads up to LearningListLimit learning executions
// matching query, newest first. decode extracts the entry, its ID and recorded
// time from each execution; duplicate IDs keep only the first (newest) run.
func ListLearningExecutions[T any](
	ctx context.Context,
	temporalClient client.Client,
	query string,
	decode func(*workflowpb.WorkflowExecutionInfo) (entry T, id string, recorded time.Time, ok bool),
) ([]T, error) {
	type item struct {
		entry    T
		recorded time.Time
	}
	var items []item
	seen := make(map[string]struct{})
	var token []byte
	for len(items) < LearningListLimit {
		response, err := temporalClient.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{PageSize: 100, NextPageToken: token, Query: query})
		if err != nil {
			return nil, err
		}
		for _, execution := range response.GetExecutions() {
			entry, id, recorded, ok := decode(execution)
			if !ok || id == "" {
				continue
			}
			if _, dup := seen[id]; dup {
				continue
			}
			seen[id] = struct{}{}
			items = append(items, item{entry: entry, recorded: recorded})
		}
		token = response.GetNextPageToken()
		if len(token) == 0 {
			break
		}
	}
	if len(items) == 0 {
		return nil, nil
	}
	if len(items) > LearningListLimit {
		items = items[:LearningListLimit]
	}
	sort.SliceStable(items, func(i, j int) bool { return items[i].recorded.After(items[j].recorded) })
	entries := make([]T, len(items))
	for i, it := range items {
		entries[i] = it.entry
	}
	return entries, nil
}

// ListLearnings reads the learnings, open and settled, newest first, at most
// LearningListLimit. Each one's state is the search attribute's,
// which a decision changes, and its text is the memo's.
func ListLearnings(ctx context.Context, temporalClient client.Client) ([]LearningEntry, error) {
	return ListLearningExecutions(ctx, temporalClient, LearningQueryAll, func(execution *workflowpb.WorkflowExecutionInfo) (LearningEntry, string, time.Time, bool) {
		var entry LearningEntry
		state, ok := DecodeLearningExecution(execution, &entry)
		if !ok || entry.ID == "" {
			return LearningEntry{}, "", time.Time{}, false
		}
		if state != "" {
			entry.State = state
		}
		return entry, entry.ID, entry.Recorded, true
	})
}

// DecideLearningInto decides a learning through UpdateLearningDecide and
// decodes the updated entry into result.
func DecideLearningInto(ctx context.Context, temporalClient client.Client, id string, decision LearningDecision, result any) error {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	handle, err := temporalClient.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{
		WorkflowID:   LearningWorkflowID(id),
		UpdateName:   UpdateLearningDecide,
		Args:         []any{decision},
		WaitForStage: client.WorkflowUpdateStageCompleted,
	})
	if err != nil {
		return err
	}
	return handle.Get(ctx, result)
}

// DecideLearning decides a learning (accept, reject or retire, and the
// curator's apply and cover) through UpdateLearningDecide, which the workflow refuses when the state does not
// allow it. It returns the learning as it is after.
func DecideLearning(ctx context.Context, temporalClient client.Client, id string, decision LearningDecision) (LearningEntry, error) {
	var entry LearningEntry
	if err := DecideLearningInto(ctx, temporalClient, id, decision, &entry); err != nil {
		return LearningEntry{}, err
	}
	return entry, nil
}

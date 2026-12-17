package chat

import (
	"fmt"
	"strings"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/gfx-labs/protocol7/pkg/domain/navi"
)

// Shared machinery for asks that a chat raises and waits on: escalations
// (escalation.go, escalate.go) and project requests (request.go).

type askMeta struct {
	kind      Kind
	status    string
	chat      string
	startedBy *Person
	issue     *Issue
	project   string
}

func askSearchAttributes(meta askMeta) temporal.SearchAttributes {
	updates := []temporal.SearchAttributeUpdate{
		AttributeKind.ValueSet(string(meta.kind)),
		AttributeEscalationState.ValueSet(meta.status),
	}
	if meta.chat != "" {
		updates = append(updates, AttributeParent.ValueSet(meta.chat))
	}
	if meta.startedBy != nil {
		updates = append(updates, AttributeStartedBy.ValueSet(meta.startedBy.Login))
	}
	if meta.issue != nil {
		updates = append(updates, AttributeIssue.ValueSet(fmt.Sprintf("%s#%d", meta.issue.Repo, meta.issue.Number)))
	}
	if meta.project != "" {
		updates = append(updates, AttributeProject.ValueSet(meta.project))
	}
	return temporal.NewSearchAttributes(updates...)
}

// trimAndValidateAsk trims the four ask fields and checks their size and
// presence. kind is "an escalation" or "a request".
func trimAndValidateAsk(kind string, limit int, need, why, tried, next *string) error {
	*need, *why = strings.TrimSpace(*need), strings.TrimSpace(*why)
	*tried, *next = strings.TrimSpace(*tried), strings.TrimSpace(*next)
	for _, field := range []struct {
		name, text string
	}{
		{"need", *need}, {"why", *why}, {"tried", *tried}, {"next", *next},
	} {
		if len(field.text) > limit {
			return fmt.Errorf("%s is longer than %d bytes", field.name, limit)
		}
	}
	if *need == "" || *why == "" {
		return fmt.Errorf("%s says what is needed and why this chat cannot get it itself", kind)
	}
	return nil
}

// checkAskQuota refuses a new ask when the chat is closing or at its open or
// lifetime bound.
func checkAskQuota(state *State, open, total, maxOpen, maxTotal int, noun, verb string) error {
	if state.Closing || open >= maxOpen || total >= maxTotal {
		return fmt.Errorf("the chat is closing, or it has %d %s waiting or has %s %d", maxOpen, noun, verb, maxTotal)
	}
	return nil
}

// defaultTitle returns title when non-empty, or the first line of need cut to
// 72 characters.
func defaultTitle(title, need string) string {
	if title != "" {
		return title
	}
	return oneLine(need, 72)
}

// oneLine is the first line of text, trimmed and cut to limit characters.
func oneLine(text string, limit int) string {
	line, _, _ := strings.Cut(strings.TrimSpace(text), "\n")
	runes := []rune(strings.TrimSpace(line))
	if len(runes) > limit {
		return strings.TrimSpace(string(runes[:limit])) + "..."
	}
	return string(runes)
}

// startAskWorkflow starts a detached ask workflow (escalation or project
// request). It is not its parent's child in its lifetime: it keeps waiting
// when the chat continues as new, and its owner cancels it when it ends.
func startAskWorkflow(ctx workflow.Context, workflowID, workflowName string, attributes temporal.SearchAttributes, memo map[string]any, expiry time.Duration, input any) error {
	childCtx := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
		WorkflowID: workflowID, TaskQueue: TaskQueue,
		ParentClosePolicy:        enumspb.PARENT_CLOSE_POLICY_ABANDON,
		TypedSearchAttributes:    attributes,
		Memo:                     memo,
		WorkflowExecutionTimeout: expiry,
	})
	future := workflow.ExecuteChildWorkflow(childCtx, workflowName, input)
	return future.GetChildWorkflowExecution().Get(ctx, nil)
}

func countBy[T any](items []T, match func(T) bool) int {
	count := 0
	for _, item := range items {
		if match(item) {
			count++
		}
	}
	return count
}

// openAsks counts what the chat waits on: the escalations that wait, and the
// requests to other projects that do.
func openAsks(state *State) int { return openEscalations(state) + openRequests(state) }

// idleStatus is what a chat with no turn to run is: idle, or escalated while
// it waits for an answer.
func idleStatus(state *State) Status {
	if openAsks(state) > 0 {
		return StatusEscalated
	}
	return StatusIdle
}

// refreshIdleStatus keeps StatusIdle and StatusEscalated in sync with the
// chat's open asks without disturbing any other status.
func refreshIdleStatus(state *State) {
	if state.Status == StatusIdle || state.Status == StatusEscalated {
		state.Status = idleStatus(state)
	}
}

func withdrawWaiting[T any](ctx workflow.Context, refs []T, waiting func(T) bool, workflowID func(T) string) {
	for _, ref := range refs {
		if waiting(ref) {
			_ = workflow.RequestCancelExternalWorkflow(ctx, workflowID(ref), "").Get(ctx, nil)
		}
	}
}

// withdrawAsks asks the escalations and project requests that still wait to
// end, because the chat does.
func withdrawAsks(ctx workflow.Context, state *State) {
	withdrawWaiting(ctx, state.Escalations,
		func(ref *EscalationRef) bool { return navi.EscalationWaiting(ref.Status) },
		func(ref *EscalationRef) string { return EscalationWorkflowID(ref.Id) })
	withdrawWaiting(ctx, state.ProjectRequests,
		func(ref *ProjectRequestRef) bool { return navi.RequestWaiting(ref.Status) },
		func(ref *ProjectRequestRef) string { return ProjectRequestWorkflowID(ref.Id) })
}

// initAskStatus initializes status, raised and changed when an ask workflow
// begins.
func initAskStatus(ctx workflow.Context, status *string, raised, changed **timestamppb.Timestamp, initial string) {
	if *status == "" {
		now := navi.Timestamp(workflow.Now(ctx))
		*status, *raised, *changed = initial, now, now
	}
}

// upsertAskStatus records the ask's new status and changed time and mirrors
// the status into AttributeEscalationState, which navi lists by.
func upsertAskStatus(ctx workflow.Context, status *string, changed **timestamppb.Timestamp, next string) error {
	*status, *changed = next, navi.Timestamp(workflow.Now(ctx))
	return workflow.UpsertTypedSearchAttributes(ctx, AttributeEscalationState.ValueSet(next))
}

// awaitAsk waits until done holds. On cancellation it runs withdraw in a
// disconnected context; otherwise it runs afterDone (when set, where
// cancellation ends the workflow cleanly) and waits for all update handlers to
// finish so the answer reaches the chat before the workflow ends.
func awaitAsk(ctx workflow.Context, done func() bool, withdraw func(workflow.Context) error, afterDone func(workflow.Context) error) error {
	if err := workflow.Await(ctx, done); err != nil {
		if withdraw != nil {
			closeCtx, _ := workflow.NewDisconnectedContext(ctx)
			return withdraw(closeCtx)
		}
		return nil
	}
	if afterDone != nil {
		if err := afterDone(ctx); err != nil {
			return nil
		}
	}
	return workflow.Await(ctx, func() bool { return workflow.AllHandlersFinished(ctx) })
}

package coreworker

import (
	"context"
	"fmt"

	"go.temporal.io/sdk/client"

	"github.com/gfx-labs/protocol7/pkg/domain"
)

// ToolCalls sends sessions' tool calls to the workflows that own them, as
// the Temporal update domain.UpdateToolCall.
type ToolCalls struct {
	Temporal client.Client
}

func (t ToolCalls) update(ctx context.Context, owner, callID, name string, arg, out any) error {
	handle, err := t.Temporal.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{
		UpdateID:     callID,
		WorkflowID:   owner,
		UpdateName:   name,
		Args:         []any{arg},
		WaitForStage: client.WorkflowUpdateStageCompleted,
	})
	if err != nil {
		return err
	}
	return handle.Get(ctx, out)
}

// CallTool runs one call and waits for its result. The call ID is the
// update ID, so a call that the shim sends again after a reconnect gets the
// first call's result and does not run twice. With no run ID the update
// reaches the owner's current run, also after Continue-As-New.
func (t ToolCalls) CallTool(ctx context.Context, owner, callID string, call domain.ToolCall) (domain.ToolResult, error) {
	var result domain.ToolResult
	if err := t.update(ctx, owner, callID, domain.UpdateToolCall, call, &result); err != nil {
		return result, fmt.Errorf("call tool %s of session %s in workflow %s: %w", call.Tool, call.Session, owner, err)
	}
	return result, nil
}

// CallPermission sends one permission request of a session's agent to the
// workflow that owns it, as the Temporal update domain.UpdatePermission, and
// waits for the decision. The update ID makes a request that the shim sends
// again after a reconnect get the first decision.
func (t ToolCalls) CallPermission(ctx context.Context, owner, callID string, request domain.PermissionRequest) (domain.PermissionDecision, error) {
	var decision domain.PermissionDecision
	if err := t.update(ctx, owner, callID, domain.UpdatePermission, request, &decision); err != nil {
		return decision, fmt.Errorf("ask permission %s of session %s in workflow %s: %w", request.ToolCallID, request.Session, owner, err)
	}
	return decision, nil
}

package session

import (
	"context"
	"errors"

	"github.com/gfx-labs/protocol7/pkg/domain"
	"github.com/gfx-labs/protocol7/pkg/execution/acpshim"
)

// ToolCaller forwards a session's tool calls and permission requests to the
// workflow that owns the session. The core worker's is a Temporal update.
type ToolCaller interface {
	CallTool(ctx context.Context, owner, callID string, call domain.ToolCall) (domain.ToolResult, error)
	CallPermission(ctx context.Context, owner, callID string, request domain.PermissionRequest) (domain.PermissionDecision, error)
}

var errNoPermissionOwner = errors.New("this worker cannot send a permission request to its owner")

// tools returns what a connection to rec's shim offers the agent and who
// decides its permission requests. A session with neither gets the zero value:
// no tools, and every request allowed.
//
// A session whose owner asked to decide its permission requests always gets a
// Decide callback. When nobody can be asked, because the manager has no caller
// or the request has no owner, every request is denied: a request must not be
// allowed because the owner could not be reached.
func (m *Manager) tools(rec record) acpshim.Tools {
	var out acpshim.Tools
	owned := m.config.Tools != nil && rec.Request.Owner != ""
	if owned && len(rec.Request.Tools) > 0 {
		caller, id, owner := m.config.Tools, rec.ID, rec.Request.Owner
		out.Specs = rec.Request.Tools
		out.Call = func(ctx context.Context, callID string, call domain.ToolCall) (domain.ToolResult, error) {
			call.Session = id
			return caller.CallTool(ctx, owner, id+"-"+callID, call)
		}
	}
	if rec.Request.Permissions {
		if owned {
			caller, id, owner := m.config.Tools, rec.ID, rec.Request.Owner
			out.Decide = func(ctx context.Context, callID string, request domain.PermissionRequest) (domain.PermissionDecision, error) {
				request.Session = id
				return caller.CallPermission(ctx, owner, id+"-"+callID, request)
			}
		} else {
			out.Decide = func(context.Context, string, domain.PermissionRequest) (domain.PermissionDecision, error) {
				return domain.PermissionDecision{}, errNoPermissionOwner
			}
		}
	}
	return out
}

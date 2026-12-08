package chat

import (
	"slices"
	"strings"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/gfx-labs/protocol7/pkg/domain/navi"
	"github.com/gfx-labs/protocol7/pkg/p7"
	"github.com/gfx-labs/protocol7/pkg/support/prompt"
)

// versionSessionRecovery gates the recovery of a lost session. A history from
// before it failed the message's turn with the error "no such file" and went
// on, and replays that way.
//
// The SDK keeps the answer of a change ID for the rest of the run. A run that
// lost its session before this code existed asks first while it replays that
// loss, finds no marker and gets the default version, and would get it for
// every later loss too, which are live and record nothing. So a turn that the
// run's answer does not recover asks again with a change ID of its own
// (recoveryVersion): a turn of an old history finds no marker of its own and
// fails as it did, and a live one records one and recovers.
const versionSessionRecovery = "chat-session-recovery"

// recoveryVersion is the version of the recovery for the turn.
func recoveryVersion(ctx workflow.Context, turnID string) workflow.Version {
	if workflow.GetVersion(ctx, versionSessionRecovery, workflow.DefaultVersion, 1) >= 1 {
		return 1
	}
	if turnID == "" {
		return workflow.DefaultVersion
	}
	return workflow.GetVersion(ctx, versionSessionRecovery+"/"+turnID, workflow.DefaultVersion, 1)
}

const (
	// historyKept is how many exchanges the chat keeps to brief a new
	// conversation, and historyText bounds each message and each reply. The
	// state is a workflow input and a query result, so it stays small.
	historyKept = 8
	historyText = 1200
)

// ErrorSessionLost is the type of the error that a turn fails with when its
// session was lost and could not be opened again. Opening again is the
// recovery: a turn whose session was lost and reopened does not fail.
const ErrorSessionLost = "SessionLost"

// keepExchange adds one finished exchange to the chat's history, which holds
// the last historyKept of them, each cut short.
func keepExchange(state *State, message *Message, turn p7.Turn) {
	if message == nil || turn.StopReason == p7.StopCancelled || turn.StopReason == p7.StopInterrupted {
		return
	}
	state.History = append(state.History, &navi.Exchange{
		Message: prompt.Truncate(message.Text, historyText),
		Text:    prompt.Truncate(turn.Text, historyText),
	})
	if extra := len(state.History) - historyKept; extra > 0 {
		state.History = state.History[extra:]
	}
}

// SessionLoss is what the chat knows when its session was lost and opened
// again, for Options.SessionLost.
type SessionLoss struct {
	// History is the chat's last exchanges before the message being answered,
	// oldest first. It is empty for a chat that has kept none, such as one that
	// began before the chat kept them. A message is cut to historyText bytes,
	// and there are at most HistoryKept.
	History []*navi.Exchange
	// Briefed says that the chat's first turn already ran, so the new
	// conversation has had none of its instructions. The chat puts them in
	// front of the context that SessionLost returns.
	Briefed bool
}

// HistoryKept is how many exchanges the chat keeps for SessionLoss.History.
const HistoryKept = historyKept

// promptRecovering runs a turn. When the session has no record on its machine
// (its volume was replaced and no snapshot restored it), the turn fails for
// good with p7.ErrorSessionNotFound, which would fail every later turn of the
// chat the same way. Instead the chat opens the session again from its own
// request, with the same ID on the same queue: the repositories are cloned
// again and the harness starts a new conversation. The turn then runs again.
// What the new conversation is told is the app's (Options.SessionLost); with
// none, the turn's context is unchanged. It logs the recovery and marks the
// turn (State.recovered, Report.Recovered). Only the reopen failing, or a
// second loss in the same turn, fails the turn.
func promptRecovering(ctx workflow.Context, state *State, request p7.TextPrompt) (p7.Turn, error) {
	turn, err := p7.PromptText(ctx, state.session, request)
	if err == nil || !p7.IsSessionNotFound(err) || ctx.Err() != nil {
		return turn, err
	}
	if recoveryVersion(ctx, request.TurnID) < 1 {
		return turn, err
	}
	logger := workflow.GetLogger(ctx)
	logger.Warn("the session was lost: opening it again with a new conversation",
		"chat", state.Request.Id, "session", state.session.ID, "turn", request.TurnID, "exchanges", len(state.History))
	state.Status = StatusOpening
	if err := state.session.Reopen(ctx, sessionSpec(state.Request, chatTools(state))); err != nil {
		state.Status = StatusRunning
		logger.Error("the lost session could not be opened again", "chat", state.Request.Id, "session", state.session.ID, "error", err)
		// Final: the turn's own retries cannot open a session that the
		// open's retries could not.
		return turn, temporal.NewNonRetryableApplicationError("the session was lost and could not be opened again: "+Cause(err), ErrorSessionLost, err)
	}
	state.Status = StatusRunning
	state.syncSession()
	state.Recoveries++
	state.recovered = true

	recovered := request
	// What the new conversation is told is the app's: with no SessionLost, or
	// when it says nothing, the turn runs as it was, with no hidden context
	// added.
	if lost := optionsOf(state).SessionLost; lost != nil {
		note := lost(ctx, &Chat{State: state}, &SessionLoss{History: slices.Clone(state.History), Briefed: state.Briefed})
		if note != "" {
			var parts []string
			// A chat that was briefed has not got its instructions in the new
			// conversation. A turn that was to brief it carries them already.
			if state.Briefed {
				first, err := firstContext(ctx, state)
				if err != nil {
					return turn, err
				}
				parts = append(parts, first)
			}
			parts = append(parts, note)
			if request.Context != "" {
				parts = append(parts, request.Context)
			}
			recovered.Context = strings.TrimSpace(strings.Join(parts, "\n\n"))
		}
	}
	turn, err = p7.PromptText(ctx, state.session, recovered)
	if err != nil && p7.IsSessionNotFound(err) {
		logger.Error("the session was lost again in the same turn", "chat", state.Request.Id, "session", state.session.ID)
	}
	return turn, err
}

package chat

import (
	_ "embed"
	"fmt"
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
const versionSessionRecovery = "chat-session-recovery"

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

//go:embed session-lost.md
var sessionLostTemplate string

//go:embed session-recap.md
var sessionRecapTemplate string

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

// lostSessionContext is the hidden context that a turn in a reopened session
// starts with: what happened, and a recap from the chat's own history.
func lostSessionContext(state *State) (string, error) {
	text := prompt.New(prompt.Vars{"Branch": Branch(state.Request.Id), "Count": historyKept}).Template(sessionLostTemplate)
	if len(state.History) > 0 {
		text.Template(sessionRecapTemplate)
		var recap strings.Builder
		for index, exchange := range state.History {
			fmt.Fprintf(&recap, "[%d] person: %s\n", index+1, exchange.GetMessage())
			if exchange.GetText() != "" {
				fmt.Fprintf(&recap, "[%d] agent: %s\n", index+1, exchange.GetText())
			} else {
				fmt.Fprintf(&recap, "[%d] agent: (no final reply)\n", index+1)
			}
		}
		text.Fence("text", recap.String())
	} else {
		text.Raw("The chat kept no earlier exchange: this is the first message it recorded since it began to keep a recap. Ask the person what was done before, if it matters.")
	}
	if err := text.Err(); err != nil {
		return "", fmt.Errorf("build the recap of a lost session: %w", err)
	}
	return text.String(), nil
}

// promptRecovering runs a turn. When the session has no record on its machine
// (its volume was replaced and no snapshot restored it), the turn fails for
// good with p7.ErrorSessionNotFound, which would fail every later turn of the
// chat the same way. Instead the chat opens the session again from its own
// request, with the same ID on the same queue: the repositories are cloned
// again and the harness starts a new conversation. The turn then runs with a
// note that the earlier workspace and conversation were lost, and a recap of
// the chat's last exchanges. It logs the recovery and marks the turn
// (State.recovered, Report.Recovered). Only the reopen failing, or a second
// loss in the same turn, fails the turn.
func promptRecovering(ctx workflow.Context, state *State, request p7.TextPrompt) (p7.Turn, error) {
	turn, err := p7.PromptText(ctx, state.session, request)
	if err == nil || !p7.IsSessionNotFound(err) || ctx.Err() != nil {
		return turn, err
	}
	if workflow.GetVersion(ctx, versionSessionRecovery, workflow.DefaultVersion, 1) < 1 {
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

	note, err := lostSessionContext(state)
	if err != nil {
		return turn, err
	}
	recovered := request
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
	turn, err = p7.PromptText(ctx, state.session, recovered)
	if err != nil && p7.IsSessionNotFound(err) {
		logger.Error("the session was lost again in the same turn", "chat", state.Request.Id, "session", state.session.ID)
	}
	return turn, err
}

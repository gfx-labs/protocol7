package chat_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/gfx-labs/protocol7/pkg/domain"
	"github.com/gfx-labs/protocol7/pkg/orchestration/chat"
	"github.com/gfx-labs/protocol7/pkg/p7"
)

func sessionGone() error {
	return temporal.NewNonRetryableApplicationError("read record of session s: no such file or directory", p7.ErrorSessionNotFound, nil)
}

// A chat whose session lost its directory (a replaced volume, no snapshot)
// opens it again from its own request, runs the turn in a new conversation
// with a note and a recap, and marks it.
func TestALostSessionIsOpenedAgainWithARecap(t *testing.T) {
	env, fake := newEnvironment(t)
	var lost atomic.Bool
	fake.onTurn = func(_ context.Context, request domain.TurnRequest) (domain.TurnResult, error) {
		if request.Turn == "m2" && !lost.Swap(true) {
			return domain.TurnResult{}, sessionGone()
		}
		return domain.TurnResult{Turn: request.Turn, StopReason: p7.StopEndTurn, Text: "answer to " + request.Prompt}, nil
	}
	env.RegisterDelayedCallback(func() { env.SignalWorkflow(chat.SignalMessage, &chat.Message{Id: "m2", Text: "second question"}) }, time.Minute)
	env.RegisterDelayedCallback(func() {
		state := queryState(t, env)
		if state.Recoveries != 1 || state.Result == nil || !state.Result.Recovered || state.Error != "" {
			t.Errorf("the recovery is not shown: recoveries %d, result %+v, error %q", state.Recoveries, state.Result, state.Error)
		}
		if state.Result.Text != "answer to second question" || state.Result.StopReason != p7.StopEndTurn {
			t.Errorf("the turn did not run after the reopen: %+v", state.Result)
		}
		if len(state.History) != 2 || state.History[1].Message != "second question" {
			t.Errorf("history %v", state.History)
		}
		env.SignalWorkflow(chat.SignalMessage, &chat.Message{Id: "m3", Text: "third"})
	}, 2*time.Minute)
	env.RegisterDelayedCallback(func() {
		state := queryState(t, env)
		if state.Result.Recovered || state.Recoveries != 1 {
			t.Errorf("a later turn is marked as recovered: %+v", state.Result)
		}
		env.SignalWorkflow(chat.SignalClose, nil)
	}, 3*time.Minute)
	env.ExecuteWorkflow(chat.WorkflowName, newChat("first question"))
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}

	if len(fake.opened) != 2 || fake.opened[0].ID != fake.opened[1].ID {
		t.Fatalf("opened %d times, want the first and one reopen with the same ID", len(fake.opened))
	}
	if first, again := fake.opened[0], fake.opened[1]; len(again.Inputs) != len(first.Inputs) || again.Inputs[0].Repository != "/remote/repo.git" || again.Inputs[0].Branch != chat.Branch("c1") {
		t.Errorf("the reopen did not use the chat's own request: %+v", again.Inputs)
	}
	var recovered *domain.TurnRequest
	for index, request := range fake.turns {
		if request.Turn == "m2" && index > 0 && strings.Contains(request.Context, "session lost on") {
			recovered = &fake.turns[index]
		}
	}
	if recovered == nil {
		t.Fatalf("no turn carries the note: %+v", fake.turns)
	}
	for _, want := range []string{
		"app instructions for c1", // the new conversation is briefed again
		"session lost on " + chat.Branch("c1"),
		"briefed true",
		"first question => answer to first question", // the recap, as the app builds it
		"turn context for m2",
	} {
		if !strings.Contains(recovered.Context, want) {
			t.Errorf("the recovered turn's context lacks %q:\n%s", want, recovered.Context)
		}
	}
	if recovered.Prompt != "second question" {
		t.Errorf("prompt %q", recovered.Prompt)
	}
	for _, request := range fake.turns {
		if request.Turn == "m3" && strings.Contains(request.Context, "session lost on") {
			t.Errorf("the note is repeated on a later turn")
		}
	}
	if fake.closed != 1 {
		t.Errorf("closed %d times", fake.closed)
	}
}

// A chat that lost its session on its first message has no recap to give: the
// app gets an empty history, and the turn that was to brief the chat carries
// the instructions once.
func TestALostSessionOfAFreshChatSaysItHasNoRecap(t *testing.T) {
	env, fake := newEnvironment(t)
	var lost atomic.Bool
	fake.onTurn = func(_ context.Context, request domain.TurnRequest) (domain.TurnResult, error) {
		if !lost.Swap(true) {
			return domain.TurnResult{}, sessionGone()
		}
		return domain.TurnResult{Turn: request.Turn, StopReason: p7.StopEndTurn, Text: "ok"}, nil
	}
	env.RegisterDelayedCallback(func() { env.SignalWorkflow(chat.SignalClose, nil) }, time.Minute)
	env.ExecuteWorkflow(chat.WorkflowName, newChat("hello"))
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	last := fake.turns[len(fake.turns)-1]
	if !strings.Contains(last.Context, "briefed false; recap: ") || !strings.Contains(last.Context, "app instructions for c1") {
		t.Errorf("context:\n%s", last.Context)
	}
	if strings.Count(last.Context, "app instructions for c1") != 1 {
		t.Errorf("the instructions are repeated:\n%s", last.Context)
	}
}

// A session that cannot be opened again fails the turn once, with the reason,
// and the chat stays open for the next message.
func TestALostSessionThatCannotBeOpenedAgainFailsTheTurn(t *testing.T) {
	env, fake := newEnvironment(t)
	fake.onTurn = func(_ context.Context, request domain.TurnRequest) (domain.TurnResult, error) {
		if request.Turn == "m2" {
			return domain.TurnResult{}, sessionGone()
		}
		return domain.TurnResult{Turn: request.Turn, StopReason: p7.StopEndTurn, Text: "ok"}, nil
	}
	fake.onOpen = func(count int) error {
		if count > 1 {
			return temporal.NewNonRetryableApplicationError("clone failed", "Clone", errors.New("no route"))
		}
		return nil
	}
	env.RegisterDelayedCallback(func() { env.SignalWorkflow(chat.SignalMessage, &chat.Message{Id: "m2", Text: "second"}) }, time.Minute)
	env.RegisterDelayedCallback(func() {
		state := queryState(t, env)
		if !strings.Contains(state.Error, "could not be opened again") || !strings.Contains(state.Error, "clone failed") || state.Recoveries != 0 {
			t.Errorf("error %q, recoveries %d", state.Error, state.Recoveries)
		}
		if state.Status != chat.StatusIdle {
			t.Errorf("status %q: the chat did not stay open", state.Status)
		}
		env.SignalWorkflow(chat.SignalClose, nil)
	}, 3*time.Minute)
	env.ExecuteWorkflow(chat.WorkflowName, newChat("first"))
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
}

// A session lost again in the recovered turn is not reopened in a loop.
func TestASessionLostTwiceInOneTurnIsReopenedOnce(t *testing.T) {
	env, fake := newEnvironment(t)
	fake.onTurn = func(context.Context, domain.TurnRequest) (domain.TurnResult, error) {
		return domain.TurnResult{}, sessionGone()
	}
	env.RegisterDelayedCallback(func() {
		state := queryState(t, env)
		if state.Error == "" || state.Recoveries != 1 {
			t.Errorf("error %q, recoveries %d", state.Error, state.Recoveries)
		}
		env.SignalWorkflow(chat.SignalClose, nil)
	}, time.Minute)
	env.ExecuteWorkflow(chat.WorkflowName, newChat("first"))
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	if len(fake.opened) != 2 || len(fake.turns) != 2 {
		t.Errorf("opened %d times and ran %d turns, want 2 and 2", len(fake.opened), len(fake.turns))
	}
}

// A history recorded on a Temporal dev server from the chat workflow as it was
// before sessions were reopened (protocol7 7944739) replays with the current
// code. It is a chat with three messages whose second turn failed with
// SessionNotFound: it ended with that error and went on, with no reopen. The
// recovery is behind a version marker, so this history replays without one, and
// a recovery that was not gated would issue commands the history lacks.
func TestAHistoryFromBeforeSessionRecoveryReplays(t *testing.T) {
	replayer, err := worker.NewWorkflowReplayerWithOptions(worker.WorkflowReplayerOptions{DataConverter: p7.DataConverter()})
	if err != nil {
		t.Fatal(err)
	}
	replayer.RegisterWorkflowWithOptions(chat.NewWorkflow(chat.Options{}), workflow.RegisterOptions{Name: chat.WorkflowName})
	if err := replayer.ReplayWorkflowHistoryFromJSONFile(replayLogger{}, "testdata/chat-before-session-recovery.json"); err != nil {
		t.Error(err)
	}
}

// With no SessionLost, or when it says nothing, the session is still opened
// again and the turn runs, with the context it had and nothing added.
func TestALostSessionAddsNoContextWithoutTheAppsOption(t *testing.T) {
	env, fake := newEnvironment(t)
	fake.noSessionLost = true
	var lost atomic.Bool
	fake.onTurn = func(_ context.Context, request domain.TurnRequest) (domain.TurnResult, error) {
		if request.Turn == "m2" && !lost.Swap(true) {
			return domain.TurnResult{}, sessionGone()
		}
		return domain.TurnResult{Turn: request.Turn, StopReason: p7.StopEndTurn, Text: "ok"}, nil
	}
	env.RegisterDelayedCallback(func() { env.SignalWorkflow(chat.SignalMessage, &chat.Message{Id: "m2", Text: "second"}) }, time.Minute)
	env.RegisterDelayedCallback(func() { env.SignalWorkflow(chat.SignalClose, nil) }, 2*time.Minute)
	env.ExecuteWorkflow(chat.WorkflowName, newChat("first"))
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	var m2 []domain.TurnRequest
	for _, request := range fake.turns {
		if request.Turn == "m2" {
			m2 = append(m2, request)
		}
	}
	if len(m2) != 2 || len(fake.opened) != 2 {
		t.Fatalf("m2 ran %d times and the session opened %d times, want 2 and 2", len(m2), len(fake.opened))
	}
	if m2[0].Context != m2[1].Context || strings.Contains(m2[1].Context, "app instructions") {
		t.Errorf("the recovered turn's context changed:\n%q\n%q", m2[0].Context, m2[1].Context)
	}
}

package room_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/gfx-labs/protocol7/pkg/domain"
	"github.com/gfx-labs/protocol7/pkg/domain/navi"
	"github.com/gfx-labs/protocol7/pkg/orchestration/room"
	"github.com/gfx-labs/protocol7/pkg/p7"
	naviv1 "github.com/gfx-labs/protocol7/pkg/transport/naviapi/navi/v1"
)

// hooks is what the thread's workflow was seen to do, from the fake session
// and the app's hooks.
type hooks struct {
	mu        sync.Mutex
	published []*room.RoomEvent
	sessionID string
	// release ends a turn that waits, and onWait is called when it starts.
	release chan struct{}
	onWait  func()
	// seen is what the app's tool read in a turn.
	author  string
	admin   bool
	authors []string
	session string
	local   any
	// prompts are the text and the identity of each turn.
	prompts    []string
	identities []*room.Author
	// reported is set when the report hook finished.
	reported bool
	// betweenTurns is what Author said after the turn.
	betweenTurns *room.Author
	thread       *room.Thread
	// cuts is how many turns whose prompt says "cut" lose their model
	// connection after some text, and turnIDs are the IDs of the turns that
	// ran, in order.
	cuts    int
	turnIDs []string
	// interrupt makes a turn that says "cut" end as interrupted.
	interrupt bool
}

// threadEnvironment is a test environment that runs the real thread workflow
// with a fake session, a log that records what is published and the app's
// hooks: a tool that reads the thread, and a report hook.
func threadEnvironment(t *testing.T, onReport func(workflow.Context, *room.Thread, *navi.Report, *hooks)) (*testsuite.TestWorkflowEnvironment, *hooks) {
	t.Helper()
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.SetDataConverter(p7.DataConverter())
	seen := &hooks{release: make(chan struct{})}
	options := room.Options{
		Log:   room.NewLog(nil),
		Agent: "agent",
		Session: func(*room.Thread) p7.SessionSpec {
			return p7.SessionSpec{Placement: p7.Placement{Backend: p7.BackendHost, Host: "test"}}
		},
		Prompt: func(_ workflow.Context, turn *room.Turn) (room.Prompt, error) {
			var lines []string
			for _, message := range turn.Messages {
				lines = append(lines, message.Author.Name+": "+room.Plain(message))
			}
			seen.mu.Lock()
			seen.prompts = append(seen.prompts, strings.Join(lines, "\n"))
			seen.identities = append(seen.identities, turn.Identity)
			seen.mu.Unlock()
			return room.Prompt{Text: strings.Join(lines, "\n")}, nil
		},
		Tools: func(thread *room.Thread) []p7.Tool {
			seen.thread = thread
			thread.SetLocal("kept by the tools")
			return []p7.Tool{{
				Name:        "look",
				Description: "Look at the thread.",
				InputSchema: json.RawMessage(`{"type":"object","properties":{}}`),
				Run: func(workflow.Context, p7.ToolCall) (p7.ToolResult, error) {
					seen.mu.Lock()
					defer seen.mu.Unlock()
					seen.author, seen.admin = thread.Author().GetLogin(), thread.Author().GetAdmin()
					for _, author := range thread.Authors() {
						seen.authors = append(seen.authors, author.GetLogin())
					}
					seen.session = thread.Session().ID
					seen.local = thread.Local()
					return p7.TextResult("looked"), nil
				},
			}}
		},
	}
	if onReport != nil {
		options.Report = func(ctx workflow.Context, thread *room.Thread, report *navi.Report) {
			onReport(ctx, thread, report, seen)
		}
	}
	env.RegisterWorkflowWithOptions(room.NewThread(options), workflow.RegisterOptions{Name: room.ThreadWorkflowName})
	env.RegisterActivityWithOptions(func(_ context.Context, event *room.RoomEvent) error {
		seen.mu.Lock()
		defer seen.mu.Unlock()
		seen.published = append(seen.published, event)
		return nil
	}, activity.RegisterOptions{Name: room.ActivityPublish})
	env.RegisterActivityWithOptions(func(_ context.Context, request domain.SessionRequest) (domain.SessionHandle, error) {
		seen.mu.Lock()
		defer seen.mu.Unlock()
		seen.sessionID = request.ID
		return domain.SessionHandle{ID: request.ID, TaskQueue: "local-test"}, nil
	}, activity.RegisterOptions{Name: domain.ActivityOpenSession})
	env.RegisterActivityWithOptions(func(ctx context.Context, request domain.TurnRequest) (domain.TurnResult, error) {
		if strings.Contains(request.Prompt, "wait") {
			seen.onWait()
			<-seen.release
		}
		seen.mu.Lock()
		seen.turnIDs = append(seen.turnIDs, request.Turn)
		cut := strings.Contains(request.Prompt, "cut") && seen.cuts > 0
		if cut {
			seen.cuts--
		}
		interrupt := seen.interrupt
		seen.mu.Unlock()
		if cut {
			// The harness wrote some text, made a call and lost the model.
			result := domain.TurnResult{Turn: request.Turn, Text: "Layout problem; let me look at the shot.", StopReason: p7.StopFailed,
				Failure: &domain.TurnFailure{Kind: "network", Message: "read stream: connection reset by peer"}}
			if interrupt {
				result.StopReason, result.Failure = p7.StopInterrupted, &domain.TurnFailure{Message: "the session's processes stopped during the turn"}
			}
			return result, nil
		}
		return domain.TurnResult{Text: "answer to " + request.Prompt, Turn: request.Turn, StopReason: p7.StopEndTurn}, nil
	}, activity.RegisterOptions{Name: domain.ActivityRunTurn})
	env.RegisterActivityWithOptions(func(context.Context, domain.CloseRequest) error { return nil }, activity.RegisterOptions{Name: domain.ActivityCloseSession})
	// The thread tells its room what the agent does.
	env.OnSignalExternalWorkflow(mock.Anything, mock.Anything, "", room.SignalThread, mock.Anything).Return(nil)
	return env, seen
}

func threadWith(text string) *room.ThreadState {
	alice := &room.Author{Kind: room.AuthorHuman, Login: "alice", Name: "Alice", Admin: true}
	message := &room.RoomMessage{Id: "m1", Room: "r", Thread: "t1", Author: alice, Parts: room.Text(text), Time: timestamppb.Now()}
	bob := &room.RoomMessage{Id: "m2", Room: "r", Thread: "t1", Author: &room.Author{Kind: room.AuthorHuman, Login: "bob", Name: "Bob"}, Parts: room.Text("me too"), Time: timestamppb.Now()}
	return &room.ThreadState{
		Room: "r", Id: "t1", Project: "p", Root: "m1", Status: room.StatusIdle, LastActive: timestamppb.Now(),
		Queue: []*room.Inbound{{Message: message, OnBehalfOf: "alice"}, {Message: bob, OnBehalfOf: "bob"}},
	}
}

func lookCall(t *testing.T, env *testsuite.TestWorkflowEnvironment, seen *hooks, done func()) {
	t.Helper()
	// A tool call comes from inside a turn, which runs on an activity goroutine:
	// it is made on the main loop.
	env.RegisterDelayedCallback(func() {
		seen.mu.Lock()
		session := seen.sessionID
		seen.mu.Unlock()
		env.UpdateWorkflow(domain.UpdateToolCall, "", &testsuite.TestUpdateCallback{
			OnAccept: func() {},
			OnReject: func(err error) { t.Errorf("look rejected: %v", err) },
			OnComplete: func(_ any, err error) {
				if err != nil {
					t.Errorf("look: %v", err)
				}
				done()
			},
		}, p7.ToolCall{Session: session, Tool: "look", Arguments: json.RawMessage(`{}`)})
	}, 0)
}

// A tool of the thread's session reads who the running turn works for and the
// session, and the app's state of the run, and between turns there is no
// author. A report of a chat that works for the thread reaches the app's hook,
// which wakes the agent with a message on behalf of that member, who is known
// from the turn before.
func TestAThreadsHooksInARealRun(t *testing.T) {
	env, seen := threadEnvironment(t, func(ctx workflow.Context, thread *room.Thread, report *navi.Report, seen *hooks) {
		seen.mu.Lock()
		seen.betweenTurns = thread.Author()
		seen.mu.Unlock()
		err := thread.Notify(ctx, &room.Author{Kind: room.AuthorAgent, Name: "sub-chat"}, room.Text("child "+report.ChatId+" is done"), &room.Author{Login: "alice"})
		require.NoError(t, err)
	})
	seen.onWait = func() { lookCall(t, env, seen, func() { close(seen.release) }) }
	env.RegisterDelayedCallback(func() { env.SignalWorkflow(navi.SignalReport, &navi.Report{ChatId: "c9", Ended: true}) }, time.Minute)
	env.RegisterDelayedCallback(func() { env.CancelWorkflow() }, 2*time.Minute)
	env.ExecuteWorkflow(room.ThreadWorkflowName, threadWith("please wait"))
	require.True(t, env.IsWorkflowCompleted())
	require.True(t, errors.Is(env.GetWorkflowError(), context.Canceled) || env.GetWorkflowError() != nil)

	seen.mu.Lock()
	defer seen.mu.Unlock()
	require.Equal(t, "alice", seen.author)
	require.Equal(t, []string{"alice", "bob"}, seen.authors, "a turn that answers two people says so")
	require.True(t, seen.admin, "the author keeps navi's admin flag")
	require.Equal(t, seen.sessionID, seen.session)
	require.Equal(t, "kept by the tools", seen.local)
	require.Nil(t, seen.betweenTurns, "no turn runs when the report comes")
	require.Len(t, seen.prompts, 2, "the report's message is answered by a turn of its own")
	require.Equal(t, "Alice: please wait\nBob: me too", seen.prompts[0])
	require.Equal(t, "sub-chat: child c9 is done", seen.prompts[1])
	require.Equal(t, "alice", seen.identities[1].GetLogin())
	require.True(t, seen.identities[1].GetAdmin(), "the notice is on behalf of the member as the thread knew them")
	require.Nil(t, seen.thread.Author(), "no author after the turns")
}

// A thread that a goroutine of its own works for does not continue as new onto
// a newer build until the goroutine is done: here a report hook that takes
// hours to notify the agent. It continues as new afterwards.
func TestAHeldThreadDoesNotContinueAsNew(t *testing.T) {
	env, seen := threadEnvironment(t, func(ctx workflow.Context, thread *room.Thread, report *navi.Report, seen *hooks) {
		_ = workflow.Sleep(ctx, 3*time.Hour)
		_ = thread.Notify(ctx, &room.Author{Kind: room.AuthorAgent, Name: "sub-chat"}, room.Text("late result"), &room.Author{Login: "alice"})
		seen.mu.Lock()
		seen.reported = true
		seen.mu.Unlock()
	})
	env.RegisterDelayedCallback(func() { env.SetTargetWorkerDeploymentVersionChanged(true) }, 10*time.Minute)
	env.RegisterDelayedCallback(func() { env.SignalWorkflow(navi.SignalReport, &navi.Report{ChatId: "c9", Ended: true}) }, 20*time.Minute)
	env.ExecuteWorkflow(room.ThreadWorkflowName, threadWith("hello"))

	var continued *workflow.ContinueAsNewError
	require.ErrorAs(t, env.GetWorkflowError(), &continued)
	seen.mu.Lock()
	defer seen.mu.Unlock()
	require.True(t, seen.reported, "the thread waited for the hook before it continued as new")
	require.Len(t, seen.prompts, 2, "and the message the hook posted was answered first")
}

// events returns the replies of the agent and the turn ends that the thread
// published.
func (h *hooks) events() (replies []string, ended []*naviv1.TurnEnded) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, event := range h.published {
		if message := event.GetMessagePosted(); message != nil && message.Author.Kind == room.AuthorAgent {
			replies = append(replies, room.Plain(message))
		}
		if turn := event.GetTurnEnded(); turn != nil {
			ended = append(ended, turn)
		}
	}
	return replies, ended
}

// A turn that loses its model connection in the middle (the PDP behind the
// models restarted) is not finished: the thread waits and prompts the same
// session again under a turn ID of its own, and the reply is the answer of
// the second prompt, not the text of the first that was cut.
func TestACutTurnIsPromptedAgain(t *testing.T) {
	env, seen := threadEnvironment(t, nil)
	seen.cuts = 1
	env.RegisterDelayedCallback(func() { env.CancelWorkflow() }, 10*time.Minute)
	env.ExecuteWorkflow(room.ThreadWorkflowName, threadWith("cut the layout"))

	replies, ended := seen.events()
	require.Equal(t, []string{"answer to Alice: cut the layout\nBob: me too"}, replies, "the text before the cut is not an answer")
	require.Len(t, ended, 1)
	require.Equal(t, p7.StopEndTurn, ended[0].StopReason)
	require.Empty(t, ended[0].Error)
	seen.mu.Lock()
	defer seen.mu.Unlock()
	require.Len(t, seen.turnIDs, 2, "the turn was prompted again")
	require.NotEqual(t, seen.turnIDs[0], seen.turnIDs[1], "a repeated turn ID returns the first outcome, so the retry has its own")
	require.Contains(t, seen.turnIDs[1], seen.turnIDs[0])
}

// A turn that is cut off every time is prompted as often as the retries say,
// and then the thread says so and the turn is failed. What the agent wrote
// before the cut is not posted as its answer.
func TestATurnCutEveryTimeFails(t *testing.T) {
	for _, interrupt := range []bool{false, true} {
		env, seen := threadEnvironment(t, nil)
		seen.cuts, seen.interrupt = 100, interrupt
		env.RegisterDelayedCallback(func() { env.CancelWorkflow() }, 20*time.Minute)
		env.ExecuteWorkflow(room.ThreadWorkflowName, threadWith("cut the layout"))

		replies, ended := seen.events()
		require.Equal(t, []string{room.CutOffText}, replies, "interrupted=%v: the thread says it was cut off and posts no half-finished text", interrupt)
		require.Len(t, ended, 1)
		require.Equal(t, room.CutOffText, ended[0].Error)
		if interrupt {
			require.Equal(t, p7.StopInterrupted, ended[0].StopReason)
			require.Len(t, seen.turnIDs, 1, "a session whose processes are gone is not prompted again")
		} else {
			require.Equal(t, p7.StopFailed, ended[0].StopReason)
			require.Len(t, seen.turnIDs, 1+len(room.DefaultCutRetries))
		}
	}
}

// A stop while the thread waits to prompt again ends the turn at once.
func TestAStopEndsTheWaitToPromptAgain(t *testing.T) {
	env, seen := threadEnvironment(t, nil)
	seen.cuts = 100
	env.RegisterDelayedCallback(func() { env.SignalWorkflow(room.SignalStop, &room.StopTurnRequest{}) }, 10*time.Second)
	env.RegisterDelayedCallback(func() { env.CancelWorkflow() }, 20*time.Minute)
	env.ExecuteWorkflow(room.ThreadWorkflowName, threadWith("cut the layout"))

	replies, ended := seen.events()
	require.Empty(t, replies)
	require.Len(t, ended, 1)
	require.Equal(t, p7.StopCancelled, ended[0].StopReason)
	seen.mu.Lock()
	defer seen.mu.Unlock()
	require.Len(t, seen.turnIDs, 1)
}

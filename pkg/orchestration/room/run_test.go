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

package room

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/gfx-labs/protocol7/pkg/p7"
)

// A tool of a thread's session reaches the thread through the hooks: Say posts
// the agent's message in the log, and Notify posts a message that the agent did
// not write, queues it for the next turn on behalf of a member, and keeps that
// member's identity for the turn that answers it. Hold is counted.
func TestThreadHooks(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.SetDataConverter(p7.DataConverter())
	var published []*RoomEvent
	env.RegisterActivityWithOptions(func(_ context.Context, event *RoomEvent) error {
		published = append(published, event)
		return nil
	}, activity.RegisterOptions{Name: ActivityPublish})

	type seen struct {
		Queue    []string
		OnBehalf string
		Admin    bool
		Author   string
		Held     int
		Idle     bool
	}
	hooks := func(ctx workflow.Context) (seen, error) {
		state := &ThreadState{Room: "r", Id: "t", Project: "p"}
		run := &threadRun{state: state, options: Options{Agent: "robot"}}
		run.view = &Thread{state: state, run: run}
		thread := run.view

		var out seen
		if err := thread.Say(ctx, Text("a question for @alice")); err != nil {
			return out, err
		}
		release := thread.Hold()
		out.Held = thread.holds
		alice := &Author{Kind: AuthorHuman, Login: "alice", Name: "Alice", Admin: true}
		thread.models, thread.credentials = []string{"m"}, "profile"
		if err := thread.Notify(ctx, &Author{Kind: AuthorAgent, Name: "robot (sub-chat)"}, Text("it is done"), alice); err != nil {
			return out, err
		}
		// A workflow that works for the thread tells it with a notice, and a
		// repeat of it is the same message.
		run.notice(ctx, &Notice{From: "research", Text: "the record", OnBehalfOf: "alice", ID: "r1"})
		run.notice(ctx, &Notice{From: "research", Text: "the record", OnBehalfOf: "alice", ID: "r1"})
		release()
		if thread.holds != 0 {
			out.Held = -1
		}
		for _, queued := range state.Queue {
			out.Queue = append(out.Queue, Plain(queued.Message))
			out.OnBehalf = queued.OnBehalfOf
			who := run.identity(queued)
			out.Admin, out.Author = who.Admin, who.Login
			out.Idle = calls(queued) && queued.Credentials == "profile" && slices.Equal(queued.Models, []string{"m"})
		}
		return out, nil
	}
	env.RegisterWorkflow(hooks)
	env.SetStartTime(time.Now())
	env.ExecuteWorkflow(hooks)
	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())
	var got seen
	require.NoError(t, env.GetWorkflowResult(&got))
	require.Equal(t, seen{Queue: []string{"it is done", "the record"}, OnBehalf: "alice", Admin: true, Author: "alice", Held: 1, Idle: true}, got)

	require.Len(t, published, 4)
	require.Equal(t, "notify-r1", published[2].GetId())
	require.Equal(t, published[2].GetId(), published[3].GetId(), "a repeated notice is one event of the log")
	say, notice := published[0].GetMessagePosted(), published[1].GetMessagePosted()
	require.Equal(t, "robot", say.GetAuthor().GetName())
	require.Equal(t, AuthorAgent, say.GetAuthor().GetKind())
	require.Equal(t, "a question for @alice", Plain(say))
	require.Equal(t, "t", say.GetThread())
	require.Equal(t, "robot (sub-chat)", notice.GetAuthor().GetName())
	require.Equal(t, "it is done", Plain(notice))
}

// The author of a message keeps navi's word that they administer the project,
// whether or not they are a member of the room, so that a thread's tools know
// whom the turn works for. A caller who is not an admin is not made one.
func TestResolveKeepsAdmin(t *testing.T) {
	state := &RoomState{Id: "r", Members: []*Member{{Login: "alice", Role: RoleMember}, {Login: "bob", Role: RoleMember}}}
	for _, test := range []struct {
		by    *Author
		admin bool
	}{
		{&Author{Login: "alice", Admin: true}, true},
		{&Author{Login: "bob"}, false},
		{&Author{Login: "carol", Admin: true}, true},
	} {
		who, err := resolve(state, test.by, RoleMember)
		require.NoError(t, err)
		require.Equal(t, test.admin, who.author.GetAdmin(), test.by.Login)
	}
}

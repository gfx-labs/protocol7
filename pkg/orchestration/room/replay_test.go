package room_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/gfx-labs/protocol7/pkg/domain"
	"github.com/gfx-labs/protocol7/pkg/orchestration/room"
	"github.com/gfx-labs/protocol7/pkg/p7"
)

// noFrames is a reader of session frames that holds none.
type noFrames struct{}

func (noFrames) ReadSince(context.Context, string, time.Time, func(domain.Frame) error) error {
	return nil
}

// The histories of a room and of a thread, recorded on a Temporal dev server
// from master as it was before turn progress (protocol7 c23fa6d, the test of
// TestRoomsAnswerInThreads with its histories written out), replay on the
// workflows as they are, with a reader of frames set, as a worker that serves
// progress has it. A thread that ran a turn before the change starts no
// progress activity, because workflow.GetVersion(turn-progress) says it began
// before it.
//
// The three histories of agent-replies were recorded the same way from master
// before the room's agent-replies setting and the threads' reports to their
// room (protocol7 748062a, the same test with its histories written out): the
// room's, the thread of three more turns and the fork's with its idle close.
// A thread that began before replays without the report to its room, because
// workflow.GetVersion(thread-activity) says so. The thread's history holds three turns, a quiet message, a stop,
// and the session's idle close; the room's holds the posts, the fork and the
// updates.
func TestRoomHistoriesReplay(t *testing.T) {
	options := room.Options{
		Log:    room.NewLog(nil),
		Frames: noFrames{},
		Prompt: func(workflow.Context, *room.Turn) (room.Prompt, error) { return room.Prompt{Text: "x"}, nil },
		Session: func(*room.Thread) p7.SessionSpec {
			return p7.SessionSpec{Placement: p7.Placement{Backend: p7.BackendHost, Host: "replay"}}
		},
	}
	tests := []struct{ name, file string }{
		{"room", "testdata/room-before-progress.json"},
		{"thread", "testdata/thread-before-progress.json"},
		{"room before agent replies", "testdata/room-before-agent-replies.json"},
		{"thread before agent replies", "testdata/thread-before-agent-replies.json"},
		{"fork before agent replies", "testdata/thread-fork-before-agent-replies.json"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			replayer, err := worker.NewWorkflowReplayerWithOptions(worker.WorkflowReplayerOptions{DataConverter: p7.DataConverter()})
			require.NoError(t, err)
			replayer.RegisterWorkflowWithOptions(room.Room, workflow.RegisterOptions{Name: room.RoomWorkflowName})
			replayer.RegisterWorkflowWithOptions(room.NewThread(options), workflow.RegisterOptions{Name: room.ThreadWorkflowName})
			require.NoError(t, replayer.ReplayWorkflowHistoryFromJSONFile(nil, test.file))
		})
	}
}

// The history of a thread whose turn lost its model connection, recorded on a
// Temporal dev server from master before a cut turn was prompted again (protocol7
// b127c99, with a turn that ends as failed with a network failure after some
// text), replays on the workflow as it is: that run posted the text as the
// reply, and workflow.GetVersion(turn-cut-off) says it began before the change,
// so the thread does not wait and prompt again.
func TestThreadHistoryBeforeCutOffReplays(t *testing.T) {
	options := room.Options{
		Log:    room.NewLog(nil),
		Prompt: func(workflow.Context, *room.Turn) (room.Prompt, error) { return room.Prompt{Text: "x"}, nil },
		Session: func(*room.Thread) p7.SessionSpec {
			return p7.SessionSpec{Placement: p7.Placement{Backend: p7.BackendHost, Host: "rec"}}
		},
	}
	replayer, err := worker.NewWorkflowReplayerWithOptions(worker.WorkflowReplayerOptions{DataConverter: p7.DataConverter()})
	require.NoError(t, err)
	replayer.RegisterWorkflowWithOptions(room.NewThread(options), workflow.RegisterOptions{Name: room.ThreadWorkflowName})
	require.NoError(t, replayer.ReplayWorkflowHistoryFromJSONFile(nil, "testdata/thread-before-cut-off.json"))
}

// The history of a thread whose first turn ran on a worker from before a cut
// turn was prompted again (protocol7 b127c99) and whose second turn was cut off
// and prompted again by the code as it is, replays on the workflow as it is.
// The first turn records no workflow.GetVersion(turn-cut-off), so the run's
// answer for that ID is workflow.DefaultVersion for the whole run, and the
// second turn records a marker for its own ID (turn-cut-off/<turn>). A workflow
// that asked only the one ID would not find the second turn's marker. It was
// recorded on a Temporal dev server with the first turn on a worker built from a
// git worktree of b127c99 and the second on one built from this change.
func TestThreadHistoryCutOffAfterAnOldTurnReplays(t *testing.T) {
	options := room.Options{
		Log:    room.NewLog(nil),
		Frames: noFrames{},
		Prompt: func(workflow.Context, *room.Turn) (room.Prompt, error) { return room.Prompt{Text: "x"}, nil },
		Session: func(*room.Thread) p7.SessionSpec {
			return p7.SessionSpec{Placement: p7.Placement{Backend: p7.BackendHost, Host: "rec"}}
		},
		CutRetries: []time.Duration{100 * time.Millisecond, 100 * time.Millisecond},
	}
	replayer, err := worker.NewWorkflowReplayerWithOptions(worker.WorkflowReplayerOptions{DataConverter: p7.DataConverter()})
	require.NoError(t, err)
	replayer.RegisterWorkflowWithOptions(room.NewThread(options), workflow.RegisterOptions{Name: room.ThreadWorkflowName})
	require.NoError(t, replayer.ReplayWorkflowHistoryFromJSONFile(nil, "testdata/thread-cut-off-after-old-turn.json"))
}

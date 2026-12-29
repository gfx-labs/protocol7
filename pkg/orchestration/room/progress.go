package room

import (
	"cmp"
	"context"
	"fmt"
	"sync"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/gfx-labs/protocol7/pkg/domain"
	"github.com/gfx-labs/protocol7/pkg/execution/journal"
	naviv1 "github.com/gfx-labs/protocol7/pkg/transport/naviapi/navi/v1"
)

const (
	// DefaultProgressInterval is the least time between two TurnProgress
	// events of a turn. The Discord gateway edits a placeholder message from
	// them and Discord limits how often that may be done.
	DefaultProgressInterval = 2 * time.Second
	// progressText bounds the text of one event. A longer reply is cut to its
	// end, which is what a person watching wants to see.
	progressText = 4000
	// progressSkew is how far before the turn's start the reader of the
	// session's frames begins, for a clock that differs from the stream's.
	progressSkew = time.Minute
)

// FrameReader reads the frames of a session from a time on. *stream.Stream is
// one.
type FrameReader interface {
	ReadSince(ctx context.Context, session string, since time.Time, handle func(domain.Frame) error) error
}

// ProgressRequest is the input of ActivityProgress.
type ProgressRequest struct {
	Room    string    `json:"room"`
	Thread  string    `json:"thread"`
	Session string    `json:"session"`
	Turn    string    `json:"turn"`
	Since   time.Time `json:"since"`
	// Shown is the turn ID the events carry, when the turn followed is a new
	// prompt of the turn that the room shows (a retry). Empty is Turn.
	Shown string `json:"shown,omitempty"`
}

// progress follows one turn through the session's frames and publishes what it
// has produced, at most once each interval, until the turn ends or ctx is
// cancelled. A frame it has not seen is not lost: the next event has all the
// text so far.
func (o *Options) progress(ctx context.Context, request ProgressRequest) error {
	interval := o.ProgressInterval
	if interval <= 0 {
		interval = DefaultProgressInterval
	}
	ctx, stop := context.WithCancel(ctx)
	defer stop()

	var (
		mu      sync.Mutex
		decoder = journal.NewDecoder(request.Session)
		turn    = journal.NewTurn(request.Turn)
		tools   []*naviv1.ToolProgress
		last    int64
		dirty   bool
		ended   bool
	)
	observe := func(frame domain.Frame) error {
		mu.Lock()
		defer mu.Unlock()
		for _, event := range decoder.Decode(frame) {
			running := turn.Started() && !turn.Ended()
			turn.Observe(event)
			if !running {
				continue
			}
			switch event.Kind {
			case domain.EventToolCall, domain.EventToolUpdate:
				tools = mergeTool(tools, event.Tool)
			case domain.EventMessage:
			default:
				continue
			}
			last, dirty = frame.Seq, true
		}
		if turn.Ended() {
			ended = true
			stop()
		}
		return nil
	}
	reading := make(chan error, 1)
	go func() {
		reading <- o.Frames.ReadSince(ctx, request.Session, request.Since.Add(-progressSkew), observe)
	}()

	flush := func() error {
		mu.Lock()
		if !dirty || ended {
			mu.Unlock()
			return nil
		}
		text, truncated := tail(turn.Result().Text, progressText)
		event := &RoomEvent{
			// The last frame the event covers names it: an attempt of this
			// activity that runs again publishes the same ID for the same
			// content.
			Id:   fmt.Sprintf("%s/progress/%d", request.Turn, last),
			Room: request.Room, Thread: request.Thread, Time: timestamppb.Now(),
			Event: &naviv1.RoomEvent_TurnProgress{TurnProgress: &naviv1.TurnProgress{
				Turn: cmp.Or(request.Shown, request.Turn), Text: text, Truncated: truncated, Tools: cloneTools(tools),
			}},
		}
		dirty = false
		mu.Unlock()
		_, err := o.Log.Publish(ctx, event)
		return err
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			// The turn ended or the workflow cancelled the activity.
			if err := <-reading; err != nil && !ended {
				return err
			}
			return nil
		case err := <-reading:
			if err != nil && !ended {
				return err
			}
			return nil
		case <-ticker.C:
			mu.Lock()
			seen := last
			mu.Unlock()
			activity.RecordHeartbeat(ctx, seen)
			if err := flush(); err != nil {
				return err
			}
		}
	}
}

// mergeTool applies a tool call or an update to the calls so far. An update
// carries only what changed.
func mergeTool(tools []*naviv1.ToolProgress, event *domain.ToolEvent) []*naviv1.ToolProgress {
	if event == nil || event.ID == "" {
		return tools
	}
	for _, tool := range tools {
		if tool.Id == event.ID {
			if event.Title != "" {
				tool.Title = event.Title
			}
			if event.Kind != "" {
				tool.Kind = event.Kind
			}
			if event.Status != "" {
				tool.Status = event.Status
			}
			return tools
		}
	}
	return append(tools, &naviv1.ToolProgress{Id: event.ID, Title: event.Title, Kind: event.Kind, Status: event.Status})
}

func cloneTools(tools []*naviv1.ToolProgress) []*naviv1.ToolProgress {
	out := make([]*naviv1.ToolProgress, len(tools))
	for i, tool := range tools {
		out[i] = &naviv1.ToolProgress{Id: tool.Id, Title: tool.Title, Kind: tool.Kind, Status: tool.Status}
	}
	return out
}

// tail is the last n bytes of text, on a rune boundary, and whether it cut.
func tail(text string, n int) (string, bool) {
	if len(text) <= n {
		return text, false
	}
	cut := len(text) - n
	for cut < len(text) && !utf8RuneStart(text[cut]) {
		cut++
	}
	return text[cut:], true
}

func utf8RuneStart(b byte) bool { return b&0xC0 != 0x80 }

// progressOptions are those of the activity that follows a turn. It has no
// start-to-close limit shorter than a turn, and a failure is not worth many
// attempts: the next event or the reply covers what it missed.
var progressOptions = workflow.ActivityOptions{
	StartToCloseTimeout: 3 * time.Hour,
	HeartbeatTimeout:    30 * time.Second,
	RetryPolicy:         &temporal.RetryPolicy{InitialInterval: time.Second, MaximumInterval: 10 * time.Second, MaximumAttempts: 3},
}

// followProgress starts the activity that publishes the turn's progress and
// returns the function that ends it. It is for a thread whose app gave the
// room a reader of frames, and does nothing for another.
func (t *threadRun) followProgress(ctx workflow.Context, turnID, shown string) func() {
	if t.options.Frames == nil || t.session == nil {
		return func() {}
	}
	// A thread that began before turn progress ran its turns without the
	// activity, and replays as it did.
	if workflow.GetVersion(ctx, "turn-progress", workflow.DefaultVersion, 1) == workflow.DefaultVersion {
		return func() {}
	}
	follow, cancel := workflow.WithCancel(ctx)
	workflow.ExecuteActivity(workflow.WithActivityOptions(follow, progressOptions), ActivityProgress, ProgressRequest{
		Room: t.state.Room, Thread: t.state.Id, Session: t.session.ID, Turn: turnID, Shown: shown, Since: workflow.Now(ctx),
	})
	return cancel
}

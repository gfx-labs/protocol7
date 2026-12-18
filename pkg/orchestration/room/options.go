package room

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/workflow"

	"github.com/gfx-labs/protocol7/pkg/p7"
)

// DefaultIdleLimit is how long a thread's session is kept with no turn when
// the room sets no limit.
const DefaultIdleLimit = 30 * time.Minute

// Registry is where Register puts the workflows and activities. *p7.Worker
// is one.
type Registry interface {
	RegisterWorkflow(name string, function any)
	RegisterActivity(name string, function any)
}

// Options are what an app gives the rooms. The SDK holds no prompt text: what
// the agent reads, which tools it has and what it may do come from here.
type Options struct {
	// Log is the event log the rooms write. Required.
	Log *Log
	// Prompt is the text of one turn. It is called in the thread's workflow,
	// so it may run activities, and it must be deterministic otherwise. It
	// puts the queued messages, with their authors, in Text, and what the
	// agent should know first (instructions, a briefing) in Context.
	// Required.
	Prompt func(ctx workflow.Context, turn *Turn) (Prompt, error)
	// Session is the template of a thread's session: where it runs, its
	// inputs, pool, limit and idle limit. The SDK adds Tools and
	// Permissions, and the turn's models when the template names none.
	// Required.
	Session func(thread *Thread) p7.SessionSpec
	// Tools returns the tools of a thread's session. Their calls run in the
	// thread's workflow, so a tool reads the identity of the turn that runs
	// from Thread.Credentials. A session keeps the tools it was opened with,
	// so the same thread must return the same tools. Nil offers none.
	Tools func(thread *Thread) []p7.Tool
	// Permissions decides the agent's permission requests. Nil allows every
	// request.
	Permissions func(ctx workflow.Context, thread *Thread, request p7.PermissionRequest) (p7.PermissionDecision, error)
	// Frames reads the frames of a session, which lets the room publish
	// TurnProgress events while a turn runs. Nil publishes none. It must read
	// the stream the core workers publish to.
	Frames FrameReader
	// ProgressInterval is the least time between two TurnProgress events of
	// a turn. Zero is DefaultProgressInterval.
	ProgressInterval time.Duration
	// Agent is the name shown on the agent's messages.
	Agent string
	// Activities are the app's own activities, by name, for its tools and
	// prompt. Register registers them with the room's.
	Activities map[string]any
}

// Prompt is what a turn sends. Text is shown as the person's message and
// Context goes in front of it, hidden. Text is required.
type Prompt struct {
	Text    string
	Context string
}

// Thread is one thread as the app's hooks see it.
type Thread struct {
	state *ThreadState
}

// Room is the ID of the thread's room.
func (t *Thread) Room() string { return t.state.Room }

// Project is the navi project of the thread's room.
func (t *Thread) Project() string { return t.state.Project }

// ID is the thread's ID.
func (t *Thread) ID() string { return t.state.Id }

// Credentials is the PDP profile of the turn that runs: the first queued
// message's member's, or the room's. A tool of the session uses it for what it
// does on the member's behalf. It is empty between turns.
func (t *Thread) Credentials() string { return t.state.Credentials }

// State is the thread's state, for reading.
func (t *Thread) State() *ThreadState { return t.state }

// Turn is what a turn answers, for Options.Prompt.
type Turn struct {
	Room   string
	Thread string
	// Messages are the queued messages in the order they came, with their
	// authors. A quiet message is context only: Asked leaves it out.
	Messages []*RoomMessage
	// Identity is the member whose identity the turn uses, the author of the
	// first message that is not quiet. Models and Credentials are theirs, or
	// the room's.
	Identity    *Author
	Models      []string
	Credentials string
	// NewConversation is true when the agent's conversation knows nothing
	// earlier: it is the first turn, or the session was opened again after
	// it was closed for idleness or lost. Its instructions go in this turn.
	NewConversation bool
	// Brief is what a new conversation can be told of what went before. Nil
	// when there is nothing.
	Brief *Briefing
}

// Asked are the messages that are not quiet.
func (t *Turn) Asked() []*RoomMessage {
	var asked []*RoomMessage
	for _, message := range t.Messages {
		if !message.Quiet {
			asked = append(asked, message)
		}
	}
	return asked
}

// BriefReason says why a conversation is briefed.
type BriefReason string

const (
	// BriefIdle: the session was closed after the room's idle limit, and its
	// workspace with it. A new session was opened.
	BriefIdle BriefReason = "idle"
	// BriefLost: the session's directory was lost and no snapshot restored it.
	BriefLost BriefReason = "lost"
	// BriefFork: the thread is a fork, and this is its first turn.
	BriefFork BriefReason = "fork"
)

// Briefing is what a new conversation of a thread is told of what was said.
type Briefing struct {
	Reason BriefReason
	// History is the thread's last exchanges before this turn, oldest first,
	// for BriefIdle and BriefLost. A message is cut short.
	History []*Exchange
	// Transcript is the messages of the source thread before the fork, oldest
	// first, for BriefFork.
	Transcript []*RoomMessage
	// ForkedFrom says where the fork came from.
	ForkedFrom *ThreadOrigin
}

// Register registers the room workflow (RoomWorkflowName), the thread
// workflow (ThreadWorkflowName), the activities that write and read the log
// and the options' activities on registry. Register the p7 worker's tools
// and permission handlers' dependencies separately.
func Register(registry Registry, options Options) error {
	if registry == nil {
		return errors.New("register rooms: no registry")
	}
	if options.Log == nil || options.Prompt == nil || options.Session == nil {
		return errors.New("register rooms: Log, Prompt and Session are required")
	}
	for name, function := range options.Activities {
		if name == "" || function == nil {
			return fmt.Errorf("register rooms: activity %q needs a name and a function", name)
		}
	}
	registry.RegisterWorkflow(RoomWorkflowName, Room)
	registry.RegisterWorkflow(ThreadWorkflowName, NewThread(options))
	registry.RegisterActivity(ActivityPublish, func(ctx context.Context, event *RoomEvent) error {
		seq, err := options.Log.Publish(ctx, event)
		if err != nil {
			return err
		}
		activity.GetLogger(ctx).Debug("event published", "room", event.Room, "event", event.Id, "seq", seq)
		return nil
	})
	registry.RegisterActivity(ActivityTranscript, func(ctx context.Context, request TranscriptRequest) (*Transcript, error) {
		return options.Log.transcript(ctx, request)
	})
	registry.RegisterActivity(ActivityMessage, func(ctx context.Context, request MessageRequest) (*RoomMessage, error) {
		return options.Log.message(ctx, request)
	})
	if options.Frames != nil {
		registry.RegisterActivity(ActivityProgress, options.progress)
	}
	// In name order, so that two workers register alike.
	for _, name := range sortedKeys(options.Activities) {
		registry.RegisterActivity(name, options.Activities[name])
	}
	return nil
}

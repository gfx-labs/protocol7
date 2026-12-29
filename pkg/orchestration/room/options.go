package room

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/gfx-labs/protocol7/pkg/domain/navi"
	"github.com/gfx-labs/protocol7/pkg/p7"
	naviv1 "github.com/gfx-labs/protocol7/pkg/transport/naviapi/navi/v1"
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
	// Report handles what a chat that works for the thread reports with
	// navi.SignalReport: the thread's tools start such a chat with the thread
	// as its owner (Request.Owner is the thread's workflow ID, which is
	// workflow.GetInfo(ctx).WorkflowExecution.ID in a tool). It runs in a
	// goroutine of the thread's workflow, so it may run activities and call
	// Thread.Notify, and the thread does not continue as new while it runs.
	// Nil ignores the reports.
	Report func(ctx workflow.Context, thread *Thread, report *navi.Report)
	// Frames reads the frames of a session, which lets the room publish
	// TurnProgress events while a turn runs. Nil publishes none. It must read
	// the stream the core workers publish to.
	Frames FrameReader
	// ProgressInterval is the least time between two TurnProgress events of
	// a turn. Zero is DefaultProgressInterval.
	ProgressInterval time.Duration
	// Agent is the name shown on the agent's messages.
	Agent string
	// CutRetries are the waits before each new prompt of a turn that lost its
	// model connection (the harness stopped with a network or overload
	// failure). The prompt goes to the same session. Nil is DefaultCutRetries
	// and an empty slice retries nothing. When the last retry fails too, the
	// thread says CutOffText and the turn is failed.
	CutRetries []time.Duration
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
	// run is the workflow run that serves the thread. Nil for a Thread that no
	// run made, which has no session and holds nothing.
	run *threadRun
	// author is who the running turn works for, nil between turns, and
	// authors are all of the people whose messages the turn answers.
	author  *Author
	authors []*Author
	// known are the people that this run has answered, by login, with what
	// navi said of them (the Admin flag). A message that someone else wrote on
	// a member's behalf (Notify, a Notice) is answered with the identity the
	// run knows. A run that began after a continue-as-new knows nobody until
	// they write again, and the message is then on behalf of a bare login.
	known map[string]*Author
	// models and credentials are those of the latest turn, which a Notify
	// message carries, since nobody wrote it.
	models      []string
	credentials string
	// holds counts the callers that keep the thread from continuing as new.
	holds int
	// local is what the app keeps with this run (SetLocal).
	local any
}

// ViewOf is a Thread that no workflow run serves, with the author of a turn
// that runs, for an app's tests of its tools and hooks inside a test workflow
// environment. It has no session. Say and Notify publish through the room's
// activity as a thread's do, and a message that Notify queues is in
// state.Queue.
func ViewOf(state *ThreadState, agent string, author *Author) *Thread {
	run := &threadRun{state: state, options: Options{Agent: agent}}
	run.view = &Thread{state: state, run: run, author: author}
	return run.view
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

// Author is who the turn that runs works for: the author of the first message
// that called for it, or the member on whose behalf a Notify message was
// posted. A tool of the session uses it for the person-facing parts of what it
// does (who asked, whose name goes on a pull request, who is answered). It is
// nil between turns.
func (t *Thread) Author() *Author { return t.author }

// Authors are all of the people whose messages the running turn answers,
// the first being Author. Messages that arrive together are answered by one
// turn, so a tool that asks for more than one person's authority asks about
// all of them. Empty between turns.
func (t *Thread) Authors() []*Author { return t.authors }

// Session is the thread's open session, or nil while it has none: before the
// first turn opens it, and after it was closed for idleness. A tool reads it
// at the time of the call, because the thread may open another session.
func (t *Thread) Session() *p7.Session {
	if t.run == nil {
		return nil
	}
	return t.run.session
}

// SetLocal keeps a value of the app with this run of the thread, and Local
// returns it. The app's Tools makes it, and its Report and other hooks of the
// same run read it: the state of the tools, such as the chats they started. A
// run that continues as new, or replays, makes it again, and nothing else
// keeps it.
func (t *Thread) SetLocal(value any) { t.local = value }

// Local is what SetLocal kept, or nil.
func (t *Thread) Local() any { return t.local }

// Say posts a message of the agent in the thread now, in the middle of a turn:
// a question for a person, or a notice that the turn's reply does not carry.
// The reply that the turn ends with is posted as it always was. Call it from a
// tool or a goroutine of the thread's workflow.
func (t *Thread) Say(ctx workflow.Context, parts []*Part) error {
	if len(parts) == 0 {
		return errors.New("say: a message needs a text")
	}
	if t.run == nil {
		return errors.New("say: no run serves this thread")
	}
	id, err := newID(ctx)
	if err != nil {
		return err
	}
	return publish(ctx, &RoomEvent{Room: t.state.Room, Thread: t.state.Id, Event: &naviv1.RoomEvent_MessagePosted{MessagePosted: &RoomMessage{
		Id: id, Room: t.state.Room, Thread: t.state.Id, Time: timestamppb.New(workflow.Now(ctx)),
		Author: &Author{Kind: AuthorAgent, Name: t.run.options.Agent}, Parts: parts,
	}}})
}

// Notify posts a message that the agent did not write and its author is not a
// member, such as the result of work that the thread started, and queues it
// for the agent: the next turn answers it, as it answers a person's message,
// and is on behalf of onBehalfOf, whose models and credentials are those of the
// latest turn. A workflow outside the thread does it with SignalNotify. It returns once the message is in the log and in the queue. Call
// it from a tool or a goroutine of the thread's workflow, and Hold the thread
// while something may still notify it.
func (t *Thread) Notify(ctx workflow.Context, from *Author, parts []*Part, onBehalfOf *Author) error {
	return t.notify(ctx, "", from, parts, onBehalfOf)
}

// notify is Notify with a message ID that the caller chose, or "" for a new
// one. A message with an ID that the thread has taken is not taken again.
func (t *Thread) notify(ctx workflow.Context, id string, from *Author, parts []*Part, onBehalfOf *Author) error {
	if len(parts) == 0 || from == nil {
		return errors.New("notify: a message needs an author and a text")
	}
	if t.run == nil {
		return errors.New("notify: no run serves this thread")
	}
	event := ""
	if id == "" {
		var err error
		if id, err = newID(ctx); err != nil {
			return err
		}
	} else {
		// A signal that arrives twice is one event of the log.
		event = "notify-" + id
	}
	message := &RoomMessage{
		Id: id, Room: t.state.Room, Thread: t.state.Id, Time: timestamppb.New(workflow.Now(ctx)),
		Author: from, Parts: parts,
	}
	if err := publish(ctx, &RoomEvent{Id: event, Room: t.state.Room, Thread: t.state.Id, Event: &naviv1.RoomEvent_MessagePosted{MessagePosted: message}}); err != nil {
		return err
	}
	inbound := &Inbound{Message: message, Models: slices.Clone(t.models), Credentials: t.credentials}
	if onBehalfOf != nil {
		// What the thread knows of the member wins over what the caller says
		// of them, so that a caller that knows only a login does not make an
		// admin a stranger.
		if known := t.known[onBehalfOf.Login]; known != nil {
			onBehalfOf = known
		}
		inbound.OnBehalfOf = onBehalfOf.Login
		t.remember(onBehalfOf)
	}
	t.run.take(inbound)
	return nil
}

// remember keeps what is known of a person, for the messages that are on their
// behalf.
func (t *Thread) remember(who *Author) {
	if who.GetLogin() == "" {
		return
	}
	if t.known == nil {
		t.known = map[string]*Author{}
	}
	t.known[who.Login] = who
}

// Notice is the payload of SignalNotify: a workflow that works for a thread,
// such as a research run, tells it what it found, as a message in the log and
// as a message that calls for the agent's next turn on behalf of a member.
type Notice struct {
	// From is the name the message is shown under, such as "research".
	From string `json:"from"`
	// Text is the message, in Markdown.
	Text string `json:"text"`
	// OnBehalfOf is the login of the member whose request the work was.
	OnBehalfOf string `json:"on_behalf_of,omitempty"`
	// ID makes a repeated signal one message. Empty makes each its own.
	ID string `json:"id,omitempty"`
}

// Hold keeps the thread from continuing as new on a newer worker build until
// the function it returns is called. A thread that waits for something that it
// would lose across a continue-as-new, such as the result of a goroutine, holds
// itself meanwhile. Call it from the thread's workflow, and call the function
// once.
func (t *Thread) Hold() (release func()) {
	t.holds++
	return func() { t.holds-- }
}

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

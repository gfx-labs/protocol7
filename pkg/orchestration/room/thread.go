package room

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/gfx-labs/protocol7/pkg/domain/navi"
	"github.com/gfx-labs/protocol7/pkg/orchestration/upgrade"
	"github.com/gfx-labs/protocol7/pkg/p7"
	"github.com/gfx-labs/protocol7/pkg/support/prompt"
	naviv1 "github.com/gfx-labs/protocol7/pkg/transport/naviapi/navi/v1"
)

const (
	// historyKept is how many exchanges a thread keeps to brief a new
	// conversation, and historyText bounds each message and each reply. The
	// state is a workflow input and a query result, so it stays small.
	historyKept = 8
	historyText = 1200
	// heldKept is how many messages that did not wake the agent a thread
	// keeps for its next turn. The first, the root, is always kept.
	heldKept = 200
)

// turnRetry keeps p7's ten attempts, which carry a turn across a worker
// restart, but reports a harness that cannot start at once: the thread stays
// open and the next message tries again.
var turnRetry = &temporal.RetryPolicy{
	InitialInterval: 2 * time.Second, BackoffCoefficient: 2, MaximumInterval: time.Minute, MaximumAttempts: 10,
	NonRetryableErrorTypes: []string{p7.ErrorHarnessStopped},
}

// DefaultCutRetries are the waits before each new prompt of a turn that lost
// its model connection, as when the PDP that serves the models restarts. The
// first is short, for a blip, and the last two cover a restart that takes a
// minute or two.
var DefaultCutRetries = []time.Duration{30 * time.Second, time.Minute, 2 * time.Minute}

// CutOffText is what the thread says when a turn is cut off and the retries
// did not finish it.
const CutOffText = "The agent was cut off. Try again."

// lostModel reports whether the turn failed because the harness lost its model
// connection or the provider was unavailable. Nothing the person asked is
// wrong, and the same prompt may succeed later.
func lostModel(turn p7.Turn) bool {
	if turn.StopReason != p7.StopFailed || turn.Failure == nil {
		return false
	}
	return turn.Failure.Kind == "network" || turn.Failure.Kind == "overload"
}

// ErrorSessionLost is the type of the error of a turn whose session was lost
// and could not be opened again.
const ErrorSessionLost = "SessionLost"

// threadRun is one run of a thread.
type threadRun struct {
	state   *ThreadState
	options Options
	// cutAware is set when this run's turn took the cut-off handling.
	cutAware bool
	view     *Thread
	// session is the open session, mirrored in state.Session.
	session *p7.Session
	tools   []p7.Tool
	// cancelTurn is set while a turn runs.
	cancelTurn workflow.CancelFunc
	closing    bool
}

// NewThread is the thread workflow with the options. Register registers it
// under ThreadWorkflowName. A replayer registers it the same way.
//
// A thread holds the messages that wait for the agent, one ACP session and the
// last exchanges. A message that comes while a turn runs waits, and the next
// turn answers everything that waits, each message with its author. The
// session stays between turns and is closed after the room's idle limit.
func NewThread(options Options) func(workflow.Context, *ThreadState) error {
	return func(ctx workflow.Context, state *ThreadState) error {
		if state == nil || state.Id == "" || state.Room == "" {
			return errors.New("a thread needs an ID and a room")
		}
		run := &threadRun{state: state, options: options, session: navi.SessionOf(state.Session)}
		run.view = &Thread{state: state, run: run}
		return run.run(ctx)
	}
}

func (t *threadRun) sessions() []string {
	if t.session == nil {
		return nil
	}
	return []string{t.session.ID}
}

func (t *threadRun) syncSession() { t.state.Session = navi.SessionMessage(t.session) }

func (t *threadRun) run(ctx workflow.Context) error {
	state := t.state
	if err := workflow.SetQueryHandler(ctx, QueryThread, func() (*ThreadState, error) { return state, nil }); err != nil {
		return err
	}
	if t.options.Tools != nil {
		t.tools = t.options.Tools(t.view)
	}
	// The session's agent calls these. A call from any other session is
	// refused before it enters history.
	if len(t.tools) > 0 {
		if err := p7.HandleTools(ctx, t.tools, t.sessions); err != nil {
			return err
		}
	}
	if t.options.Permissions != nil {
		if err := p7.HandlePermissions(ctx, t.decide, t.sessions); err != nil {
			return err
		}
	}

	inbound := workflow.GetSignalChannel(ctx, SignalInbound)
	stops := workflow.GetSignalChannel(ctx, SignalStop)
	edits := workflow.GetSignalChannel(ctx, SignalEdit)
	deletes := workflow.GetSignalChannel(ctx, SignalDelete)
	notices := workflow.GetSignalChannel(ctx, SignalNotify)
	reports := workflow.GetSignalChannel(ctx, navi.SignalReport)
	// Signals are taken as they arrive, also while a turn runs, so that the
	// state always shows what waits.
	workflow.Go(ctx, func(ctx workflow.Context) {
		selector := workflow.NewSelector(ctx)
		onReceive(ctx, selector, inbound, t.take)
		onReceive(ctx, selector, stops, t.stop)
		onReceive(ctx, selector, edits, func(request *EditMessageRequest) { t.edit(ctx, request) })
		onReceive(ctx, selector, deletes, t.remove)
		onReceive(ctx, selector, notices, func(notice *Notice) {
			// The post is an activity, so it runs beside the loop and does
			// not hold up the signals behind it.
			t.view.holds++
			workflow.Go(ctx, func(ctx workflow.Context) {
				defer func() { t.view.holds-- }()
				t.notice(ctx, notice)
			})
		})
		onReceive(ctx, selector, reports, func(report *navi.Report) {
			if t.options.Report == nil {
				return
			}
			t.view.holds++
			workflow.Go(ctx, func(ctx workflow.Context) {
				defer func() { t.view.holds-- }()
				t.options.Report(ctx, t.view, report)
			})
		})
		cancelled := false
		selector.AddReceive(ctx.Done(), func(workflow.ReceiveChannel, bool) { cancelled = true })
		for !cancelled {
			selector.Select(ctx)
		}
		t.closing = true
	})

	for !t.closing {
		state.Status = StatusIdle
		timeout := upgradeWake
		if t.session != nil {
			timeout = min(timeout, t.idleRemaining(ctx))
		}
		woken := t.waiting()
		if timeout > 0 && !woken {
			var err error
			if woken, err = workflow.AwaitWithTimeout(ctx, timeout, func() bool { return t.closing || t.waiting() }); err != nil {
				break
			}
		}
		if t.closing {
			break
		}
		if !woken {
			if t.session != nil && t.idleRemaining(ctx) <= 0 {
				t.closeIdle(ctx)
			}
			if upgrade.Due(ctx) && t.view.holds == 0 {
				// No turn runs, so no tool call is expected. One that is still
				// being answered finishes first.
				if err := workflow.Await(ctx, func() bool { return workflow.AllHandlersFinished(ctx) }); err != nil {
					break
				}
				// Take what the server already delivered, so no signal is
				// lost between this run and the next.
				drain(inbound, t.take)
				drain(stops, t.stop)
				drain(edits, func(request *EditMessageRequest) { t.edit(ctx, request) })
				drain(deletes, t.remove)
				drain(notices, func(notice *Notice) { t.notice(ctx, notice) })
				if t.options.Report != nil {
					drain(reports, func(report *navi.Report) { t.options.Report(ctx, t.view, report) })
				}
				// A hook that started while the handlers finished holds the
				// thread, and what it will post would be lost: look again.
				if !t.closing && !t.waiting() && t.view.holds == 0 {
					t.syncSession()
					return upgrade.ContinueAsNew(ctx, ThreadWorkflowName, state)
				}
			}
			continue
		}
		t.answer(ctx)
	}

	state.Status = StatusClosing
	// The thread may be ending because the workflow was cancelled. The
	// session is closed all the same.
	closeCtx, _ := workflow.NewDisconnectedContext(ctx)
	if t.session != nil {
		if err := t.session.Close(closeCtx); err != nil {
			state.Status, state.Error = StatusClosed, Cause(err)
			return err
		}
		t.session = nil
		t.syncSession()
	}
	state.Status = StatusClosed
	return ctx.Err()
}

// take queues a message the room handed over.
func (t *threadRun) take(message *Inbound) {
	if message.GetMessage().GetId() == "" || slices.ContainsFunc(t.state.Queue, func(queued *Inbound) bool {
		return queued.Message.Id == message.Message.Id
	}) {
		return
	}
	t.state.Queue = append(t.state.Queue, message)
	t.trimHeld()
	if limit := message.GetIdleLimit(); limit != nil {
		t.state.IdleLimit = limit
	}
}

// trimHeld keeps the messages that did not wake the agent to the latest
// heldKept and the root, which is the context of a thread it has not joined.
func (t *threadRun) trimHeld() {
	held := 0
	for _, queued := range t.state.Queue {
		if queued.Hold {
			held++
		}
	}
	for ; held > heldKept; held-- {
		drop := slices.IndexFunc(t.state.Queue, func(queued *Inbound) bool {
			return queued.Hold && queued.Message.Id != t.state.Root
		})
		if drop < 0 {
			return
		}
		t.state.Queue = slices.Delete(t.state.Queue, drop, drop+1)
	}
}

// stop ends the running turn. The messages that wait stay, unless the stop
// says to drop them.
func (t *threadRun) stop(request *StopTurnRequest) {
	if request.GetDiscard() {
		t.state.Queue = nil
	}
	if t.cancelTurn != nil {
		t.cancelTurn()
	}
}

// edit replaces the parts of a message that still waits for its turn. One that
// a turn already took stays as it was said to the agent.
func (t *threadRun) edit(ctx workflow.Context, request *EditMessageRequest) {
	for _, queued := range t.state.Queue {
		if queued.Message.Id == request.Message {
			queued.Message.Parts, queued.Message.Edited = request.Parts, timestamppb.New(workflow.Now(ctx))
		}
	}
}

// remove drops a message that still waits for its turn.
func (t *threadRun) remove(request *DeleteMessageRequest) {
	t.state.Queue = slices.DeleteFunc(t.state.Queue, func(queued *Inbound) bool { return queued.Message.Id == request.Message })
}

// calls says that a queued message calls for a turn: it is not quiet and not
// held back.
func calls(queued *Inbound) bool { return !queued.Message.GetQuiet() && !queued.Hold }

// waiting is true when a message that wakes the agent waits.
func (t *threadRun) waiting() bool {
	return slices.ContainsFunc(t.state.Queue, calls)
}

func (t *threadRun) idleLimit() time.Duration {
	if limit := t.state.IdleLimit.AsDuration(); limit > 0 {
		return limit
	}
	return DefaultIdleLimit
}

// idleRemaining is how long the session may stay open with no turn.
func (t *threadRun) idleRemaining(ctx workflow.Context) time.Duration {
	return t.state.LastActive.AsTime().Add(t.idleLimit()).Sub(workflow.Now(ctx))
}

// closeIdle closes the session that no turn has used for the idle limit. Its
// workspace goes with it: the next message opens a session again and briefs
// it with the last exchanges. A session that fails to close stays, and the
// close is tried again after another idle limit.
func (t *threadRun) closeIdle(ctx workflow.Context) {
	t.state.Status = StatusClosing
	if err := t.session.Close(ctx); err != nil {
		workflow.GetLogger(ctx).Warn("close the idle session", "thread", t.state.Id, "session", t.session.ID, "error", err)
		t.state.LastActive = timestamppb.New(workflow.Now(ctx))
		return
	}
	t.session = nil
	t.state.Briefed = false
	t.syncSession()
}

func (t *threadRun) decide(ctx workflow.Context, request p7.PermissionRequest) (p7.PermissionDecision, error) {
	return t.options.Permissions(ctx, t.view, request)
}

// spec is the session's spec: the app's template with the thread's tools and
// permissions, and the identity's models when the template names none.
func (t *threadRun) spec(lead *Inbound) p7.SessionSpec {
	spec := t.options.Session(t.view)
	spec.Tools = t.tools
	spec.Permissions = nil
	if t.options.Permissions != nil {
		spec.Permissions = t.decide
	}
	if len(spec.Models) == 0 {
		spec.Models = slices.Clone(lead.Models)
	}
	return spec
}

// answer runs the turn that answers what waits.
func (t *threadRun) answer(ctx workflow.Context) {
	state := t.state
	queue := state.Queue
	state.Queue = nil
	lead := queue[slices.IndexFunc(queue, calls)]
	who := t.identity(lead)
	t.view.remember(who)
	t.view.author, t.view.models, t.view.credentials = who, slices.Clone(lead.Models), lead.Credentials
	t.view.authors = nil
	for _, queued := range queue {
		if !calls(queued) {
			continue
		}
		if asked := t.identity(queued); !slices.ContainsFunc(t.view.authors, func(known *Author) bool {
			return known.GetLogin() == asked.GetLogin() && known.GetName() == asked.GetName() && known.GetKind() == asked.GetKind()
		}) {
			t.view.authors = append(t.view.authors, asked)
		}
	}
	defer func() { t.view.author, t.view.authors = nil, nil }()
	state.Turns++
	turnID := fmt.Sprintf("%s-%d", state.Id, state.Turns)
	state.CurrentTurn, state.Credentials, state.Status = turnID, lead.Credentials, StatusRunning
	state.Error = ""

	turnCtx, cancel := workflow.WithCancel(ctx)
	t.cancelTurn = cancel
	var messages []*RoomMessage
	var ids []string
	for _, queued := range queue {
		message := queued.Message
		if queued.Hold {
			// Nobody asked the agent this: the turn shows it as context, as
			// it does a quiet message. The log keeps it as it was.
			message = proto.Clone(message).(*RoomMessage)
			message.Quiet = true
		}
		messages = append(messages, message)
		ids = append(ids, queued.Message.Id)
	}
	reporting := turnVersion(ctx, "thread-activity", turnID)
	if reporting {
		t.report(ctx, &ThreadActivity{Thread: state.Id, State: AgentWorking})
	}
	_ = publish(ctx, &RoomEvent{Room: state.Room, Thread: state.Id, Event: &naviv1.RoomEvent_TurnStarted{TurnStarted: &naviv1.TurnStarted{
		Turn: turnID, Messages: ids, OnBehalfOf: lead.OnBehalfOf, Models: lead.Models,
	}}})

	turn, err := t.runTurn(turnCtx, ctx, turnID, lead, messages)
	t.cancelTurn = nil
	cancel()

	ended := &naviv1.TurnEnded{Turn: turnID, StopReason: turn.StopReason}
	// A turn that was cut off has no answer: what the agent wrote before the
	// cut is the middle of its work, so it is not posted as the reply, and
	// the thread says what happened.
	cut := err == nil && t.cutAware && (lostModel(turn) || turn.StopReason == p7.StopInterrupted)
	switch {
	case cut:
		ended.Error = CutOffText
	case err == nil && turn.StopReason == p7.StopFailed:
		ended.Error = failedTurnError(turn)
	case err == nil && turn.StopReason == p7.StopInterrupted:
		ended.Error = "the session's processes stopped during the turn"
		if turn.Failure != nil && turn.Failure.Message != "" {
			ended.Error = turn.Failure.Message
		}
	case err != nil && temporal.IsCanceledError(err):
		// The stop came before the turn started: nothing was sent.
		ended.StopReason = p7.StopCancelled
	case err != nil:
		ended.StopReason, ended.Error = p7.StopFailed, Cause(err)
	}
	state.Error = ended.Error
	var replied *RoomMessage
	answer := turn.Answer()
	failed := t.cutAware && err == nil && turn.StopReason == p7.StopFailed
	if cut {
		answer = CutOffText
	} else if failed {
		answer = ""
	}
	if answer != "" && err == nil {
		if replyID, err := newID(ctx); err == nil {
			reply := &RoomMessage{
				Id: replyID, Room: state.Room, Thread: state.Id, Time: timestamppb.New(workflow.Now(ctx)),
				Author: &Author{Kind: AuthorAgent, Name: t.options.Agent}, Parts: Text(answer),
			}
			if publish(ctx, &RoomEvent{Room: state.Room, Thread: state.Id, Event: &naviv1.RoomEvent_MessagePosted{MessagePosted: reply}}) == nil {
				ended.Reply, replied = replyID, reply
			}
		}
	}
	_ = publish(ctx, &RoomEvent{Room: state.Room, Thread: state.Id, Event: &naviv1.RoomEvent_TurnEnded{TurnEnded: ended}})

	if err == nil {
		// The conversation has the exchange now, and a fork's transcript
		// is part of it.
		state.Briefed = true
		state.Transcript = nil
		if turn.StopReason != p7.StopCancelled && turn.StopReason != p7.StopInterrupted && !cut && !failed {
			t.keepExchange(messages, answer)
		}
	}
	state.CurrentTurn, state.Credentials = "", ""
	state.LastActive = timestamppb.New(workflow.Now(ctx))
	t.syncSession()
	// The thread is done with the turn before the room hears of it.
	if reporting {
		done := &ThreadActivity{Thread: state.Id, State: AgentIdle}
		if ended.Error != "" {
			done.State = AgentFailed
		}
		if replied != nil {
			done.Reply, done.ReplyTime = replied.Id, replied.Time
		}
		t.report(ctx, done)
	}
}

// report tells the thread's room what the agent does. The room may be gone, or
// slow to take it, and the thread goes on either way.
func (t *threadRun) report(ctx workflow.Context, activity *ThreadActivity) {
	err := workflow.SignalExternalWorkflow(ctx, RoomWorkflowID(t.state.Room), "", SignalThread, activity).Get(ctx, nil)
	if err != nil {
		workflow.GetLogger(ctx).Warn("report to the room", "thread", t.state.Id, "error", err)
	}
}

// runTurn opens the session if there is none and prompts it. A turn that is
// cut off from its model is prompted again in the same session, after a wait.
func (t *threadRun) runTurn(turnCtx, ctx workflow.Context, turnID string, lead *Inbound, messages []*RoomMessage) (p7.Turn, error) {
	state := t.state
	t.cutAware = false
	if t.session == nil {
		state.Status = StatusOpening
		session, err := p7.OpenSession(turnCtx, t.spec(lead))
		state.Status = StatusRunning
		if err != nil {
			return p7.Turn{}, err
		}
		t.session = session
		t.syncSession()
	}
	defer t.followProgress(ctx, turnID, turnID)()
	turn, request, err := t.promptOnce(turnCtx, ctx, turnID, lead, messages)
	// A thread that ran this turn before the change ended it as it came, and
	// replays so.
	t.cutAware = turnVersion(ctx, "turn-cut-off", turnID)
	if !t.cutAware {
		return turn, err
	}
	waits := t.options.CutRetries
	if waits == nil {
		waits = DefaultCutRetries
	}
	for retry := 1; err == nil && lostModel(turn) && retry <= len(waits); retry++ {
		workflow.GetLogger(ctx).Warn("the turn was cut off from its model: prompting again", "thread", state.Id, "turn", turnID, "retry", retry, "after", waits[retry-1], "failure", failedTurnError(turn))
		if sleepErr := workflow.Sleep(turnCtx, waits[retry-1]); sleepErr != nil {
			// A stop came while the turn waited. Nothing is running.
			return p7.Turn{}, sleepErr
		}
		request.TurnID = fmt.Sprintf("%s-retry-%d", turnID, retry)
		stop := t.followProgress(ctx, request.TurnID, turnID)
		turn, err = p7.PromptText(turnCtx, t.session, request)
		stop()
	}
	return turn, err
}

// promptOnce sends the turn's prompt and returns what came back with the
// request it was sent as. A session that is found lost is opened again and the
// turn runs in a new conversation.
func (t *threadRun) promptOnce(turnCtx, ctx workflow.Context, turnID string, lead *Inbound, messages []*RoomMessage) (p7.Turn, p7.TextPrompt, error) {
	state := t.state
	request, err := t.prompt(ctx, turnID, lead, messages, "")
	if err != nil {
		return p7.Turn{}, request, err
	}
	turn, err := p7.PromptText(turnCtx, t.session, request)
	if err == nil || !p7.IsSessionNotFound(err) || ctx.Err() != nil || turnCtx.Err() != nil {
		return turn, request, err
	}

	// The session has no record on its machine (its volume was replaced and
	// no snapshot restored it). Opening it again from the app's template
	// starts a new conversation in the same session, which is briefed with
	// what the thread kept.
	logger := workflow.GetLogger(ctx)
	logger.Warn("the session was lost: opening it again with a new conversation", "thread", state.Id, "session", t.session.ID, "exchanges", len(state.History))
	state.Status = StatusOpening
	err = t.session.Reopen(turnCtx, t.spec(lead))
	state.Status = StatusRunning
	if err != nil {
		logger.Error("the lost session could not be opened again", "thread", state.Id, "session", t.session.ID, "error", err)
		return turn, request, temporal.NewNonRetryableApplicationError("the session was lost and could not be opened again: "+Cause(err), ErrorSessionLost, err)
	}
	t.syncSession()
	state.Recoveries++
	state.Briefed = false
	request, err = t.prompt(ctx, turnID, lead, messages, BriefLost)
	if err != nil {
		return p7.Turn{}, request, err
	}
	turn, err = p7.PromptText(turnCtx, t.session, request)
	return turn, request, err
}

// identity is who a turn that starts with lead works for: the message's
// author, except for a message that someone else said on a member's behalf: the
// copy that roots a fork, and a Notify message.
func (t *threadRun) identity(lead *Inbound) *Author {
	author := lead.Message.GetAuthor()
	if lead.OnBehalfOf != "" && author.GetLogin() != lead.OnBehalfOf {
		if who := t.view.known[lead.OnBehalfOf]; who != nil {
			return who
		}
		return &Author{Kind: AuthorHuman, Login: lead.OnBehalfOf}
	}
	return author
}

// notice posts what a workflow sent with SignalNotify.
func (t *threadRun) notice(ctx workflow.Context, notice *Notice) {
	if strings.TrimSpace(notice.Text) == "" {
		return
	}
	name := notice.From
	if name == "" {
		name = t.options.Agent
	}
	message := &Author{Kind: AuthorAgent, Name: name}
	var on *Author
	if notice.OnBehalfOf != "" {
		on = t.view.known[notice.OnBehalfOf]
		if on == nil {
			on = &Author{Kind: AuthorHuman, Login: notice.OnBehalfOf}
		}
	}
	if err := t.view.notify(ctx, notice.ID, message, Text(notice.Text), on); err != nil {
		workflow.GetLogger(ctx).Warn("post a notice", "thread", t.state.Id, "from", name, "error", err)
	}
}

// prompt asks the app for the turn's text. lost is BriefLost when the turn
// runs again in a conversation that replaced a lost one.
func (t *threadRun) prompt(ctx workflow.Context, turnID string, lead *Inbound, messages []*RoomMessage, reason BriefReason) (p7.TextPrompt, error) {
	state := t.state
	turn := &Turn{
		Room: state.Room, Thread: state.Id, Messages: messages, Identity: t.identity(lead),
		Models: slices.Clone(lead.Models), Credentials: lead.Credentials, NewConversation: !state.Briefed,
	}
	if turn.NewConversation {
		switch {
		case len(state.Transcript) > 0:
			turn.Brief = &Briefing{Reason: BriefFork, Transcript: slices.Clone(state.Transcript), ForkedFrom: state.ForkedFrom}
		case len(state.History) > 0:
			if reason == "" {
				reason = BriefIdle
			}
			turn.Brief = &Briefing{Reason: reason, History: slices.Clone(state.History)}
		}
	}
	made, err := t.options.Prompt(ctx, turn)
	if err != nil {
		return p7.TextPrompt{}, err
	}
	if strings.TrimSpace(made.Text) == "" {
		return p7.TextPrompt{}, temporal.NewNonRetryableApplicationError("the app's prompt for the turn has no text", "EmptyPrompt", nil)
	}
	return p7.TextPrompt{Text: made.Text, Context: made.Context, TurnID: turnID, Models: slices.Clone(lead.Models), Retry: turnRetry}, nil
}

// keepExchange adds one exchange to the thread's history, which holds the
// last historyKept of them, each cut short.
func (t *threadRun) keepExchange(messages []*RoomMessage, reply string) {
	var asked []string
	for _, message := range messages {
		asked = append(asked, message.GetAuthor().GetName()+": "+Plain(message))
	}
	t.state.History = append(t.state.History, &Exchange{
		Message: prompt.Truncate(strings.Join(asked, "\n"), historyText),
		Text:    prompt.Truncate(reply, historyText),
	})
	if extra := len(t.state.History) - historyKept; extra > 0 {
		t.state.History = t.state.History[extra:]
	}
}

// failedTurnError says why a turn the agent ended with an error failed.
func failedTurnError(turn p7.Turn) string {
	if turn.Failure == nil || turn.Failure.Message == "" {
		return "the agent's turn failed"
	}
	failure := turn.Failure
	var details []string
	for _, detail := range []string{failure.Kind, failure.Account, failure.Model} {
		if detail != "" {
			details = append(details, detail)
		}
	}
	if len(details) == 0 {
		return failure.Message
	}
	return failure.Message + " (" + strings.Join(details, ", ") + ")"
}

// Cause is what a person is told about a failed step: the message of the
// error the activity returned, without Temporal's description of the activity.
func Cause(err error) string {
	if application, ok := errors.AsType[*temporal.ApplicationError](err); ok {
		return application.Message()
	}
	return err.Error()
}

// drain reads every buffered value from ch into a fresh variable and passes
// each to fn.
func drain[T any](ch workflow.ReceiveChannel, fn func(T)) {
	for {
		var value T
		if !ch.ReceiveAsync(&value) {
			return
		}
		fn(value)
	}
}

// onReceive adds a typed receive handler to selector, decoding each value into
// a fresh variable.
func onReceive[T any](ctx workflow.Context, selector workflow.Selector, ch workflow.ReceiveChannel, fn func(T)) {
	selector.AddReceive(ch, func(channel workflow.ReceiveChannel, _ bool) {
		var value T
		channel.Receive(ctx, &value)
		fn(value)
	})
}

// turnVersion is true when the turn runs the change: a thread checks a change
// at every turn, so it asks with the turn's ID (see upgrade.Takes).
func turnVersion(ctx workflow.Context, change, turnID string) bool {
	return upgrade.Takes(ctx, change, turnID)
}

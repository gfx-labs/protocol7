package room

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/gfx-labs/protocol7/pkg/orchestration/upgrade"
	"github.com/gfx-labs/protocol7/pkg/support/ids"
	"github.com/gfx-labs/protocol7/pkg/support/prompt"
	naviv1 "github.com/gfx-labs/protocol7/pkg/transport/naviapi/navi/v1"
)

const (
	// upgradeWake is how long a room waits before it looks at whether a newer
	// worker build is the target. A room that nobody writes to would
	// otherwise keep its build from draining.
	upgradeWake = time.Hour
	// receiptsKept is how many post and fork results the room keeps to answer
	// a retry. A client retries within seconds, so the latest few suffice.
	receiptsKept = 256
	// titleLength bounds the title of a thread in the room's index.
	titleLength = 80
)

// publishOptions are those of the activity that adds an event to the log. It
// is idempotent, so it retries for as long as the log is unreachable.
var publishOptions = workflow.ActivityOptions{
	StartToCloseTimeout: time.Minute,
	RetryPolicy:         &temporal.RetryPolicy{InitialInterval: time.Second, BackoffCoefficient: 2, MaximumInterval: 30 * time.Second},
}

// publish adds an event to the room's log. The event's ID, which is the
// publish message ID, is made here and recorded in history, so every attempt
// of the activity publishes the same ID.
func publish(ctx workflow.Context, event *RoomEvent) error {
	event = proto.Clone(event).(*RoomEvent)
	if event.Id == "" {
		if err := workflow.SideEffect(ctx, func(workflow.Context) any { return ids.New() }).Get(&event.Id); err != nil {
			return err
		}
	}
	if event.Time == nil {
		event.Time = timestamppb.New(workflow.Now(ctx))
	}
	return workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, publishOptions), ActivityPublish, event).Get(ctx, nil)
}

func newID(ctx workflow.Context) (string, error) {
	var id string
	err := workflow.SideEffect(ctx, func(workflow.Context) any { return ids.New() }).Get(&id)
	return id, err
}

// roomRun is one run of a room.
type roomRun struct {
	state *RoomState
	// mutex serializes the updates that change the room, so that two posts
	// with one client ID cannot both run and the log keeps the order in
	// which the room took them.
	mutex workflow.Mutex
}

// Room is the workflow of one room. Its ID is RoomWorkflowID(room). It takes
// the updates post, fork, update-room and stop, and answers the query
// QueryRoom. It holds the room's members, bindings and thread index, and
// starts a Thread child for each thread. It keeps no message: the log does.
func Room(ctx workflow.Context, state *RoomState) error {
	if state == nil || state.Id == "" {
		return errors.New("a room needs an ID")
	}
	if !slices.ContainsFunc(state.Members, func(member *Member) bool { return member.Role == RoleOwner }) {
		return temporal.NewNonRetryableApplicationError("a room needs an owner", "NoOwner", nil)
	}
	run := &roomRun{state: state, mutex: workflow.NewMutex(ctx)}
	if err := workflow.SetQueryHandler(ctx, QueryRoom, func() (*RoomState, error) { return run.state, nil }); err != nil {
		return err
	}
	if err := workflow.SetUpdateHandlerWithOptions(ctx, UpdatePost, run.post, workflow.UpdateHandlerOptions{
		Validator: run.validatePost,
	}); err != nil {
		return err
	}
	if err := workflow.SetUpdateHandlerWithOptions(ctx, UpdateFork, run.fork, workflow.UpdateHandlerOptions{
		Validator: run.validateFork,
	}); err != nil {
		return err
	}
	if err := workflow.SetUpdateHandlerWithOptions(ctx, UpdateEdit, run.edit, workflow.UpdateHandlerOptions{
		Validator: run.validateEdit,
	}); err != nil {
		return err
	}
	if err := workflow.SetUpdateHandlerWithOptions(ctx, UpdateDelete, run.remove, workflow.UpdateHandlerOptions{
		Validator: run.validateDelete,
	}); err != nil {
		return err
	}
	if err := workflow.SetUpdateHandlerWithOptions(ctx, UpdateRoom, run.update, workflow.UpdateHandlerOptions{
		Validator: run.validateUpdate,
	}); err != nil {
		return err
	}
	if err := workflow.SetUpdateHandlerWithOptions(ctx, UpdateStop, run.stop, workflow.UpdateHandlerOptions{
		Validator: run.validateStop,
	}); err != nil {
		return err
	}

	if state.Created == nil {
		// A new room: its founding settings are the first event of its log.
		state.Created = timestamppb.New(workflow.Now(ctx))
		if err := run.publishChange(ctx); err != nil {
			return err
		}
	}
	for {
		// Due is read after each workflow task, so a busy room continues as
		// new when the server suggests it, and a quiet one looks every hour.
		if _, err := workflow.AwaitWithTimeout(ctx, upgradeWake, func() bool { return upgrade.Due(ctx) }); err != nil {
			return err
		}
		if !upgrade.Due(ctx) {
			continue
		}
		if err := workflow.Await(ctx, func() bool { return workflow.AllHandlersFinished(ctx) }); err != nil {
			return err
		}
		return upgrade.ContinueAsNew(ctx, RoomWorkflowName, run.state)
	}
}

// rank orders the roles.
func rank(role Role) int {
	switch role {
	case RoleOwner:
		return 3
	case RoleMember:
		return 2
	case RoleViewer:
		return 1
	}
	return 0
}

// identity is who a request acts as, resolved against the room.
type identity struct {
	author *Author
	// models and credentials are the member's, or the room's.
	models      []string
	credentials string
	onBehalf    string
}

// resolve finds the member a request's author is, or admits it as an admin
// or a guest, and checks that it may do what needs the minimum role.
func resolve(state *RoomState, by *Author, minimum Role) (*identity, error) {
	if by == nil {
		return nil, errors.New("the request names no author")
	}
	if by.Kind == AuthorAgent {
		return nil, errors.New("the agent writes through its thread, not through a request")
	}
	var member *Member
	switch {
	case by.Login != "":
		member = findMember(state, func(m *Member) bool { return m.Login == by.Login })
	case by.Platform != "" && by.Account != "":
		member = findMember(state, func(m *Member) bool { return m.Accounts[by.Platform] == by.Account })
	default:
		return nil, errors.New("the author names no login and no platform account")
	}
	found := &identity{models: slices.Clone(state.GetSettings().GetModels()), credentials: state.GetSettings().GetCredentials()}
	switch {
	case member != nil:
		if !by.Admin && rank(member.Role) < rank(minimum) {
			return nil, fmt.Errorf("%s is a %s of the room and may not do this", member.Login, member.Role)
		}
		found.author = &Author{Kind: AuthorHuman, Login: member.Login, Name: first(member.Name, by.Name), Platform: by.Platform, Account: by.Account}
		if len(member.Models) > 0 {
			found.models = slices.Clone(member.Models)
		}
		if member.Credentials != "" {
			found.credentials = member.Credentials
		}
		found.onBehalf = member.Login
	case by.Admin && by.Login != "":
		found.author = &Author{Kind: AuthorHuman, Login: by.Login, Name: by.Name}
		found.onBehalf = by.Login
	case by.Admin:
		return nil, errors.New("an admin must name their login")
	case state.GetSettings().GetAllowGuests() && by.Platform != "" && rank(minimum) <= rank(RoleMember):
		found.author = &Author{Kind: AuthorGuest, Name: by.Name, Platform: by.Platform, Account: by.Account}
	default:
		return nil, fmt.Errorf("%s is not a member of the room", first(by.Login, by.Platform+":"+by.Account))
	}
	return found, nil
}

func findMember(state *RoomState, match func(*Member) bool) *Member {
	for _, member := range state.Members {
		if match(member) {
			return member
		}
	}
	return nil
}

func first(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return ""
}

func (r *roomRun) thread(id string) *ThreadRef {
	for _, thread := range r.state.Threads {
		if thread.Id == id {
			return thread
		}
	}
	return nil
}

func (r *roomRun) receipt(clientID string) *Receipt {
	for _, receipt := range r.state.Recent {
		if receipt.ClientId == clientID {
			return receipt
		}
	}
	return nil
}

func (r *roomRun) remember(receipt *Receipt) {
	r.state.Recent = append(r.state.Recent, receipt)
	if extra := len(r.state.Recent) - receiptsKept; extra > 0 {
		r.state.Recent = r.state.Recent[extra:]
	}
}

func (r *roomRun) validatePost(_ workflow.Context, request *PostMessageRequest) error {
	if request.GetClientId() == "" {
		return errors.New("a post needs a client_id")
	}
	if len(request.GetParts()) == 0 {
		return errors.New("a post needs a message")
	}
	if thread := request.GetThread(); thread != "" && r.thread(thread) == nil {
		return fmt.Errorf("the room has no thread %s", thread)
	}
	_, err := resolve(r.state, request.GetAuthor(), RoleMember)
	return err
}

// post adds a message to the room's log and hands it to its thread. A message
// with no thread opens one.
func (r *roomRun) post(ctx workflow.Context, request *PostMessageRequest) (*PostMessageResponse, error) {
	if err := r.mutex.Lock(ctx); err != nil {
		return nil, err
	}
	defer r.mutex.Unlock()
	if receipt := r.receipt(request.ClientId); receipt != nil {
		return &PostMessageResponse{Thread: receipt.Thread, Message: receipt.Message}, nil
	}
	who, err := resolve(r.state, request.Author, RoleMember)
	if err != nil {
		return nil, err
	}
	messageID, err := newID(ctx)
	if err != nil {
		return nil, err
	}
	message := &RoomMessage{
		Id: messageID, Room: r.state.Id, Thread: request.Thread, Author: who.author,
		Parts: request.Parts, Quiet: request.Quiet, Time: timestamppb.New(workflow.Now(ctx)),
	}
	if request.External != nil {
		message.External = []*naviv1.ExternalRef{request.External}
	}
	inbound := r.inbound(message, who)
	if request.Thread != "" {
		if err := publish(ctx, &RoomEvent{Room: r.state.Id, Thread: request.Thread, Event: &naviv1.RoomEvent_MessagePosted{MessagePosted: message}}); err != nil {
			return nil, err
		}
		if err := workflow.SignalExternalWorkflow(ctx, ThreadWorkflowID(r.state.Id, request.Thread), "", SignalInbound, inbound).Get(ctx, nil); err != nil {
			return nil, fmt.Errorf("hand the message to thread %s: %w", request.Thread, err)
		}
		r.remember(&Receipt{ClientId: request.ClientId, Thread: request.Thread, Message: messageID})
		return &PostMessageResponse{Thread: request.Thread, Message: messageID}, nil
	}

	threadID, err := newID(ctx)
	if err != nil {
		return nil, err
	}
	message.Thread = threadID
	if err := r.openThread(ctx, &ThreadRef{Id: threadID, Root: messageID}, []*RoomMessage{message}, []*Inbound{inbound}, nil); err != nil {
		return nil, err
	}
	r.remember(&Receipt{ClientId: request.ClientId, Thread: threadID, Message: messageID})
	return &PostMessageResponse{Thread: threadID, Message: messageID}, nil
}

// inbound is a message as its thread takes it.
func (r *roomRun) inbound(message *RoomMessage, who *identity) *Inbound {
	return &Inbound{
		Message: message, Models: who.models, Credentials: who.credentials,
		IdleLimit: r.state.GetSettings().GetIdleLimit(), OnBehalfOf: who.onBehalf,
	}
}

// openThread adds a thread to the index and the log, with the messages that
// are in it already, and starts its workflow with the inbound messages
// queued. The events come first, so that nothing the thread publishes can
// reach the log before the message it answers.
func (r *roomRun) openThread(ctx workflow.Context, ref *ThreadRef, messages []*RoomMessage, queue []*Inbound, transcript []*RoomMessage) error {
	ref.Created = timestamppb.New(workflow.Now(ctx))
	if len(messages) > 0 {
		ref.Title = prompt.Truncate(strings.Join(strings.Fields(Plain(messages[0])), " "), titleLength)
		ref.Author = first(messages[0].GetAuthor().GetLogin(), messages[0].GetAuthor().GetName())
		for _, external := range messages[0].GetExternal() {
			ref.External = append(ref.External, proto.Clone(external).(*naviv1.ExternalRef))
		}
	}
	if err := publish(ctx, &RoomEvent{Room: r.state.Id, Thread: ref.Id, Event: &naviv1.RoomEvent_ThreadOpened{ThreadOpened: &naviv1.ThreadOpened{Root: ref.Root, ForkedFrom: ref.ForkedFrom}}}); err != nil {
		return err
	}
	for _, message := range messages {
		if err := publish(ctx, &RoomEvent{Room: r.state.Id, Thread: ref.Id, Event: &naviv1.RoomEvent_MessagePosted{MessagePosted: message}}); err != nil {
			return err
		}
	}
	child := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
		WorkflowID: ThreadWorkflowID(r.state.Id, ref.Id),
		// A thread outlives the run of its room.
		ParentClosePolicy: enumspb.PARENT_CLOSE_POLICY_ABANDON,
	})
	start := workflow.ExecuteChildWorkflow(child, ThreadWorkflowName, &ThreadState{
		Room: r.state.Id, Project: r.state.Project, Id: ref.Id, Root: ref.Root, ForkedFrom: ref.ForkedFrom,
		Queue: queue, Transcript: transcript, Status: StatusIdle,
		LastActive: timestamppb.New(workflow.Now(ctx)),
	})
	if err := start.GetChildWorkflowExecution().Get(ctx, nil); err != nil {
		return fmt.Errorf("start thread %s: %w", ref.Id, err)
	}
	r.state.Threads = append(r.state.Threads, ref)
	return nil
}

func (r *roomRun) validateFork(_ workflow.Context, request *ForkThreadRequest) error {
	if request.GetClientId() == "" {
		return errors.New("a fork needs a client_id")
	}
	if request.GetMessage() == "" {
		return errors.New("a fork needs the message to fork from")
	}
	if r.thread(request.GetThread()) == nil {
		return fmt.Errorf("the room has no thread %s", request.GetThread())
	}
	_, err := resolve(r.state, request.GetAuthor(), RoleMember)
	return err
}

// fork opens a thread from a message of another. The new thread's root is a
// copy of the message. Its conversation is briefed with what the source
// thread said before it.
func (r *roomRun) fork(ctx workflow.Context, request *ForkThreadRequest) (*ForkThreadResponse, error) {
	if err := r.mutex.Lock(ctx); err != nil {
		return nil, err
	}
	defer r.mutex.Unlock()
	if receipt := r.receipt(request.ClientId); receipt != nil {
		return &ForkThreadResponse{Thread: receipt.Thread, Message: receipt.Message}, nil
	}
	who, err := resolve(r.state, request.Author, RoleMember)
	if err != nil {
		return nil, err
	}
	var source Transcript
	options := workflow.ActivityOptions{
		StartToCloseTimeout: 2 * time.Minute,
		RetryPolicy:         &temporal.RetryPolicy{InitialInterval: time.Second, BackoffCoefficient: 2, MaximumInterval: 30 * time.Second, MaximumAttempts: 5},
	}
	if err := workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, options), ActivityTranscript,
		TranscriptRequest{Room: r.state.Id, Thread: request.Thread, Message: request.Message}).Get(ctx, &source); err != nil {
		return nil, fmt.Errorf("read thread %s up to message %s: %w", request.Thread, request.Message, err)
	}
	threadID, err := newID(ctx)
	if err != nil {
		return nil, err
	}
	rootID, err := newID(ctx)
	if err != nil {
		return nil, err
	}
	now := timestamppb.New(workflow.Now(ctx))
	// The root is the source message again, said in the new thread. What a
	// person said is asked again, with the identity of whoever forks. What the
	// agent said is context for the conversation.
	root := proto.Clone(source.Message).(*RoomMessage)
	root.Id, root.Thread, root.Time, root.External, root.Quiet = rootID, threadID, now, nil, false
	messages := []*RoomMessage{root}
	var queue []*Inbound
	transcript := source.Before
	if root.GetAuthor().GetKind() == AuthorAgent {
		transcript = append(transcript, root)
	} else {
		queue = append(queue, r.inbound(root, who))
	}
	if len(request.Parts) > 0 {
		followID, err := newID(ctx)
		if err != nil {
			return nil, err
		}
		follow := &RoomMessage{Id: followID, Room: r.state.Id, Thread: threadID, Author: who.author, Parts: request.Parts, Time: now}
		messages = append(messages, follow)
		queue = append(queue, r.inbound(follow, who))
	}
	ref := &ThreadRef{Id: threadID, Root: rootID, ForkedFrom: &ThreadOrigin{Thread: request.Thread, Message: request.Message}}
	if err := r.openThread(ctx, ref, messages, queue, transcript); err != nil {
		return nil, err
	}
	r.remember(&Receipt{ClientId: request.ClientId, Thread: threadID, Message: rootID})
	return &ForkThreadResponse{Thread: threadID, Message: rootID}, nil
}

func (r *roomRun) validateStop(_ workflow.Context, request *StopTurnRequest) error {
	if r.thread(request.GetThread()) == nil {
		return fmt.Errorf("the room has no thread %s", request.GetThread())
	}
	_, err := resolve(r.state, request.GetBy(), RoleMember)
	return err
}

// stop asks a thread to end the turn it runs.
func (r *roomRun) stop(ctx workflow.Context, request *StopTurnRequest) error {
	return workflow.SignalExternalWorkflow(ctx, ThreadWorkflowID(r.state.Id, request.Thread), "", SignalStop, request).Get(ctx, nil)
}

func (r *roomRun) validateUpdate(_ workflow.Context, request *UpdateRoomRequest) error {
	if _, err := resolve(r.state, request.GetBy(), RoleOwner); err != nil {
		return err
	}
	for _, member := range request.UpsertMembers {
		if member.GetLogin() == "" {
			return errors.New("a member needs a login")
		}
		if rank(member.GetRole()) == 0 {
			return fmt.Errorf("member %s has no role", member.GetLogin())
		}
	}
	for _, binding := range request.AddBindings {
		if binding.GetPlatform() == "" || binding.GetChannel() == "" {
			return errors.New("a binding needs a platform and a channel")
		}
	}
	_, err := changed(r.state, request)
	return err
}

// changed is the room after the request, or an error if that leaves it
// without an owner.
func changed(state *RoomState, request *UpdateRoomRequest) (*RoomState, error) {
	next := proto.Clone(state).(*RoomState)
	if request.Name != "" {
		next.Name = request.Name
	}
	if request.Settings != nil {
		next.Settings = request.Settings
	}
	next.Members = slices.DeleteFunc(next.Members, func(member *Member) bool { return slices.Contains(request.RemoveMembers, member.Login) })
	for _, member := range request.UpsertMembers {
		if index := slices.IndexFunc(next.Members, func(existing *Member) bool { return existing.Login == member.Login }); index >= 0 {
			next.Members[index] = member
		} else {
			next.Members = append(next.Members, member)
		}
	}
	next.Bindings = slices.DeleteFunc(next.Bindings, func(binding *Binding) bool {
		return slices.ContainsFunc(request.RemoveBindings, func(removed *Binding) bool {
			return removed.Platform == binding.Platform && removed.Channel == binding.Channel
		})
	})
	for _, binding := range request.AddBindings {
		if !slices.ContainsFunc(next.Bindings, func(existing *Binding) bool {
			return existing.Platform == binding.Platform && existing.Channel == binding.Channel
		}) {
			next.Bindings = append(next.Bindings, binding)
		}
	}
	if !slices.ContainsFunc(next.Members, func(member *Member) bool { return member.Role == RoleOwner }) {
		return nil, errors.New("a room keeps at least one owner")
	}
	return next, nil
}

// update changes the room's settings, members and bindings. A thread gets
// them with its next message.
func (r *roomRun) update(ctx workflow.Context, request *UpdateRoomRequest) (*RoomState, error) {
	if err := r.mutex.Lock(ctx); err != nil {
		return nil, err
	}
	defer r.mutex.Unlock()
	next, err := changed(r.state, request)
	if err != nil {
		return nil, err
	}
	next.Threads, next.Recent, next.Created = r.state.Threads, r.state.Recent, r.state.Created
	r.state = next
	if err := r.publishChange(ctx); err != nil {
		return nil, err
	}
	return r.state, nil
}

func (r *roomRun) publishChange(ctx workflow.Context) error {
	return publish(ctx, &RoomEvent{Room: r.state.Id, Event: &naviv1.RoomEvent_RoomChanged{RoomChanged: &naviv1.RoomChanged{
		Name: r.state.Name, Settings: r.state.Settings, Members: r.state.Members, Bindings: r.state.Bindings,
	}}})
}

func (r *roomRun) validateEdit(_ workflow.Context, request *EditMessageRequest) error {
	if request.GetMessage() == "" || len(request.GetParts()) == 0 {
		return errors.New("an edit needs a message and its new parts")
	}
	if r.thread(request.GetThread()) == nil {
		return fmt.Errorf("the room has no thread %s", request.GetThread())
	}
	_, err := resolve(r.state, request.GetAuthor(), RoleMember)
	return err
}

func (r *roomRun) validateDelete(_ workflow.Context, request *DeleteMessageRequest) error {
	if request.GetMessage() == "" {
		return errors.New("a delete needs a message")
	}
	if r.thread(request.GetThread()) == nil {
		return fmt.Errorf("the room has no thread %s", request.GetThread())
	}
	_, err := resolve(r.state, request.GetAuthor(), RoleMember)
	return err
}

// messageOf reads a message of a thread as the log has it now.
func (r *roomRun) messageOf(ctx workflow.Context, thread, message string) (*RoomMessage, error) {
	options := workflow.ActivityOptions{
		StartToCloseTimeout: 2 * time.Minute,
		RetryPolicy:         &temporal.RetryPolicy{InitialInterval: time.Second, BackoffCoefficient: 2, MaximumInterval: 30 * time.Second, MaximumAttempts: 5},
	}
	var found *RoomMessage
	err := workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, options), ActivityMessage,
		MessageRequest{Room: r.state.Id, Thread: thread, Message: message}).Get(ctx, &found)
	return found, err
}

// writtenBy says whether who wrote message.
func writtenBy(message *RoomMessage, who *Author) bool {
	author := message.GetAuthor()
	switch {
	case author.GetKind() != who.Kind:
		return false
	case author.GetLogin() != "" || who.Login != "":
		return author.GetLogin() == who.Login
	default:
		return author.GetPlatform() == who.Platform && author.GetAccount() == who.Account
	}
}

// edit replaces the parts of a message its author wrote.
func (r *roomRun) edit(ctx workflow.Context, request *EditMessageRequest) error {
	if err := r.mutex.Lock(ctx); err != nil {
		return err
	}
	defer r.mutex.Unlock()
	who, err := resolve(r.state, request.Author, RoleMember)
	if err != nil {
		return err
	}
	message, err := r.messageOf(ctx, request.Thread, request.Message)
	if err != nil {
		return err
	}
	if !writtenBy(message, who.author) {
		return errors.New("only the author of a message may edit it")
	}
	request = proto.Clone(request).(*EditMessageRequest)
	if err := publish(ctx, &RoomEvent{Room: r.state.Id, Thread: request.Thread, Event: &naviv1.RoomEvent_MessageEdited{MessageEdited: &naviv1.MessageEdited{
		Message: request.Message, Parts: request.Parts, Edited: timestamppb.New(workflow.Now(ctx)),
	}}}); err != nil {
		return err
	}
	return workflow.SignalExternalWorkflow(ctx, ThreadWorkflowID(r.state.Id, request.Thread), "", SignalEdit, request).Get(ctx, nil)
}

// remove deletes a message. Its author may, and so may an owner of the room.
func (r *roomRun) remove(ctx workflow.Context, request *DeleteMessageRequest) error {
	if err := r.mutex.Lock(ctx); err != nil {
		return err
	}
	defer r.mutex.Unlock()
	who, err := resolve(r.state, request.Author, RoleMember)
	if err != nil {
		return err
	}
	message, err := r.messageOf(ctx, request.Thread, request.Message)
	if err != nil {
		return err
	}
	if !writtenBy(message, who.author) {
		if _, err := resolve(r.state, request.Author, RoleOwner); err != nil {
			return errors.New("only the author of a message or an owner of the room may delete it")
		}
	}
	if err := publish(ctx, &RoomEvent{Room: r.state.Id, Thread: request.Thread, Event: &naviv1.RoomEvent_MessageDeleted{MessageDeleted: &naviv1.MessageDeleted{Message: request.Message}}}); err != nil {
		return err
	}
	return workflow.SignalExternalWorkflow(ctx, ThreadWorkflowID(r.state.Id, request.Thread), "", SignalDelete, request).Get(ctx, nil)
}

package room_test

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	acp "github.com/gfx-labs/go-acp"
	"google.golang.org/protobuf/types/known/durationpb"

	"go.temporal.io/sdk/workflow"

	"github.com/gfx-labs/protocol7/pkg/execution/acpshim"
	"github.com/gfx-labs/protocol7/pkg/execution/session"
	"github.com/gfx-labs/protocol7/pkg/internal/acptest"
	"github.com/gfx-labs/protocol7/pkg/orchestration/coreworker"
	"github.com/gfx-labs/protocol7/pkg/orchestration/room"
	"github.com/gfx-labs/protocol7/pkg/p7"
	"github.com/gfx-labs/protocol7/pkg/support/temporaltest"
	"github.com/gfx-labs/protocol7/pkg/transport/stream"
)

const (
	// agentEnv makes this test binary the ACP agent that the real shim runs.
	agentEnv = "P7_TEST_ROOM_AGENT"
	// gateEnv names a file. A prompt that asks the agent to "hold" waits for
	// it to exist.
	gateEnv = "P7_TEST_ROOM_GATE"
)

func TestMain(m *testing.M) {
	acpshim.MaybeChild()
	if os.Getenv(agentEnv) != "" {
		acptest.ServeStdio(&roomAgent{gate: os.Getenv(gateEnv)})
		os.Exit(0)
	}
	if len(os.Args) > 1 && os.Args[1] == "start" {
		os.Exit(acpshim.Main(os.Args[1:], os.Stdout, os.Stderr))
	}
	code := m.Run()
	temporaltest.StopShared()
	os.Exit(code)
}

// roomAgent answers a prompt with the model it was last given and every block
// of the prompt, so that a test reads what the turn was sent. A prompt that
// says "hold" waits for the gate.
type roomAgent struct {
	acptest.Stub
	gate  string
	model string
	mu    sync.Mutex
	// cancelled ends a turn that stalls.
	cancelled chan struct{}
}

func (a *roomAgent) Cancel(context.Context, acp.CancelNotification) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.cancelled != nil {
		close(a.cancelled)
		a.cancelled = nil
	}
	return nil
}

func (a *roomAgent) SetSessionConfigOption(_ context.Context, request acp.SetSessionConfigOptionRequest) (acp.SetSessionConfigOptionResponse, error) {
	if request.ValueId == nil || request.ValueId.ConfigId != "model" {
		return acp.SetSessionConfigOptionResponse{}, acp.NewInvalidParams(map[string]any{"error": "no such option"})
	}
	a.model = string(request.ValueId.Value)
	return acp.SetSessionConfigOptionResponse{}, nil
}

func (a *roomAgent) Prompt(ctx context.Context, request acp.PromptRequest) (acp.PromptResponse, error) {
	var blocks []string
	for _, block := range request.Prompt {
		blocks = append(blocks, strings.TrimSpace(block.Text.Text))
	}
	text := blocks[len(blocks)-1]
	if strings.HasSuffix(text, ": progress") {
		return a.writeSlowly(ctx, request.SessionId)
	}
	if strings.Contains(text, "stall") {
		a.mu.Lock()
		a.cancelled = make(chan struct{})
		cancelled := a.cancelled
		a.mu.Unlock()
		<-cancelled
		return acp.PromptResponse{StopReason: acp.StopReasonCancelled}, nil
	}
	if name := holdName(text); name != "" {
		for {
			if _, err := os.Stat(a.gate + "." + name); err == nil {
				break
			}
			select {
			case <-ctx.Done():
				return acp.PromptResponse{StopReason: acp.StopReasonCancelled}, nil
			case <-time.After(20 * time.Millisecond):
			}
		}
	}
	return a.Reply(ctx, request.SessionId, fmt.Sprintf("model=%s | %s", a.model, strings.Join(blocks, " || ")))
}

// holdName is the gate a prompt waits for: "hold:one" waits for "<gate>.one".
func holdName(text string) string {
	_, rest, ok := strings.Cut(text, "hold:")
	if !ok {
		return ""
	}
	name, _, _ := strings.Cut(rest, " ")
	return name
}

// writeSlowly answers with some text, a tool call, a pause and more text, so
// that the room sees a turn in progress.
func (a *roomAgent) writeSlowly(ctx context.Context, id acp.SessionId) (acp.PromptResponse, error) {
	chunk := func(text string) error {
		return a.Connection.SessionUpdate(ctx, acp.SessionNotification{SessionId: id, Update: acp.SessionUpdate{
			AgentMessageChunk: &acp.SessionUpdateAgentMessageChunk{Content: acp.ContentBlock{Text: &acp.ContentBlockText{Type: "text", Text: text}}},
		}})
	}
	if err := chunk("working"); err != nil {
		return acp.PromptResponse{}, err
	}
	if err := a.Connection.SessionUpdate(ctx, acp.SessionNotification{SessionId: id, Update: acp.SessionUpdate{
		ToolCall: &acp.SessionUpdateToolCall{SessionUpdate: "tool_call", ToolCallId: "call-1", Title: "Run the tests", Kind: acp.ToolKindExecute, Status: acp.ToolCallStatusInProgress},
	}}); err != nil {
		return acp.PromptResponse{}, err
	}
	time.Sleep(1200 * time.Millisecond)
	if err := chunk(" done"); err != nil {
		return acp.PromptResponse{}, err
	}
	return acp.PromptResponse{StopReason: acp.StopReasonEndTurn}, nil
}

// feed collects the events a reader of the log passes on.
type feed struct {
	t      *testing.T
	mu     sync.Mutex
	seqs   []uint64
	events []*room.RoomEvent
}

func (f *feed) follow(ctx context.Context, log *room.Log, rooms []string, after uint64) {
	go func() {
		_ = log.Read(ctx, rooms, after, func(seq uint64, event *room.RoomEvent) error {
			f.mu.Lock()
			defer f.mu.Unlock()
			f.seqs, f.events = append(f.seqs, seq), append(f.events, event)
			return nil
		})
	}()
}

func (f *feed) snapshot() ([]uint64, []*room.RoomEvent) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.seqs), slices.Clone(f.events)
}

// until waits for an event that satisfies match and returns it.
func (f *feed) until(what string, match func(*room.RoomEvent) bool) *room.RoomEvent {
	f.t.Helper()
	for deadline := time.Now().Add(60 * time.Second); time.Now().Before(deadline); time.Sleep(25 * time.Millisecond) {
		_, events := f.snapshot()
		for _, event := range events {
			if match(event) {
				return event
			}
		}
	}
	f.t.Fatalf("no %s in the log", what)
	return nil
}

// reply waits for the nth reply of the agent in a thread and returns its text.
func (f *feed) reply(thread string, n int) string {
	f.t.Helper()
	for deadline := time.Now().Add(60 * time.Second); time.Now().Before(deadline); time.Sleep(25 * time.Millisecond) {
		_, events := f.snapshot()
		count := 0
		for _, event := range events {
			if message := event.GetMessagePosted(); message != nil && message.Thread == thread && message.Author.Kind == room.AuthorAgent {
				if count++; count == n {
					return room.Plain(message)
				}
			}
		}
	}
	f.t.Fatalf("no reply %d in thread %s", n, thread)
	return ""
}

// turnsEnded counts the turns that ended in a thread.
func (f *feed) turnsEnded(thread string) int {
	_, events := f.snapshot()
	count := 0
	for _, event := range events {
		if event.Thread == thread && event.GetTurnEnded() != nil {
			count++
		}
	}
	return count
}

// ended waits until n turns have ended in a thread.
func (f *feed) ended(thread string, n int) {
	f.t.Helper()
	for deadline := time.Now().Add(60 * time.Second); time.Now().Before(deadline); time.Sleep(25 * time.Millisecond) {
		if f.turnsEnded(thread) >= n {
			return
		}
	}
	f.t.Fatalf("%d turns ended in thread %s, want %d", f.turnsEnded(thread), thread, n)
}

func contains(t *testing.T, got string, want ...string) {
	t.Helper()
	for _, part := range want {
		if !strings.Contains(got, part) {
			t.Errorf("got %q, want it to contain %q", got, part)
		}
	}
}

func post(t *testing.T, client *room.Client, roomID, thread, clientID, login, text string, quiet bool) *room.PostMessageResponse {
	t.Helper()
	response, err := client.Post(t.Context(), &room.PostMessageRequest{
		Room: roomID, Thread: thread, ClientId: clientID, Author: &room.Author{Login: login},
		Parts: room.Text(text), Quiet: quiet,
	})
	if err != nil {
		t.Fatalf("post %q: %v", text, err)
	}
	return response
}

// A room runs on the Temporal development server, an embedded NATS and the real
// shim with a scripted agent. A message in the room opens a thread and gets a
// reply, a message in the thread gets one, messages that come during a turn
// get one reply together, a fork gets a reply in its own thread, and a reader
// of the log resumes from a cursor without a repeat.
func TestRoomsAnswerInThreads(t *testing.T) {
	nats, err := stream.NewEmbedded("127.0.0.1", -1, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := nats.Start(); err != nil {
		t.Fatal(err)
	}
	defer nats.Stop()
	rooms := stream.NewRooms(nats.URL())
	if err := rooms.Connect(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer rooms.Close()
	log := room.NewLog(rooms)
	frames := stream.New(nats.URL())
	if err := frames.Connect(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer frames.Close()

	gate := t.TempDir() + "/release"
	server := temporaltest.Shared(t)
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	root, err := os.MkdirTemp("", "p7")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	manager, err := session.NewManager(session.Config{
		Root: root, ShimBinary: binary,
		Harness: session.Harness{Command: binary, Env: []string{agentEnv + "=1", gateEnv + "=" + gate}},
		Tools:   coreworker.ToolCalls{Temporal: server.Client()},
		// The session's frames reach the room through the stream.
		Publisher: frames,
	})
	if err != nil {
		t.Fatal(err)
	}
	host := fmt.Sprintf("host-%d", time.Now().UnixNano())
	core, err := coreworker.New(coreworker.Config{Host: host}, server.Client(), coreworker.NewSessions(manager), slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	if err := core.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(core.Stop)

	queue := fmt.Sprintf("rooms-%d", time.Now().UnixNano())
	worker, err := p7.NewWorker(p7.WorkerConfig{TaskQueue: queue, TemporalAddress: server.FrontendHostPort()})
	if err != nil {
		t.Fatal(err)
	}
	err = room.Register(worker, room.Options{
		Log:              log,
		Frames:           frames,
		ProgressInterval: 200 * time.Millisecond,
		Agent:            "agent",
		Session: func(*room.Thread) p7.SessionSpec {
			return p7.SessionSpec{Placement: p7.Placement{Backend: p7.BackendHost, Host: host}}
		},
		// The app's words: who said what, in the order it came, and what a new
		// conversation is told first.
		Prompt: func(_ workflow.Context, turn *room.Turn) (room.Prompt, error) {
			var lines []string
			for _, message := range turn.Messages {
				line := message.Author.Name + ": " + room.Plain(message)
				if message.Quiet {
					line = "(quiet) " + line
				}
				lines = append(lines, line)
			}
			var context []string
			if turn.NewConversation {
				context = append(context, "new conversation, credentials "+turn.Credentials)
			}
			if brief := turn.Brief; brief != nil {
				context = append(context, fmt.Sprintf("brief %s history=%d transcript=%d", brief.Reason, len(brief.History), len(brief.Transcript)))
				for _, message := range brief.Transcript {
					context = append(context, "was said: "+room.Plain(message))
				}
			}
			return room.Prompt{Text: strings.Join(lines, "\n"), Context: strings.Join(context, "\n")}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := worker.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(worker.Stop)
	client := &room.Client{Temporal: server.Client(), TaskQueue: queue}

	created, err := client.Create(t.Context(), &room.RoomState{
		Project: "test", Name: "general",
		Settings: &room.RoomSettings{Models: []string{"room-model"}, Credentials: "room-profile"},
		Members: []*room.Member{
			{Login: "alice", Name: "alice", Role: room.RoleOwner, Models: []string{"alice-model"}, Credentials: "alice-profile"},
			{Login: "bob", Name: "bob", Role: room.RoleMember, Models: []string{"bob-model"}},
			{Login: "carol", Name: "carol", Role: room.RoleMember},
			{Login: "vera", Name: "vera", Role: room.RoleViewer},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	roomID := created.Id
	var listed []*room.RoomState
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline) && !slices.ContainsFunc(listed, func(state *room.RoomState) bool { return state.Id == roomID }); time.Sleep(100 * time.Millisecond) {
		if listed, err = client.List(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if !slices.ContainsFunc(listed, func(state *room.RoomState) bool { return state.Id == roomID && state.Name == "general" }) {
		t.Errorf("the rooms listed are %v, want the new one", listed)
	}
	live := &feed{t: t}
	live.follow(t.Context(), log, []string{roomID}, 0)

	// A message in the room opens a thread, and its agent replies in it, with
	// the identity of the member who wrote the message. A retry of the post
	// returns the first result and adds no second message.
	first := post(t, client, roomID, "", "c1", "alice", "hello", false)
	if again := post(t, client, roomID, "", "c1", "alice", "hello", false); again.Message != first.Message || again.Thread != first.Thread {
		t.Errorf("a retry of a post got %+v, want %+v", again, first)
	}
	thread := first.Thread
	contains(t, live.reply(thread, 1), "model=alice-model", "new conversation, credentials alice-profile || alice: hello")
	live.ended(thread, 1)
	state, err := client.Thread(t.Context(), roomID, thread)
	if err != nil {
		t.Fatal(err)
	}
	sessionID := state.Session.GetId()
	if sessionID == "" {
		t.Error("the thread has no session after its first turn")
	}

	// A viewer may not post.
	_, err = client.Post(t.Context(), &room.PostMessageRequest{Room: roomID, ClientId: "v1", Author: &room.Author{Login: "vera"}, Parts: room.Text("hi")})
	if err == nil {
		t.Error("a viewer posted")
	}

	// A thread whose root names an external record has it in the room's index,
	// and a fork of it does not: a reader finds the thread of a record without
	// reading the log.
	record, err := client.Post(t.Context(), &room.PostMessageRequest{
		Room: roomID, ClientId: "ext1", Author: &room.Author{Login: "alice"}, Parts: room.Text("a record"), Quiet: true,
		External: &room.ExternalRef{Platform: "navi", Channel: "escalation", Message: "esc-1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	indexed, err := client.Room(t.Context(), roomID)
	if err != nil {
		t.Fatal(err)
	}
	for _, ref := range indexed.Threads {
		if ref.Id == record.Thread {
			if len(ref.External) != 1 || ref.External[0].Platform != "navi" || ref.External[0].Message != "esc-1" {
				t.Errorf("the thread of the record has external %v, want navi esc-1", ref.External)
			}
		} else if len(ref.External) != 0 {
			t.Errorf("thread %s has external %v, want none", ref.Id, ref.External)
		}
	}

	// A message in the thread gets a reply in it, in the same conversation. A
	// quiet message wakes no turn and is shown to the next one as context.
	post(t, client, roomID, thread, "c2", "alice", "a note", true)
	second := post(t, client, roomID, thread, "c3", "bob", "second", false)
	reply := live.reply(thread, 2)
	live.ended(thread, 2)
	contains(t, reply, "model=bob-model", "(quiet) alice: a note\nbob: second")
	if strings.Contains(reply, "new conversation") {
		t.Errorf("a turn in the same conversation was told to start one: %q", reply)
	}
	if turns := live.turnsEnded(thread); turns != 2 {
		t.Errorf("%d turns ended in the thread, want 2: the quiet message must not wake the agent", turns)
	}

	// A stop ends the turn that runs, and the thread answers the next message.
	post(t, client, roomID, thread, "c3a", "bob", "stall", false)
	stalled := thread + "-3"
	live.until("the turn that stalls", func(event *room.RoomEvent) bool {
		return event.Thread == thread && event.GetTurnStarted().GetTurn() == stalled
	})
	if err := client.Stop(t.Context(), &room.StopTurnRequest{Room: roomID, Thread: thread, By: &room.Author{Login: "alice"}}); err != nil {
		t.Fatal(err)
	}
	ended := live.until("the end of the stalled turn", func(event *room.RoomEvent) bool {
		return event.Thread == thread && event.GetTurnEnded().GetTurn() == stalled
	})
	if reason := ended.GetTurnEnded().StopReason; reason != p7.StopCancelled {
		t.Errorf("a stopped turn ended with %q, want %q", reason, p7.StopCancelled)
	}

	// Two messages that come during a turn are answered together by the next
	// turn, with the identity of the one that came first.
	post(t, client, roomID, thread, "c4", "alice", "hold:one on", false)
	live.until("the turn that holds", func(event *room.RoomEvent) bool {
		return event.Thread == thread && event.GetTurnStarted() != nil && event.GetTurnStarted().Turn == thread+"-4"
	})
	one := post(t, client, roomID, thread, "c5", "bob", "one", false)
	post(t, client, roomID, thread, "c6", "alice", "two", false)
	release := func(name string) {
		t.Helper()
		if err := os.WriteFile(gate+"."+name, nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	release("one")
	contains(t, live.reply(thread, 3), "alice: hold:one on")
	together := live.reply(thread, 4)
	live.ended(thread, 5)
	contains(t, together, "model=bob-model", "bob: one\nalice: two")
	if turns := live.turnsEnded(thread); turns != 5 {
		t.Errorf("%d turns ended in the thread, want 5: the two messages share one", turns)
	}
	state, err = client.Thread(t.Context(), roomID, thread)
	if err != nil {
		t.Fatal(err)
	}
	if state.Session.GetId() != sessionID {
		t.Errorf("the thread's session changed from %s to %s between turns", sessionID, state.Session.GetId())
	}

	// While a turn runs the log carries what it has written so far and its
	// tool calls, a few times a second at most, and the reply when it ends.
	post(t, client, roomID, thread, "c7p", "alice", "progress", false)
	progressTurn := thread + "-6"
	contains(t, live.reply(thread, 5), "working done")
	live.ended(thread, 6)
	var progress []*room.RoomEvent
	_, logged := live.snapshot()
	for _, event := range logged {
		if event.GetTurnProgress().GetTurn() == progressTurn {
			progress = append(progress, event)
		}
	}
	if len(progress) == 0 || len(progress) > 10 {
		t.Fatalf("%d progress events for a turn of about a second at a 200ms limit, want between 1 and 10", len(progress))
	}
	previous := ""
	for _, event := range progress {
		text := event.GetTurnProgress().Text
		if !strings.HasPrefix(text, previous) || !strings.HasPrefix("working done", text) {
			t.Errorf("progress text %q does not continue %q", text, previous)
		}
		previous = text
		if tools := event.GetTurnProgress().Tools; len(tools) != 1 || tools[0].Title != "Run the tests" || tools[0].Kind != "execute" {
			t.Errorf("progress tools %v, want the one call", tools)
		}
	}

	// A message that waits for its turn can be edited or deleted, and so can
	// one that was answered, in the log. Only its author may edit it, and its
	// author or an owner delete it.
	post(t, client, roomID, thread, "c8h", "alice", "hold:two", false)
	live.until("the turn that holds again", func(event *room.RoomEvent) bool {
		return event.Thread == thread && event.GetTurnStarted().GetTurn() == thread+"-7"
	})
	if during, err := log.Messages(t.Context(), roomID, thread, 0, 0); err != nil || len(during.Running) == 0 || during.Running[0].GetTurnStarted().GetTurn() != thread+"-7" {
		t.Errorf("a page read during a turn has running events %v, %v, want the turn's start", during.Running, err)
	}
	typo := post(t, client, roomID, thread, "c8a", "bob", "typo", false)
	doomed := post(t, client, roomID, thread, "c8b", "bob", "remove me", false)
	post(t, client, roomID, thread, "c8c", "bob", "keep", false)
	edit := func(login, message, text string) error {
		return client.Edit(t.Context(), &room.EditMessageRequest{Room: roomID, Thread: thread, Message: message, Author: &room.Author{Login: login}, Parts: room.Text(text)})
	}
	remove := func(login, message string) error {
		return client.Delete(t.Context(), &room.DeleteMessageRequest{Room: roomID, Thread: thread, Message: message, Author: &room.Author{Login: login}})
	}
	if err := edit("alice", typo.Message, "not yours"); err == nil {
		t.Error("a member edited another's message")
	}
	if err := remove("carol", doomed.Message); err == nil {
		t.Error("a member deleted another's message")
	}
	if err := edit("bob", typo.Message, "fixed"); err != nil {
		t.Fatal(err)
	}
	if err := remove("alice", doomed.Message); err != nil {
		t.Fatal(err)
	}
	if err := edit("bob", doomed.Message, "again"); err == nil {
		t.Error("a deleted message was edited")
	}
	release("two")
	live.reply(thread, 6)
	answered := live.reply(thread, 7)
	live.ended(thread, 8)
	contains(t, answered, "bob: fixed\nbob: keep")
	if strings.Contains(answered, "typo") || strings.Contains(answered, "remove me") {
		t.Errorf("the turn was sent the message as it was before the edit or after the delete: %q", answered)
	}
	if err := edit("bob", one.Message, "uno"); err != nil {
		t.Fatal(err)
	}

	// A page of the thread is read from the log, as the messages stand now.
	var texts []string
	whole, err := log.Messages(t.Context(), roomID, thread, 0, 0)
	if err != nil || whole.Next != 0 || whole.Cursor == 0 || len(whole.Running) != 0 {
		t.Fatalf("the thread's messages: %v, %+v", err, whole)
	}
	current := whole.Messages
	for _, message := range current {
		texts = append(texts, room.Plain(message))
	}
	for _, text := range texts {
		if text == "remove me" || text == "typo" || text == "one" {
			t.Errorf("the thread lists %q, which was deleted or replaced", text)
		}
	}
	for _, want := range []string{"hello", "second", "uno", "fixed", "keep"} {
		if !slices.Contains(texts, want) {
			t.Errorf("the thread's messages %q lack %q", texts, want)
		}
	}
	var paged []string
	for cursor, pages := uint64(0), 0; ; pages++ {
		page, err := log.Messages(t.Context(), roomID, thread, cursor, 4)
		if err != nil || len(page.Messages) > 4 || pages > len(current) {
			t.Fatalf("a page of 4: %v, %v", page, err)
		}
		var texts []string
		for _, message := range page.Messages {
			texts = append(texts, room.Plain(message))
		}
		paged = append(texts, paged...)
		if cursor = page.Next; cursor == 0 {
			break
		}
	}
	if !slices.Equal(paged, texts) {
		t.Errorf("the pages read back to front are %q, want %q", paged, texts)
	}

	// A fork from a message opens a thread whose root is a copy of it, said
	// again with the forker's identity, and briefs its conversation with what
	// the source thread said before it.
	fork, err := client.Fork(t.Context(), &room.ForkThreadRequest{
		Room: roomID, Thread: thread, Message: second.Message, ClientId: "f1",
		Author: &room.Author{Login: "alice"}, Parts: room.Text("and then?"),
	})
	if err != nil {
		t.Fatal(err)
	}
	forked := live.reply(fork.Thread, 1)
	live.ended(fork.Thread, 1)
	contains(t, forked, "model=alice-model", "new conversation", "brief fork history=0 transcript=3", "was said: hello", "bob: second\nalice: and then?")
	state, err = client.Thread(t.Context(), roomID, fork.Thread)
	if err != nil {
		t.Fatal(err)
	}
	if state.ForkedFrom.GetThread() != thread || state.ForkedFrom.GetMessage() != second.Message || state.Session.GetId() == sessionID || len(state.Transcript) != 0 {
		t.Errorf("the fork's state is %v", state)
	}
	if got, err := client.Room(t.Context(), roomID); err != nil || len(got.Threads) != 3 || got.Threads[2].ForkedFrom.GetThread() != thread {
		t.Errorf("the room's thread index is %v, %v", got.GetThreads(), err)
	}

	// A thread whose session was idle for the room's limit closes it, and the
	// next message opens a session again and briefs it with the last exchanges.
	if _, err := client.Update(t.Context(), &room.UpdateRoomRequest{
		Room: roomID, By: &room.Author{Login: "alice"}, Settings: &room.RoomSettings{
			Models: []string{"room-model"}, Credentials: "room-profile", IdleLimit: durationpb.New(time.Second),
		},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Update(t.Context(), &room.UpdateRoomRequest{Room: roomID, By: &room.Author{Login: "bob"}, Name: "mine"}); err == nil {
		t.Error("a member changed the room")
	}
	post(t, client, roomID, fork.Thread, "c7", "bob", "back", false)
	live.reply(fork.Thread, 2)
	live.ended(fork.Thread, 2)
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(100 * time.Millisecond) {
		if state, err = client.Thread(t.Context(), roomID, fork.Thread); err == nil && state.Session == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the session of an idle thread was not closed")
		}
	}
	post(t, client, roomID, fork.Thread, "c8", "carol", "still there?", false)
	contains(t, live.reply(fork.Thread, 3), "model=room-model", "new conversation, credentials room-profile", "brief idle history=2", "carol: still there?")

	live.ended(fork.Thread, 3)

	// A reader that resumes from a cursor gets the events after it, each once,
	// as the reader that followed from the start did.
	_, all := live.snapshot()
	seen := map[string]bool{}
	for _, event := range all {
		if seen[event.Id] {
			t.Errorf("event %s was passed twice", event.Id)
		}
		seen[event.Id] = true
	}
	seqs, _ := live.snapshot()
	cursor := seqs[len(seqs)/2]
	resumed := &feed{t: t}
	resumed.follow(t.Context(), log, []string{roomID}, cursor)
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(25 * time.Millisecond) {
		if got, _ := resumed.snapshot(); len(got) >= len(seqs)-len(seqs)/2-1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the resumed reader did not catch up")
		}
	}
	gotSeqs, gotEvents := resumed.snapshot()
	var wantIDs []string
	for i, seq := range seqs {
		if seq > cursor {
			wantIDs = append(wantIDs, all[i].Id)
		}
	}
	var gotIDs []string
	for _, event := range gotEvents {
		gotIDs = append(gotIDs, event.Id)
	}
	if !slices.Equal(gotIDs, wantIDs) || (len(gotSeqs) > 0 && gotSeqs[0] <= cursor) {
		t.Errorf("a reader resumed after %d got %v, want %v", cursor, gotIDs, wantIDs)
	}
}

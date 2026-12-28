package journal_test

import (
	"bufio"
	"encoding/json"
	"os"
	"strings"
	"testing"

	"github.com/gfx-labs/protocol7/pkg/domain"
	"github.com/gfx-labs/protocol7/pkg/execution/journal"
)

// testdata/towa-recovery.ndjson is the journal of one real session, recorded
// on 2026-11-13 from towa behind p7acpshim. Its turns, in order: two that
// end normally, one whose caller was killed and that was picked up again,
// one that was cancelled, one after the cancel, one after the shim was
// stopped and the conversation loaded again, one during which the shim was
// stopped, and one after that.
func readJournal(t *testing.T) []domain.Frame {
	t.Helper()
	file, err := os.Open("testdata/towa-recovery.ndjson")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	var frames []domain.Frame
	scanner := bufio.NewScanner(file)
	scanner.Buffer(nil, 4<<20)
	for scanner.Scan() {
		var frame domain.Frame
		if err := json.Unmarshal(scanner.Bytes(), &frame); err != nil {
			t.Fatalf("frame %d: %v", len(frames)+1, err)
		}
		frames = append(frames, frame)
	}
	if err := scanner.Err(); err != nil {
		t.Fatal(err)
	}
	return frames
}

func TestTurnsOfARecordedSession(t *testing.T) {
	frames := readJournal(t)
	want := []struct {
		turn, stop, text string
	}{
		{"t1", "end_turn", "notes: add heron"},
		{"t2", "end_turn", "heron"},
		{"t3", "end_turn", "awake"},
		{"t4", "cancelled", ""},
		{"t4b", "end_turn", "ready"},
		{"t5", "end_turn", "heron"},
		{"t6", domain.StopInterrupted, ""},
		{"t7", "end_turn", "back"},
	}
	for _, expected := range want {
		decoder := journal.NewDecoder("s1")
		turn := journal.NewTurn(expected.turn)
		for _, frame := range frames {
			for _, event := range decoder.Decode(frame) {
				turn.Observe(event)
			}
		}
		if !turn.Ended() {
			t.Errorf("turn %s: not ended", expected.turn)
			continue
		}
		result := turn.Result()
		if result.StopReason != expected.stop || strings.TrimSpace(result.Text) != expected.text {
			t.Errorf("turn %s: got stop %q text %q, want stop %q text %q",
				expected.turn, result.StopReason, result.Text, expected.stop, expected.text)
		}
	}
}

// A harness that loads a conversation replays it. A viewer must see each
// prompt and each turn end once, and the replayed messages not at all.
func TestALoadedConversationIsNotShownTwice(t *testing.T) {
	decoder := journal.NewDecoder("s1")
	var prompts, ends int
	var message strings.Builder
	for _, frame := range readJournal(t) {
		for _, event := range decoder.Decode(frame) {
			switch event.Kind {
			case domain.EventDecodeError:
				t.Errorf("frame %d: %s", event.Seq, event.Text)
			case domain.EventPrompt:
				prompts++
			case domain.EventTurnEnd:
				ends++
			case domain.EventMessage:
				message.WriteString(event.Text)
			}
		}
	}
	if prompts != 8 || ends != 8 {
		t.Errorf("got %d prompts and %d turn ends, want 8 of each", prompts, ends)
	}
	if got := strings.Count(message.String(), "notes: add heron"); got != 1 {
		t.Errorf("the first turn's answer appears %d times in the messages, want 1", got)
	}
}

// frames builds a session's journal from JSON-RPC messages, in order.
func frames(t *testing.T, messages ...[2]string) []domain.Frame {
	t.Helper()
	var out []domain.Frame
	for index, message := range messages {
		out = append(out, domain.Frame{Seq: int64(index + 1), T: 1700000000000 + int64(index), From: message[0], Msg: json.RawMessage(message[1])})
	}
	return out
}

// startPrompt is a prompt that starts turn t1, so that an answer after it
// ends a turn.
const startPrompt = `{"id":1,"method":"session/prompt","params":{"_meta":{"p7":{"turn":"t1"}},"prompt":[{"type":"text","text":"hi"}]}}`

// promptWithMeta is a prompt of a context block and a written block whose
// _meta is meta.
func promptWithMeta(meta string) string {
	return `{"id":1,"method":"session/prompt","params":{"_meta":` + meta + `,"prompt":[{"type":"text","text":"context "},{"type":"text","text":"hi"}]}}`
}

// usageWithMeta is a usage update of 100 tokens whose _meta is meta.
func usageWithMeta(meta string) string {
	return `{"method":"session/update","params":{"update":{"sessionUpdate":"usage_update","used":100,"_meta":` + meta + `}}}`
}

// A frame, or a part of one, that does not have the expected shape yields a
// decode error at the frame's sequence number, after the events of what
// could be read.
func TestMalformedFrameReportsDecodeError(t *testing.T) {
	tests := []struct {
		name, from, msg, part string
		// prompted starts a turn before the frame.
		prompted bool
		before   []domain.EventKind
	}{
		{"message", "agent", `{"jsonrpc":`, "JSON-RPC message", false, nil},
		{"prompt params", "controller", `{"method":"session/prompt","params":{"prompt":"hi"}}`, "session/prompt params", false, nil},
		{"prompt metadata field", "controller", promptWithMeta(`{"p7":{"turn":42}}`), "session/prompt metadata", false, []domain.EventKind{domain.EventPrompt}},
		{"prompt metadata", "controller", promptWithMeta(`42`), "session/prompt metadata", false, []domain.EventKind{domain.EventPrompt}},
		{"update params", "agent", `{"method":"session/update","params":42}`, "session/update params", false, nil},
		{"update kind", "agent", `{"method":"session/update","params":{"update":{"sessionUpdate":42}}}`, "session/update kind", false, nil},
		{"message chunk", "agent", `{"method":"session/update","params":{"update":{"sessionUpdate":"agent_message_chunk","content":"hi"}}}`, "agent_message_chunk update", false, nil},
		{"plan", "agent", `{"method":"session/update","params":{"update":{"sessionUpdate":"plan","entries":{}}}}`, "plan update", false, nil},
		{"tool call content", "agent", `{"method":"session/update","params":{"update":{"sessionUpdate":"tool_call","toolCallId":"c1","content":"out"}}}`, "tool_call content", false, []domain.EventKind{domain.EventToolCall}},
		{"usage metadata field", "agent", usageWithMeta(`{"towa":{"model":42}}`), "usage_update metadata", false, []domain.EventKind{domain.EventUsage}},
		{"usage metadata", "agent", usageWithMeta(`42`), "usage_update metadata", false, []domain.EventKind{domain.EventUsage}},
		{"response", "agent", `{"id":1,"result":{"stopReason":42}}`, "JSON-RPC result", false, nil},
		{"error data", "agent", `{"id":1,"error":{"code":-32603,"message":"boom","data":"x"}}`, "JSON-RPC error data", true, []domain.EventKind{domain.EventTurnEnd}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			decoder := journal.NewDecoder("s1")
			if test.prompted {
				decoder.Decode(domain.Frame{Seq: 1, From: "controller", Msg: json.RawMessage(startPrompt)})
			}
			frame := domain.Frame{Seq: 42, From: test.from, Msg: json.RawMessage(test.msg)}
			events := decoder.Decode(frame)
			if len(events) != len(test.before)+1 {
				t.Fatalf("got %+v, want %v then a decode error", events, test.before)
			}
			for index, kind := range test.before {
				if events[index].Kind != kind {
					t.Errorf("event %d is %s, want %s", index, events[index].Kind, kind)
				}
			}
			last := events[len(events)-1]
			if last.Kind != domain.EventDecodeError || last.Seq != frame.Seq || !strings.HasPrefix(last.Text, "decode "+test.part+": ") {
				t.Errorf("got %+v, want a decode error for %s at frame %d", last, test.part, frame.Seq)
			}
		})
	}
}

// Unreadable prompt metadata loses only the fields it cannot read: the prompt
// still starts a turn, keeps a readable turn ID so that the turn is followed
// to its end, and keeps a readable context count.
func TestMalformedPromptMetadataKeepsWhatCanBeRead(t *testing.T) {
	tests := []struct {
		name, meta, turn, text string
	}{
		{"bad context count", `{"p7":{"turn":"t1","context_blocks":"bad"}}`, "t1", "context hi"},
		{"bad turn", `{"p7":{"turn":42,"context_blocks":1}}`, "", "hi"},
		{"bad entry", `{"p7":42}`, "", "context hi"},
		{"bad _meta", `42`, "", "context hi"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			decoder := journal.NewDecoder("s1")
			turn := journal.NewTurn("t1")
			var prompts, ends []domain.SessionEvent
			for _, frame := range frames(t,
				[2]string{"controller", promptWithMeta(test.meta)},
				[2]string{"agent", `{"id":1,"result":{"stopReason":"end_turn"}}`},
			) {
				for _, event := range decoder.Decode(frame) {
					turn.Observe(event)
					switch event.Kind {
					case domain.EventPrompt:
						prompts = append(prompts, event)
					case domain.EventTurnEnd:
						ends = append(ends, event)
					}
				}
			}
			if len(prompts) != 1 || prompts[0].Turn != test.turn || prompts[0].Text != test.text {
				t.Fatalf("prompts = %+v, want one of turn %q and text %q", prompts, test.turn, test.text)
			}
			if len(ends) != 1 {
				t.Errorf("turn ends = %+v, want one", ends)
			}
			followed := test.turn == "t1"
			if turn.Started() != followed || turn.Ended() != followed {
				t.Errorf("turn t1 started %v ended %v, want both %v", turn.Started(), turn.Ended(), followed)
			}
		})
	}
}

// Unreadable usage metadata loses only the model: the update still counts.
func TestMalformedUsageMetadataKeepsTheCount(t *testing.T) {
	for _, meta := range []string{`{"towa":{"model":42}}`, `{"towa":42}`, `42`, `[]`} {
		t.Run(meta, func(t *testing.T) {
			frame := domain.Frame{Seq: 1, From: "agent", Msg: json.RawMessage(usageWithMeta(meta))}
			events := journal.NewDecoder("s1").Decode(frame)
			if len(events) == 0 || events[0].Kind != domain.EventUsage || events[0].Usage.Tokens != 100 || events[0].Usage.Model != "" {
				t.Errorf("events = %+v, want first a usage of 100 tokens with no model", events)
			}
		})
	}
}

// An update kind this code predates yields nothing, whatever types its
// fields have, including fields that a known kind reads with another type.
func TestUnknownUpdateKindsYieldNothing(t *testing.T) {
	for _, update := range []string{
		`{"sessionUpdate":"future","used":"ok"}`,
		`{"sessionUpdate":"future","content":42,"entries":"x","_meta":42}`,
		`{"used":"ok"}`,
		`null`,
	} {
		t.Run(update, func(t *testing.T) {
			frame := domain.Frame{Seq: 1, From: "agent", Msg: json.RawMessage(`{"method":"session/update","params":{"update":` + update + `}}`)}
			if events := journal.NewDecoder("s1").Decode(frame); len(events) != 0 {
				t.Errorf("events = %+v, want none", events)
			}
		})
	}
}

// A turn's usage is the sum of its model requests' usage updates, by model,
// with the session's cost as of the last one. A usage update with no model or
// no cost is counted and adds nothing to what it lacks.
func TestTurnUsageSumsTheUsageUpdates(t *testing.T) {
	journalFrames := frames(t,
		[2]string{"controller", `{"jsonrpc":"2.0","id":1,"method":"session/prompt","params":{"_meta":{"p7":{"turn":"t1"}},"prompt":[{"type":"text","text":"go"}]}}`},
		[2]string{"agent", `{"jsonrpc":"2.0","method":"session/update","params":{"update":{"sessionUpdate":"usage_update","size":200000,"used":1000,"cost":{"amount":0.5,"currency":"USD"},"_meta":{"towa":{"model":"claude-opus-5-5"}}}}}`},
		[2]string{"agent", `{"jsonrpc":"2.0","method":"session/update","params":{"update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"done"}}}}`},
		[2]string{"agent", `{"jsonrpc":"2.0","method":"session/update","params":{"update":{"sessionUpdate":"usage_update","size":200000,"used":2500,"cost":{"amount":1.25,"currency":"USD"},"_meta":{"towa":{"model":"claude-opus-5-5"}}}}}`},
		[2]string{"agent", `{"jsonrpc":"2.0","method":"session/update","params":{"update":{"sessionUpdate":"usage_update","size":128000,"used":300}}}`},
		[2]string{"agent", `{"jsonrpc":"2.0","id":1,"result":{"stopReason":"end_turn"}}`},
	)
	decoder := journal.NewDecoder("s1")
	turn := journal.NewTurn("t1")
	for _, frame := range journalFrames {
		for _, event := range decoder.Decode(frame) {
			turn.Observe(event)
		}
	}
	result := turn.Result()
	if result.Usage == nil {
		t.Fatal("the turn has no usage")
	}
	if result.Usage.Requests != 3 || result.Usage.Tokens != 3800 {
		t.Errorf("usage = %d requests, %d tokens, want 3 requests, 3800 tokens", result.Usage.Requests, result.Usage.Tokens)
	}
	if got := result.Usage.ByModel["claude-opus-5-5"]; got.Requests != 2 || got.Tokens != 3500 {
		t.Errorf("claude-opus-5-5 usage = %+v, want 2 requests, 3500 tokens", got)
	}
	if len(result.Usage.ByModel) != 1 {
		t.Errorf("by model = %v, want only the named model", result.Usage.ByModel)
	}
	// The request with no cost does not erase the cost of the one before it.
	if result.Usage.SessionCost == nil || result.Usage.SessionCost.Amount != 1.25 || result.Usage.SessionCost.Currency != "USD" {
		t.Errorf("session cost = %+v, want 1.25 USD", result.Usage.SessionCost)
	}
}

// A turn whose harness reported no usage has none, so that a caller can tell
// "nothing was reported" from "nothing was used".
func TestTurnWithoutUsageUpdatesHasNoUsage(t *testing.T) {
	decoder := journal.NewDecoder("s1")
	turn := journal.NewTurn("t1")
	for _, frame := range frames(t,
		[2]string{"controller", `{"jsonrpc":"2.0","id":1,"method":"session/prompt","params":{"_meta":{"p7":{"turn":"t1"}},"prompt":[{"type":"text","text":"go"}]}}`},
		[2]string{"agent", `{"jsonrpc":"2.0","id":1,"result":{"stopReason":"end_turn"}}`},
	) {
		for _, event := range decoder.Decode(frame) {
			turn.Observe(event)
		}
	}
	if usage := turn.Result().Usage; usage != nil {
		t.Errorf("usage = %+v, want none", usage)
	}
}

// A turn's final text is what the agent said after its last tool call, and
// without it the text before the last call, so that notes written between
// calls are not taken for the answer.
func TestTurnFinalTextFollowsTheLastToolCall(t *testing.T) {
	chunk := func(text string) [2]string {
		return [2]string{"agent", `{"jsonrpc":"2.0","method":"session/update","params":{"update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"` + text + `"}}}}`}
	}
	call := func(id string) [2]string {
		return [2]string{"agent", `{"jsonrpc":"2.0","method":"session/update","params":{"update":{"sessionUpdate":"tool_call","toolCallId":"` + id + `","title":"x"}}}`}
	}
	prompt := [2]string{"controller", `{"jsonrpc":"2.0","id":1,"method":"session/prompt","params":{"_meta":{"p7":{"turn":"t1"}},"prompt":[{"type":"text","text":"go"}]}}`}
	end := [2]string{"agent", `{"jsonrpc":"2.0","id":1,"result":{"stopReason":"end_turn"}}`}
	run := func(parts ...[2]string) domain.TurnResult {
		decoder := journal.NewDecoder("s1")
		turn := journal.NewTurn("t1")
		for _, frame := range frames(t, append(append([][2]string{prompt}, parts...), end)...) {
			for _, event := range decoder.Decode(frame) {
				turn.Observe(event)
			}
		}
		return turn.Result()
	}
	got := run(chunk("Checking. "), call("c1"), chunk("Still going. "), call("c2"), chunk("All "), chunk("done."))
	if got.FinalText != "All done." || got.Answer() != "All done." {
		t.Errorf("final = %q, want the text after the last call", got.FinalText)
	}
	if got.Text != "Checking. Still going. All done." {
		t.Errorf("text = %q, want all of it", got.Text)
	}
	if got := run(chunk("Only this."), call("c1")); got.FinalText != "Only this." {
		t.Errorf("final after a last call with no text = %q, want the text before it", got.FinalText)
	}
	if got := run(chunk("No calls.")); got.FinalText != "No calls." {
		t.Errorf("final of a turn with no call = %q", got.FinalText)
	}
	if got := run(call("c1")); got.Answer() != "" {
		t.Errorf("answer of a turn with no text = %q", got.Answer())
	}
}

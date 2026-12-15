// Package journal decodes a session's journal, the ordered record of the
// JSON-RPC messages that crossed its ACP connection, into session events.
//
// A decoder keeps state between frames, so it has to see a journal from its
// first frame. Unknown update kinds and unknown fields yield no event, because
// a newer harness may send what this code predates. A message this code reads
// that does not have the shape it expects yields a decode error event after
// the events of what could still be read from it.
package journal

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/gfx-labs/protocol7/pkg/domain"
)

// MetaKey is the key protocol7 uses in the _meta of what it sends.
const MetaKey = "p7"

// PromptMeta is protocol7's _meta on a session/prompt request.
type PromptMeta struct {
	// Turn identifies the turn the prompt starts.
	Turn string `json:"turn"`
	// ContextBlocks is how many content blocks at the front of the prompt
	// the workflow added. They are not part of what the person wrote. The
	// count is kept here because go-acp sends no _meta on a content block.
	ContextBlocks int `json:"context_blocks,omitempty"`
}

// Decoder turns the frames of one session's journal into events.
type Decoder struct {
	session string
	// prompting is set from a prompt until the turn it started has ended.
	prompting bool
	// loading is set while the harness replays a conversation it is loading.
	// The replay repeats what the journal already has.
	loading bool
}

// NewDecoder returns a decoder for the journal of the named session.
func NewDecoder(session string) *Decoder { return &Decoder{session: session} }

type rpcMessage struct {
	ID     json.RawMessage `json:"id"`
	Method string          `json:"method"`
	Params json.RawMessage `json:"params"`
	Result json.RawMessage `json:"result"`
	Error  *rpcError       `json:"error"`
}

type rpcError struct {
	Code    int             `json:"code"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data"`
}

func (m rpcMessage) isResponse() bool { return m.Method == "" && len(m.ID) > 0 }

// Decode returns the events of one frame, in order. Most frames yield one
// event or none.
func (d *Decoder) Decode(frame domain.Frame) []domain.SessionEvent {
	var message rpcMessage
	if err := json.Unmarshal(frame.Msg, &message); err != nil {
		return []domain.SessionEvent{d.decodeError(frame, "JSON-RPC message", err)}
	}
	if frame.From == "controller" {
		return d.fromController(frame, message)
	}
	return d.fromAgent(frame, message)
}

func (d *Decoder) event(frame domain.Frame, kind domain.EventKind) domain.SessionEvent {
	return domain.SessionEvent{Session: d.session, Seq: frame.Seq, Time: time.UnixMilli(frame.T).UTC(), Kind: kind}
}

// decodeError reports that part of a frame could not be decoded. Text names
// the part and the error.
func (d *Decoder) decodeError(frame domain.Frame, part string, err error) domain.SessionEvent {
	event := d.event(frame, domain.EventDecodeError)
	event.Text = fmt.Sprintf("decode %s: %v", part, err)
	return event
}

func (d *Decoder) fromController(frame domain.Frame, message rpcMessage) []domain.SessionEvent {
	var events []domain.SessionEvent
	switch message.Method {
	case "initialize", "session/new", "session/load", "session/prompt":
		// The client sends none of these while a turn runs. One that follows
		// an unanswered prompt means the harness went away during the turn.
		if d.prompting {
			d.prompting = false
			end := d.event(frame, domain.EventTurnEnd)
			end.End = &domain.TurnEnd{
				StopReason: domain.StopInterrupted,
				Failure:    &domain.TurnFailure{Message: "the session's processes stopped during the turn"},
			}
			events = append(events, end)
		}
	}
	switch message.Method {
	case "session/load":
		d.loading = true
	case "session/prompt":
		var params struct {
			Meta   json.RawMessage `json:"_meta"`
			Prompt []contentBlock  `json:"prompt"`
		}
		if err := json.Unmarshal(message.Params, &params); err != nil {
			return append(events, d.decodeError(frame, "session/prompt params", err))
		}
		// The agent runs a prompt whatever its _meta holds, so a prompt with
		// unreadable metadata still starts a turn and keeps each field that
		// could be read. Without a turn ID the turn cannot be matched, and
		// without a context count its text includes the context blocks.
		d.prompting = true
		var meta PromptMeta
		metaErr := metaEntry(params.Meta, MetaKey, &meta)
		prompt := d.event(frame, domain.EventPrompt)
		prompt.Turn = meta.Turn
		var text strings.Builder
		for index, block := range params.Prompt {
			if index < meta.ContextBlocks {
				continue
			}
			text.WriteString(block.Text)
		}
		prompt.Text = text.String()
		events = append(events, prompt)
		if metaErr != nil {
			events = append(events, d.decodeError(frame, "session/prompt metadata", metaErr))
		}
	}
	return events
}

func (d *Decoder) fromAgent(frame domain.Frame, message rpcMessage) []domain.SessionEvent {
	if message.isResponse() {
		return d.response(frame, message)
	}
	if message.Method != "session/update" || d.loading {
		return nil
	}
	var params struct {
		Update json.RawMessage `json:"update"`
	}
	if err := json.Unmarshal(message.Params, &params); err != nil {
		return []domain.SessionEvent{d.decodeError(frame, "session/update params", err)}
	}
	if len(params.Update) == 0 {
		return nil
	}
	// The kind is read before the payload, so that an unknown kind is skipped
	// whatever types its fields have.
	var head struct {
		Kind string `json:"sessionUpdate"`
	}
	if err := json.Unmarshal(params.Update, &head); err != nil {
		return []domain.SessionEvent{d.decodeError(frame, "session/update kind", err)}
	}
	switch head.Kind {
	case "agent_message_chunk":
		return d.chunk(frame, head.Kind, domain.EventMessage, params.Update)
	case "agent_thought_chunk":
		return d.chunk(frame, head.Kind, domain.EventThought, params.Update)
	case "tool_call":
		return d.toolCall(frame, head.Kind, domain.EventToolCall, params.Update)
	case "tool_call_update":
		return d.toolCall(frame, head.Kind, domain.EventToolUpdate, params.Update)
	case "plan":
		return d.plan(frame, head.Kind, params.Update)
	case "usage_update":
		return d.usage(frame, head.Kind, params.Update)
	}
	return nil
}

// updateError reports a session/update of the named kind whose payload could
// not be read.
func (d *Decoder) updateError(frame domain.Frame, kind string, err error) []domain.SessionEvent {
	return []domain.SessionEvent{d.decodeError(frame, kind+" update", err)}
}

func (d *Decoder) chunk(frame domain.Frame, kind string, event domain.EventKind, raw json.RawMessage) []domain.SessionEvent {
	var update struct {
		Content contentBlock `json:"content"`
	}
	if err := json.Unmarshal(raw, &update); err != nil {
		return d.updateError(frame, kind, err)
	}
	if update.Content.Text == "" {
		return nil
	}
	out := d.event(frame, event)
	out.Text = update.Content.Text
	return []domain.SessionEvent{out}
}

func (d *Decoder) toolCall(frame domain.Frame, kind string, event domain.EventKind, raw json.RawMessage) []domain.SessionEvent {
	var update struct {
		ToolCallID string          `json:"toolCallId"`
		Title      string          `json:"title"`
		Kind       string          `json:"kind"`
		Status     string          `json:"status"`
		RawInput   json.RawMessage `json:"rawInput"`
		Content    json.RawMessage `json:"content"`
	}
	if err := json.Unmarshal(raw, &update); err != nil {
		return d.updateError(frame, kind, err)
	}
	out := d.event(frame, event)
	out.Tool = &domain.ToolEvent{
		ID:     update.ToolCallID,
		Title:  update.Title,
		Kind:   update.Kind,
		Status: update.Status,
		Input:  cut(compactJSON(update.RawInput), domain.ToolTextLimit),
	}
	output, err := toolOutput(update.Content)
	out.Tool.Output = cut(output, domain.ToolTextLimit)
	if err != nil {
		return []domain.SessionEvent{out, d.decodeError(frame, kind+" content", err)}
	}
	return []domain.SessionEvent{out}
}

func (d *Decoder) plan(frame domain.Frame, kind string, raw json.RawMessage) []domain.SessionEvent {
	var update struct {
		Entries []domain.PlanEntry `json:"entries"`
	}
	if err := json.Unmarshal(raw, &update); err != nil {
		return d.updateError(frame, kind, err)
	}
	out := d.event(frame, domain.EventPlan)
	out.Plan = update.Entries
	return []domain.SessionEvent{out}
}

// usage reads a usage update. towa names the model under its key in _meta,
// which is read on its own so that unreadable metadata loses only the model.
func (d *Decoder) usage(frame domain.Frame, kind string, raw json.RawMessage) []domain.SessionEvent {
	var update struct {
		Size int64           `json:"size"`
		Used int64           `json:"used"`
		Cost *domain.Cost    `json:"cost"`
		Meta json.RawMessage `json:"_meta"`
	}
	if err := json.Unmarshal(raw, &update); err != nil {
		return d.updateError(frame, kind, err)
	}
	var addition struct {
		Model string `json:"model"`
	}
	metaErr := metaEntry(update.Meta, harnessKey, &addition)
	out := d.event(frame, domain.EventUsage)
	out.Usage = &domain.UsageEvent{Model: addition.Model, Tokens: update.Used, Window: update.Size, Cost: update.Cost}
	if metaErr != nil {
		return []domain.SessionEvent{out, d.decodeError(frame, kind+" metadata", metaErr)}
	}
	return []domain.SessionEvent{out}
}

// metaEntry decodes the entry under key of a message's _meta into target.
// Missing metadata or a missing entry leaves target as it is. A field of the
// entry with the wrong type is reported and the entry's other fields are
// still read, as encoding/json does for a type mismatch.
func metaEntry(raw json.RawMessage, key string, target any) error {
	if len(raw) == 0 {
		return nil
	}
	var meta map[string]json.RawMessage
	if err := json.Unmarshal(raw, &meta); err != nil {
		return err
	}
	entry, ok := meta[key]
	if !ok {
		return nil
	}
	return json.Unmarshal(entry, target)
}

// response handles an answer of the agent to a request of the client. The
// shim rewrites request IDs, so an answer is matched by what it contains and
// by what the client had outstanding, not by its ID.
func (d *Decoder) response(frame domain.Frame, message rpcMessage) []domain.SessionEvent {
	if d.loading {
		// The answer to session/load ends the replay.
		d.loading = false
		return nil
	}
	var result struct {
		StopReason string `json:"stopReason"`
	}
	if len(message.Result) > 0 {
		if err := json.Unmarshal(message.Result, &result); err != nil {
			return []domain.SessionEvent{d.decodeError(frame, "JSON-RPC result", err)}
		}
	}
	switch {
	case result.StopReason != "":
		d.prompting = false
		end := d.event(frame, domain.EventTurnEnd)
		end.End = &domain.TurnEnd{StopReason: result.StopReason}
		return []domain.SessionEvent{end}
	case message.Error != nil && d.prompting:
		d.prompting = false
		end := d.event(frame, domain.EventTurnEnd)
		turnFailure, err := failure(*message.Error)
		end.End = &domain.TurnEnd{StopReason: domain.StopFailed, Failure: turnFailure}
		if err != nil {
			return []domain.SessionEvent{end, d.decodeError(frame, "JSON-RPC error data", err)}
		}
		return []domain.SessionEvent{end}
	}
	return nil
}

// failure reads the harness's typed stop from an error's data. towa puts it
// under "towa"."stop". Another harness gets the message alone. Data that
// cannot be read leaves the message and is reported.
func failure(rpc rpcError) (*domain.TurnFailure, error) {
	out := &domain.TurnFailure{Message: rpc.Message}
	var data struct {
		Error string `json:"error"`
		Towa  struct {
			Stop *struct {
				Kind    string    `json:"kind"`
				ResetAt time.Time `json:"resetAt"`
				Account string    `json:"account"`
				Model   string    `json:"model"`
				Message string    `json:"message"`
			} `json:"stop"`
		} `json:"towa"`
	}
	if len(rpc.Data) == 0 {
		return out, nil
	}
	if err := json.Unmarshal(rpc.Data, &data); err != nil {
		return out, err
	}
	if data.Error != "" {
		out.Message = data.Error
	}
	if stop := data.Towa.Stop; stop != nil {
		out.Kind, out.ResetAt, out.Account, out.Model = stop.Kind, stop.ResetAt, stop.Account, stop.Model
		if stop.Message != "" {
			out.Message = stop.Message
		}
	}
	return out, nil
}

type contentBlock struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

// harnessKey is where towa puts its addition to the _meta of a message.
const harnessKey = "towa"

// toolOutput is the text of a tool call's content: its text blocks, and for
// an edit the path and the new text.
func toolOutput(raw json.RawMessage) (string, error) {
	if len(raw) == 0 {
		return "", nil
	}
	var items []struct {
		Type    string       `json:"type"`
		Content contentBlock `json:"content"`
		Path    string       `json:"path"`
		NewText string       `json:"newText"`
	}
	if err := json.Unmarshal(raw, &items); err != nil {
		return "", err
	}
	var out strings.Builder
	for _, item := range items {
		switch item.Type {
		case "content":
			out.WriteString(item.Content.Text)
		case "diff":
			out.WriteString(item.Path)
			out.WriteString("\n")
			out.WriteString(item.NewText)
		}
	}
	return out.String(), nil
}

func compactJSON(raw json.RawMessage) string {
	if len(raw) == 0 || string(raw) == "null" {
		return ""
	}
	return string(raw)
}

// cut shortens text to at most limit bytes without splitting a character.
func cut(text string, limit int) string {
	if len(text) <= limit {
		return text
	}
	end := limit
	for end > 0 && !isRuneStart(text[end]) {
		end--
	}
	return text[:end]
}

func isRuneStart(b byte) bool { return b&0xC0 != 0x80 }

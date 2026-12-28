package journal

import (
	"strings"

	"github.com/gfx-labs/protocol7/pkg/domain"
)

// Turn follows one turn through a session's events and builds its result.
type Turn struct {
	id      string
	started bool
	ended   bool
	text    strings.Builder
	// segment is the text since the last tool call, and before is the last
	// non-empty segment that a tool call closed.
	segment strings.Builder
	before  string
	result  domain.TurnResult
}

// NewTurn returns a tracker for the turn with the given ID.
func NewTurn(id string) *Turn { return &Turn{id: id, result: domain.TurnResult{Turn: id}} }

// Started reports whether the turn's prompt is in the journal.
func (t *Turn) Started() bool { return t.started }

// Ended reports whether the turn's end is in the journal.
func (t *Turn) Ended() bool { return t.ended }

// Observe takes the next event of the session.
func (t *Turn) Observe(event domain.SessionEvent) {
	if t.ended {
		return
	}
	if !t.started {
		if event.Kind == domain.EventPrompt && event.Turn == t.id {
			t.started = true
			t.result.FirstSeq = event.Seq
			t.result.LastSeq = event.Seq
		}
		return
	}
	t.result.LastSeq = event.Seq
	switch event.Kind {
	case domain.EventMessage:
		room := domain.TextLimit - t.text.Len()
		if len(event.Text) > room {
			t.result.Truncated = true
		}
		chunk := cut(event.Text, max(room, 0))
		t.text.WriteString(chunk)
		t.segment.WriteString(chunk)
	case domain.EventToolCall:
		if strings.TrimSpace(t.segment.String()) != "" {
			t.before = t.segment.String()
		}
		t.segment.Reset()
	case domain.EventUsage:
		t.addUsage(event.Usage)
	case domain.EventTurnEnd:
		t.ended = true
		if event.End != nil {
			t.result.StopReason = event.End.StopReason
			t.result.Failure = event.End.Failure
		}
	}
}

// addUsage counts one model request of the turn.
func (t *Turn) addUsage(usage *domain.UsageEvent) {
	if usage == nil {
		return
	}
	total := t.result.Usage
	if total == nil {
		total = &domain.TurnUsage{}
		t.result.Usage = total
	}
	total.Requests++
	total.Tokens += usage.Tokens
	if usage.Model != "" {
		if total.ByModel == nil {
			total.ByModel = make(map[string]domain.ModelUsage)
		}
		model := total.ByModel[usage.Model]
		model.Requests++
		model.Tokens += usage.Tokens
		total.ByModel[usage.Model] = model
	}
	if usage.Cost != nil {
		cost := *usage.Cost
		total.SessionCost = &cost
	}
}

// Result is the turn's result. It is complete once Ended reports true.
func (t *Turn) Result() domain.TurnResult {
	result := t.result
	result.Text = t.text.String()
	result.FinalText = strings.TrimSpace(t.segment.String())
	if result.FinalText == "" {
		result.FinalText = strings.TrimSpace(t.before)
	}
	return result
}

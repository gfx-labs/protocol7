package room

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"go.temporal.io/sdk/temporal"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/gfx-labs/protocol7/pkg/support/prompt"
	naviv1 "github.com/gfx-labs/protocol7/pkg/transport/naviapi/navi/v1"
	"github.com/gfx-labs/protocol7/pkg/transport/stream"
)

// Log is the event log of the rooms: the p7-rooms stream, as the workflows
// and the API write and read it.
type Log struct {
	rooms *stream.Rooms
}

// NewLog returns a log on a connected stream.
func NewLog(rooms *stream.Rooms) *Log { return &Log{rooms: rooms} }

// Publish adds an event to its room's subject and returns its sequence. The
// event's ID is the message ID, so an event published again is stored once.
func (l *Log) Publish(ctx context.Context, event *RoomEvent) (uint64, error) {
	if event.GetId() == "" || event.GetRoom() == "" {
		return 0, errors.New("publish event: an event needs an ID and a room")
	}
	data, err := protojson.Marshal(event)
	if err != nil {
		return 0, fmt.Errorf("encode event %s: %w", event.GetId(), err)
	}
	return l.rooms.Publish(ctx, event.GetRoom(), event.GetId(), data)
}

// Read calls handle for the events of the given rooms (every room when there
// are none) after the cursor, then for each new one, until ctx ends or handle
// fails. Each event ID is passed once. The cursor is a sequence: 0 is the
// start, and Newest the end.
func (l *Log) Read(ctx context.Context, rooms []string, after uint64, handle func(seq uint64, event *RoomEvent) error) error {
	return l.rooms.Read(ctx, rooms, after, func(entry stream.Entry) error {
		event, err := decode(entry)
		if err != nil {
			return err
		}
		return handle(entry.Seq, event)
	})
}

// Newest is the cursor that starts after the newest event.
func (l *Log) Newest(ctx context.Context) (uint64, error) { return l.rooms.LastSeq(ctx) }

func decode(entry stream.Entry) (*RoomEvent, error) {
	event := &RoomEvent{}
	if err := (protojson.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(entry.Data, event); err != nil {
		return nil, fmt.Errorf("decode event %s at %d: %w", entry.ID, entry.Seq, err)
	}
	return event, nil
}

// TranscriptRequest is the input of ActivityTranscript.
type TranscriptRequest struct {
	Room    string `json:"room"`
	Thread  string `json:"thread"`
	Message string `json:"message"`
}

// Transcript is its result: the messages of the thread before the message,
// oldest first, and the message itself.
type Transcript = naviv1.Transcript

const (
	// transcriptKept is how many messages of the source thread a fork is
	// briefed with, the last ones before the message.
	transcriptKept = 40
	// transcriptText bounds each markdown part of them.
	transcriptText = 4000
)

// ErrorMessageNotFound is the type of the application error of a fork from a
// message that the thread's log does not have.
const ErrorMessageNotFound = "MessageNotFound"

// transcript reads the room's log for the thread's messages up to a message,
// as they stand now: edited, and with the deleted ones left out.
func (l *Log) transcript(ctx context.Context, request TranscriptRequest) (*Transcript, error) {
	fold, err := l.fold(ctx, request.Room, request.Thread)
	if err != nil {
		return nil, err
	}
	target := fold.byID[request.Message]
	if target == nil || target.deleted {
		return nil, temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("thread %s of room %s has no message %s", request.Thread, request.Room, request.Message), ErrorMessageNotFound, nil)
	}
	var before []*RoomMessage
	for _, entry := range fold.messages {
		if entry == target {
			break
		}
		if !entry.deleted {
			before = append(before, entry.message)
		}
	}
	if extra := len(before) - transcriptKept; extra > 0 {
		before = before[extra:]
	}
	out := Transcript{Message: target.message}
	for _, message := range before {
		out.Before = append(out.Before, shorten(message))
	}
	return &out, nil
}

// shorten is a copy of message whose markdown parts are cut.
func shorten(message *RoomMessage) *RoomMessage {
	short := proto.Clone(message).(*RoomMessage)
	for _, part := range short.GetParts() {
		if text := part.GetMarkdown(); len(text) > transcriptText {
			part.Part = &naviv1.Part_Markdown{Markdown: prompt.Truncate(text, transcriptText)}
		}
	}
	return short
}

// ErrorMessageDeleted is the type of the application error of an edit or a
// delete of a message that was deleted.
const ErrorMessageDeleted = "MessageDeleted"

// posted is a message of a thread with what happened to it since.
type posted struct {
	message *RoomMessage
	// seq is the sequence of the event that posted it.
	seq     uint64
	deleted bool
	// reactions are the emoji on it, in the order of their first use.
	reactions []*Reaction
}

// shown is the message as a reader gets it: with its reactions folded in.
func (p *posted) shown() *RoomMessage {
	if len(p.reactions) == 0 {
		return p.message
	}
	message := proto.Clone(p.message).(*RoomMessage)
	for _, reaction := range p.reactions {
		message.Reactions = append(message.Reactions, proto.Clone(reaction).(*Reaction))
	}
	return message
}

// react puts a login's emoji on the message, or takes it off. An emoji a
// login has put already stays one, and one that is not there stays absent.
func (p *posted) react(emoji, login string, added bool) {
	index := slices.IndexFunc(p.reactions, func(reaction *Reaction) bool { return reaction.Emoji == emoji })
	if index < 0 {
		if added {
			p.reactions = append(p.reactions, &Reaction{Emoji: emoji, Logins: []string{login}})
		}
		return
	}
	reaction := p.reactions[index]
	has := slices.IndexFunc(reaction.Logins, func(known string) bool { return strings.EqualFold(known, login) })
	switch {
	case added && has < 0:
		reaction.Logins = append(reaction.Logins, login)
	case !added && has >= 0:
		reaction.Logins = slices.Delete(reaction.Logins, has, has+1)
		if len(reaction.Logins) == 0 {
			p.reactions = slices.Delete(p.reactions, index, index+1)
		}
	}
}

// threadFold folds the events of a room into one thread's messages, in the order
// they were posted: an edit replaces a message's parts and a delete removes
// it.
type threadFold struct {
	thread   string
	messages []*posted
	byID     map[string]*posted
	// running are the turn_started event of the turn that runs and the latest
	// turn_progress event of it.
	running []*RoomEvent
}

func newThreadFold(thread string) *threadFold {
	return &threadFold{thread: thread, byID: map[string]*posted{}}
}

func (f *threadFold) apply(seq uint64, event *RoomEvent) {
	if event.GetThread() != f.thread {
		return
	}
	switch {
	case event.GetMessagePosted() != nil:
		message := event.GetMessagePosted()
		if _, ok := f.byID[message.Id]; ok {
			return
		}
		entry := &posted{message: message, seq: seq}
		f.messages = append(f.messages, entry)
		f.byID[message.Id] = entry
	case event.GetMessageEdited() != nil:
		edit := event.GetMessageEdited()
		if entry := f.byID[edit.Message]; entry != nil && !entry.deleted {
			entry.message = proto.Clone(entry.message).(*RoomMessage)
			entry.message.Parts, entry.message.Edited = edit.Parts, edit.Edited
		}
	case event.GetMessageDeleted() != nil:
		if entry := f.byID[event.GetMessageDeleted().Message]; entry != nil {
			entry.deleted = true
		}
	case event.GetReactionAdded() != nil || event.GetReactionRemoved() != nil:
		added := event.GetReactionAdded() != nil
		change := event.GetReactionAdded()
		if !added {
			change = event.GetReactionRemoved()
		}
		if entry := f.byID[change.Message]; entry != nil && !entry.deleted {
			entry.react(change.Emoji, change.Login, added)
		}
	case event.GetTurnStarted() != nil:
		f.running = []*RoomEvent{event}
	case event.GetTurnProgress() != nil:
		if len(f.running) > 0 && f.running[0].GetTurnStarted().GetTurn() == event.GetTurnProgress().Turn {
			f.running = []*RoomEvent{f.running[0], event}
		}
	case event.GetTurnEnded() != nil:
		f.running = nil
	}
}

func (l *Log) fold(ctx context.Context, room, thread string) (*threadFold, error) {
	fold := newThreadFold(thread)
	err := l.rooms.Scan(ctx, room, func(entry stream.Entry) error {
		event, err := decode(entry)
		if err != nil {
			return err
		}
		fold.apply(entry.Seq, event)
		return nil
	})
	return fold, err
}

const (
	// DefaultPage and MaxPage are how many messages Messages returns when the
	// caller asks for none, and the most it returns.
	DefaultPage = 50
	MaxPage     = 200
)

// Page is a page of a thread's messages.
type Page struct {
	// Messages are oldest first.
	Messages []*RoomMessage
	// Next is the cursor of the next older page, 0 when there is none.
	Next uint64
	// Cursor is the newest stream sequence at the time the page was read: a
	// reader of the log after it misses nothing that came after the page.
	Cursor uint64
	// Running are the events of the turn that runs, if one does: its
	// turn_started and its latest turn_progress.
	Running []*RoomEvent
}

// Messages returns a page of one thread's messages, oldest first, as they
// stand now (edited, and with the deleted ones left out). before is the
// cursor: only messages posted before that stream sequence are returned, and
// 0 starts at the newest. The page is read from the room's whole log, so its
// cost grows with the room: an index over the log would replace this.
func (l *Log) Messages(ctx context.Context, room, thread string, before uint64, limit int) (*Page, error) {
	if limit <= 0 {
		limit = DefaultPage
	}
	limit = min(limit, MaxPage)
	cursor, err := l.Newest(ctx)
	if err != nil {
		return nil, err
	}
	fold, err := l.fold(ctx, room, thread)
	if err != nil {
		return nil, err
	}
	page := &Page{Cursor: cursor, Running: fold.running}
	var kept []*posted
	for _, entry := range fold.messages {
		if !entry.deleted && (before == 0 || entry.seq < before) {
			kept = append(kept, entry)
		}
	}
	if extra := len(kept) - limit; extra > 0 {
		page.Next = kept[extra].seq
		kept = kept[extra:]
	}
	for _, entry := range kept {
		page.Messages = append(page.Messages, entry.shown())
	}
	return page, nil
}

// MessageRequest is the input of ActivityMessage.
type MessageRequest struct {
	Room    string `json:"room"`
	Thread  string `json:"thread"`
	Message string `json:"message"`
}

// message is one message of a thread as it stands now.
func (l *Log) message(ctx context.Context, request MessageRequest) (*RoomMessage, error) {
	fold, err := l.fold(ctx, request.Room, request.Thread)
	if err != nil {
		return nil, err
	}
	entry := fold.byID[request.Message]
	switch {
	case entry == nil:
		return nil, temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("thread %s of room %s has no message %s", request.Thread, request.Room, request.Message), ErrorMessageNotFound, nil)
	case entry.deleted:
		return nil, temporal.NewNonRetryableApplicationError(fmt.Sprintf("message %s was deleted", request.Message), ErrorMessageDeleted, nil)
	}
	return entry.message, nil
}

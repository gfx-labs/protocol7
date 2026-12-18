package room

import (
	"context"
	"errors"
	"fmt"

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

// transcript reads the room's log for the thread's messages up to a message.
func (l *Log) transcript(ctx context.Context, request TranscriptRequest) (*Transcript, error) {
	var found *RoomMessage
	var before []*RoomMessage
	err := l.rooms.Scan(ctx, request.Room, func(entry stream.Entry) error {
		if found != nil {
			return nil
		}
		event, err := decode(entry)
		if err != nil {
			return err
		}
		message := event.GetMessagePosted()
		if message == nil || message.GetThread() != request.Thread {
			return nil
		}
		if message.GetId() == request.Message {
			found = message
			return nil
		}
		before = append(before, message)
		return nil
	})
	if err != nil {
		return nil, err
	}
	if found == nil {
		return nil, temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("thread %s of room %s has no message %s", request.Thread, request.Room, request.Message), ErrorMessageNotFound, nil)
	}
	if extra := len(before) - transcriptKept; extra > 0 {
		before = before[extra:]
	}
	out := Transcript{Message: found}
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

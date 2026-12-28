package stream

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

const (
	// RoomsName is the JetStream stream that holds the events of rooms.
	RoomsName = "p7-rooms"
	// roomSubjects matches the subject of every room.
	roomSubjects = "p7.room.*.events"
	// seenKept is how many event IDs a reader remembers to drop a repeat.
	seenKept = 4096
)

// RoomSubject is the subject of one room's events. A room ID is one subject
// token: it holds no dot, space or wildcard.
func RoomSubject(room string) string { return "p7.room." + room + ".events" }

// validRoom reports whether room is one subject token.
func validRoom(room string) bool {
	return room != "" && !strings.ContainsAny(room, ".*> \t\r\n")
}

// Rooms is a connection to the stream of room events. The stream holds each
// room's events on a subject of its own, with file storage and no age limit:
// the log is the record of the room. The sequence of an event in the stream is
// the cursor of a reader.
type Rooms struct {
	url        string
	connection *nats.Conn
	jetstream  jetstream.JetStream
	stream     jetstream.Stream
	// DuplicateWindow is how long the server remembers event IDs and drops a
	// publish that repeats one. Zero is ten minutes. Set it before Connect.
	DuplicateWindow time.Duration
}

// NewRooms returns a room stream on the NATS server at url. It is not
// connected: call Connect before any other method.
func NewRooms(url string) *Rooms { return &Rooms{url: url} }

var errRoomsNotConnected = errors.New("the room event stream is not connected")

// Connect dials NATS and creates the stream if it does not exist.
func (r *Rooms) Connect(ctx context.Context) error {
	connection, js, err := dial(r.url)
	if err != nil {
		return err
	}
	window := r.DuplicateWindow
	if window <= 0 {
		window = duplicateWindow
	}
	created, err := js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name:       RoomsName,
		Subjects:   []string{roomSubjects},
		Storage:    jetstream.FileStorage,
		Retention:  jetstream.LimitsPolicy,
		Duplicates: window,
	})
	if err != nil {
		connection.Close()
		return fmt.Errorf("create stream %s: %w", RoomsName, err)
	}
	r.connection, r.jetstream, r.stream = connection, js, created
	return nil
}

// Close ends the connection. Closing a stream that never connected does
// nothing.
func (r *Rooms) Close() {
	if r.connection != nil {
		r.connection.Close()
	}
}

// Publish adds one event of a room and returns its sequence in the stream.
// The event ID is the message ID, so an event published again within the
// duplicate window is stored once and the first sequence is returned.
func (r *Rooms) Publish(ctx context.Context, room, id string, data []byte) (uint64, error) {
	if r.stream == nil {
		return 0, errRoomsNotConnected
	}
	if !validRoom(room) {
		return 0, fmt.Errorf("publish event %s: %q is not a room ID", id, room)
	}
	if id == "" {
		return 0, errors.New("publish event: an event ID is required")
	}
	ack, err := r.jetstream.Publish(ctx, RoomSubject(room), data, jetstream.WithMsgID(id))
	if err != nil {
		return 0, fmt.Errorf("publish event %s of room %s: %w", id, room, err)
	}
	return ack.Sequence, nil
}

// Entry is one event as it is in the stream.
type Entry struct {
	// Seq is the sequence in the stream, the cursor to resume from.
	Seq  uint64
	ID   string
	Data []byte
}

// LastSeq is the sequence of the newest event of any room, or 0 if the stream
// is empty.
func (r *Rooms) LastSeq(ctx context.Context) (uint64, error) {
	if r.stream == nil {
		return 0, errRoomsNotConnected
	}
	info, err := r.stream.Info(ctx)
	if err != nil {
		return 0, fmt.Errorf("read the room stream: %w", err)
	}
	return info.State.LastSeq, nil
}

// Read calls handle for every event of the given rooms (every room when there
// are none) whose sequence is greater than after, in order, and then for each
// new event as it arrives, until ctx ends or handle returns an error. After 0
// starts at the first event. An event whose ID the reader has already passed
// on, which the server stored twice after it forgot the ID, is dropped.
func (r *Rooms) Read(ctx context.Context, rooms []string, after uint64, handle func(Entry) error) error {
	return r.read(ctx, rooms, after, func(entry Entry, repeat bool) error {
		if repeat {
			return nil
		}
		return handle(entry)
	})
}

// read is Read that also passes the events it would drop, marked as repeats.
func (r *Rooms) read(ctx context.Context, rooms []string, after uint64, handle func(entry Entry, repeat bool) error) error {
	if r.stream == nil {
		return errRoomsNotConnected
	}
	filter := []string{roomSubjects}
	if len(rooms) > 0 {
		filter = filter[:0]
		for _, room := range rooms {
			if !validRoom(room) {
				return fmt.Errorf("read rooms: %q is not a room ID", room)
			}
			filter = append(filter, RoomSubject(room))
		}
	}
	config := jetstream.OrderedConsumerConfig{FilterSubjects: filter, DeliverPolicy: jetstream.DeliverAllPolicy}
	if after > 0 {
		config.DeliverPolicy, config.OptStartSeq = jetstream.DeliverByStartSequencePolicy, after+1
	}
	consumer, err := r.jetstream.OrderedConsumer(ctx, RoomsName, config)
	if err != nil {
		return fmt.Errorf("read rooms: %w", err)
	}
	messages, err := consumer.Messages()
	if err != nil {
		return fmt.Errorf("read rooms: %w", err)
	}
	stop := context.AfterFunc(ctx, messages.Stop)
	defer stop()
	defer messages.Stop()

	seen := newSeen(seenKept)
	for {
		message, err := messages.Next()
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, jetstream.ErrMsgIteratorClosed) {
				return nil
			}
			return fmt.Errorf("read rooms: %w", err)
		}
		metadata, err := message.Metadata()
		if err != nil {
			return fmt.Errorf("read rooms: %w", err)
		}
		if metadata.Sequence.Stream <= after {
			continue
		}
		id := message.Headers().Get(nats.MsgIdHdr)
		repeat := id != "" && !seen.add(id)
		if err := handle(Entry{Seq: metadata.Sequence.Stream, ID: id, Data: message.Data()}, repeat); err != nil {
			return err
		}
	}
}

// errScanned ends a Scan at the last event it set out to read.
var errScanned = errors.New("scanned")

// Scan calls handle for every event of one room that is in the stream now, in
// order, and returns. Events published while it runs may or may not be passed.
func (r *Rooms) Scan(ctx context.Context, room string, handle func(Entry) error) error {
	if r.stream == nil {
		return errRoomsNotConnected
	}
	if !validRoom(room) {
		return fmt.Errorf("scan room: %q is not a room ID", room)
	}
	last, err := r.stream.GetLastMsgForSubject(ctx, RoomSubject(room))
	if errors.Is(err, jetstream.ErrMsgNotFound) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("scan room %s: %w", room, err)
	}
	end := last.Sequence
	err = r.read(ctx, []string{room}, 0, func(entry Entry, repeat bool) error {
		if !repeat {
			if err := handle(entry); err != nil {
				return err
			}
		}
		if entry.Seq >= end {
			return errScanned
		}
		return nil
	})
	if errors.Is(err, errScanned) {
		return nil
	}
	return err
}

// seen remembers the last IDs it was given.
type seen struct {
	set   map[string]struct{}
	order []string
	next  int
}

func newSeen(size int) *seen {
	return &seen{set: make(map[string]struct{}, size), order: make([]string, 0, size)}
}

// add records id and reports false when it was already there.
func (s *seen) add(id string) bool {
	if _, ok := s.set[id]; ok {
		return false
	}
	if len(s.order) < cap(s.order) {
		s.order = append(s.order, id)
	} else {
		delete(s.set, s.order[s.next])
		s.order[s.next] = id
		s.next = (s.next + 1) % len(s.order)
	}
	s.set[id] = struct{}{}
	return true
}

// TypingSubject is the core NATS subject of one room's ephemeral signals, such
// as who is typing. It is outside the subjects of the p7-rooms stream, so
// nothing published on it is stored.
func TypingSubject(room string) string { return "p7.room." + room + ".typing" }

// typingSubjects matches the typing subject of every room.
const typingSubjects = "p7.room.*.typing"

// PublishTyping sends one ephemeral signal of a room on core NATS. It is kept
// nowhere: a reader that is not subscribed now does not get it. It returns when
// the signal is handed to the connection.
func (r *Rooms) PublishTyping(room string, data []byte) error {
	if r.connection == nil {
		return errRoomsNotConnected
	}
	if !validRoom(room) {
		return fmt.Errorf("publish typing: %q is not a room ID", room)
	}
	return r.connection.Publish(TypingSubject(room), data)
}

// WatchTyping calls handle with the room and the payload of each ephemeral
// signal of the given rooms (every room when there are none) from now on, until
// ctx ends. It is called one signal at a time.
func (r *Rooms) WatchTyping(ctx context.Context, rooms []string, handle func(room string, data []byte)) error {
	if r.connection == nil {
		return errRoomsNotConnected
	}
	subjects := []string{typingSubjects}
	if len(rooms) > 0 {
		subjects = subjects[:0]
		for _, room := range rooms {
			if !validRoom(room) {
				return fmt.Errorf("watch typing: %q is not a room ID", room)
			}
			subjects = append(subjects, TypingSubject(room))
		}
	}
	signals := make(chan *nats.Msg, 256)
	for _, subject := range subjects {
		// A reader that falls behind loses signals: they are worth nothing
		// late.
		subscription, err := r.connection.ChanSubscribe(subject, signals)
		if err != nil {
			return fmt.Errorf("watch typing: %w", err)
		}
		defer func() { _ = subscription.Unsubscribe() }()
	}
	for {
		select {
		case <-ctx.Done():
			return nil
		case message := <-signals:
			// p7.room.<room>.typing
			parts := strings.Split(message.Subject, ".")
			if len(parts) == 4 {
				handle(parts[2], message.Data)
			}
		}
	}
}

package stream_test

import (
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/gfx-labs/protocol7/pkg/transport/stream"
)

// A reader gets the events of its rooms after a cursor, each ID once, also
// when the server stored one twice after it forgot the ID, and then the events
// published while it reads.
func TestARoomReaderResumesFromACursorAndDropsRepeatedIDs(t *testing.T) {
	server, err := stream.NewEmbedded("127.0.0.1", -1, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := server.Start(); err != nil {
		t.Fatal(err)
	}
	defer server.Stop()
	rooms := stream.NewRooms(server.URL())
	rooms.DuplicateWindow = 100 * time.Millisecond
	if err := rooms.Connect(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer rooms.Close()

	publish := func(room, id string) uint64 {
		t.Helper()
		seq, err := rooms.Publish(t.Context(), room, id, []byte(id))
		if err != nil {
			t.Fatal(err)
		}
		return seq
	}
	first := publish("a", "e1")
	if again := publish("a", "e1"); again != first {
		t.Errorf("an event published twice within the window got sequences %d and %d, want one", first, again)
	}
	publish("b", "e2")
	publish("a", "e3")
	time.Sleep(300 * time.Millisecond)
	publish("a", "e3") // stored again: the server forgot the ID
	publish("a", "e4")

	read := func(names []string, after uint64) []string {
		t.Helper()
		done := errors.New("done")
		var got []string
		err := rooms.Read(t.Context(), names, after, func(entry stream.Entry) error {
			got = append(got, string(entry.Data))
			if string(entry.Data) == "e4" {
				return done
			}
			return nil
		})
		if !errors.Is(err, done) {
			t.Fatal(err)
		}
		return got
	}
	if got, want := read([]string{"a"}, 0), []string{"e1", "e3", "e4"}; !slices.Equal(got, want) {
		t.Errorf("room a from the start: %v, want %v", got, want)
	}
	if got, want := read([]string{"a"}, first), []string{"e3", "e4"}; !slices.Equal(got, want) {
		t.Errorf("room a after %d: %v, want %v", first, got, want)
	}
	if got, want := read(nil, first), []string{"e2", "e3", "e4"}; !slices.Equal(got, want) {
		t.Errorf("every room after %d: %v, want %v", first, got, want)
	}

	// An event published while a reader waits reaches it.
	last, err := rooms.LastSeq(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		time.Sleep(200 * time.Millisecond)
		publish("a", "e5")
	}()
	done := errors.New("done")
	var got []string
	err = rooms.Read(t.Context(), []string{"a"}, last, func(entry stream.Entry) error {
		got = append(got, string(entry.Data))
		return done
	})
	if !errors.Is(err, done) || !slices.Equal(got, []string{"e5"}) {
		t.Errorf("a reader at the end got %v, %v, want e5", got, err)
	}
}

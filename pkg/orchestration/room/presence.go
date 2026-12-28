package room

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/timestamppb"

	naviv1 "github.com/gfx-labs/protocol7/pkg/transport/naviapi/navi/v1"
)

const (
	// TypingFor is how long a typing signal counts. A client that is still
	// typing sends another within it, every few seconds.
	TypingFor = 6 * time.Second
	// ActiveFor is how long a member who posted or typed is one of the room's
	// recently active members.
	ActiveFor = 2 * time.Minute
)

// Typing tells the room that a member is typing, in a thread or in the room's
// timeline when thread is empty. It is not an event of the log and goes through
// no workflow: it is one message on core NATS that a reader of the room
// (WatchTyping) sees if it is subscribed now. It has no history.
func (l *Log) Typing(room, thread, login string) error {
	if room == "" || login == "" {
		return errors.New("typing: a room and a login are required")
	}
	data, err := protojson.Marshal(&PresentMember{Login: login, Thread: thread, Typing: true, Active: timestamppb.Now()})
	if err != nil {
		return fmt.Errorf("encode typing: %w", err)
	}
	return l.rooms.PublishTyping(room, data)
}

// WatchTyping calls handle for each typing signal of the given rooms (every
// room when there are none) from now on, until ctx ends.
func (l *Log) WatchTyping(ctx context.Context, rooms []string, handle func(room string, who *PresentMember)) error {
	return l.rooms.WatchTyping(ctx, rooms, func(room string, data []byte) {
		who := &PresentMember{}
		if err := (protojson.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(data, who); err != nil || who.Login == "" {
			return
		}
		handle(room, who)
	})
}

// Presence tracks which members of rooms were active lately, as one reader of
// the log sees it: from the messages it passes on and the typing signals it
// watches. It keeps no history and is safe for concurrent use.
type Presence struct {
	mutex sync.Mutex
	// seen is the last activity of each member, by room and login.
	seen map[string]map[string]*PresentMember
}

// NewPresence returns a tracker that knows nobody.
func NewPresence() *Presence { return &Presence{seen: map[string]map[string]*PresentMember{}} }

// Typing records a typing signal at the time it carries.
func (p *Presence) Typing(room string, who *PresentMember) {
	p.record(room, who.Login, who.Thread, who.Active.AsTime(), true)
}

// Event records what an event of the log says of who is active: a message of
// a person is activity at its time, and ends their typing.
func (p *Presence) Event(event *RoomEvent) {
	message := event.GetMessagePosted()
	if message == nil || message.GetAuthor().GetKind() != AuthorHuman || message.GetAuthor().GetLogin() == "" {
		return
	}
	at := message.GetTime().AsTime()
	if message.GetTime() == nil {
		at = event.GetTime().AsTime()
	}
	p.record(event.GetRoom(), message.Author.Login, message.Thread, at, false)
}

func (p *Presence) record(room, login, thread string, at time.Time, typing bool) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	members := p.seen[room]
	if members == nil {
		members = map[string]*PresentMember{}
		p.seen[room] = members
	}
	key := strings.ToLower(login)
	known := members[key]
	if known != nil && known.Active.AsTime().After(at) {
		// An older signal, passed on after a newer one.
		return
	}
	members[key] = &PresentMember{Login: login, Active: timestamppb.New(at), Typing: typing, Thread: thread}
}

// Snapshot is who was active in a room within ActiveFor of now, the most
// recent first. A member whose last typing is older than TypingFor is not
// typing. A room nobody was active in has no members.
func (p *Presence) Snapshot(room string, now time.Time) *naviv1.Presence {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	snapshot := &naviv1.Presence{Room: room}
	for key, member := range p.seen[room] {
		age := now.Sub(member.Active.AsTime())
		if age > ActiveFor {
			delete(p.seen[room], key)
			continue
		}
		present := &PresentMember{Login: member.Login, Active: member.Active, Typing: member.Typing && age <= TypingFor}
		if present.Typing {
			present.Thread = member.Thread
		}
		snapshot.Members = append(snapshot.Members, present)
	}
	slices.SortFunc(snapshot.Members, func(a, b *PresentMember) int {
		if c := b.Active.AsTime().Compare(a.Active.AsTime()); c != 0 {
			return c
		}
		return strings.Compare(a.Login, b.Login)
	})
	return snapshot
}

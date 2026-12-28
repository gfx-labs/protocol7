package room

import (
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	// activityKept is how many message times a thread keeps in the room's
	// index to count what a member has not read. It is also the most an
	// unread count of a thread says.
	activityKept = 100
	// participantsKept is how many logins a thread's summary names.
	participantsKept = 8
)

// readOf is the member's read state in the room, made when there is none. A
// member the room first counts for has read what came before: since is just
// before at, so that the message at at is the first unread one.
func readOf(state *RoomState, login string, at time.Time) *MemberRead {
	for _, read := range state.Reads {
		if strings.EqualFold(read.Login, login) {
			return read
		}
	}
	read := &MemberRead{Login: login, Since: timestamppb.New(at.Add(-time.Nanosecond))}
	state.Reads = append(state.Reads, read)
	return read
}

// findRead is the member's read state, or nil.
func findRead(state *RoomState, login string) *MemberRead {
	for _, read := range state.Reads {
		if strings.EqualFold(read.Login, login) {
			return read
		}
	}
	return nil
}

// ensureReads gives every member a read state, so that what they have not
// read counts from at. Rooms from before read state have none until their
// next post.
func ensureReads(state *RoomState, at time.Time) {
	for _, member := range state.Members {
		readOf(state, member.Login, at)
	}
}

// forgetMembers drops the read state and the preferences of logins who are no
// longer members.
func forgetMembers(state *RoomState) {
	isMember := func(login string) bool {
		return slices.ContainsFunc(state.Members, func(member *Member) bool { return strings.EqualFold(member.Login, login) })
	}
	state.Reads = slices.DeleteFunc(state.Reads, func(read *MemberRead) bool { return !isMember(read.Login) })
	state.Preferences = slices.DeleteFunc(state.Preferences, func(chosen *MemberPreferences) bool { return !isMember(chosen.Login) })
}

// later is the later of two times, where the zero time is the earliest.
func later(a *timestamppb.Timestamp, b time.Time) *timestamppb.Timestamp {
	if a != nil && !a.AsTime().Before(b) {
		return a
	}
	return timestamppb.New(b)
}

// advance moves a member's cursor in a thread, or in the timeline when thread
// is empty, to at, if that is further than it was.
func advance(state *RoomState, login, thread string, at time.Time) {
	read := readOf(state, login, at)
	if since := read.Since.AsTime(); at.Before(since) {
		at = since
	}
	if thread == "" {
		read.Timeline = later(read.Timeline, at)
		return
	}
	for _, seen := range read.Threads {
		if seen.Thread == thread {
			seen.Read = later(seen.Read, at)
			return
		}
	}
	read.Threads = append(read.Threads, &ThreadRead{Thread: thread, Read: timestamppb.New(at)})
}

// note adds a message to a thread's summary in the room's index: its
// participants, its replies and the times that unread counts are made of. A
// root is not a reply. login is empty for the agent, who is no participant.
func note(ref *ThreadRef, at time.Time, login string, reply bool) {
	if login != "" {
		ref.Participants = slices.DeleteFunc(ref.Participants, func(known string) bool { return strings.EqualFold(known, login) })
		ref.Participants = slices.Insert(ref.Participants, 0, login)
		if extra := len(ref.Participants) - participantsKept; extra > 0 {
			ref.Participants = ref.Participants[:participantsKept]
		}
	}
	if !reply {
		return
	}
	ref.ReplyCount++
	ref.LastReplyAt = timestamppb.New(at)
	ref.Activity = append(ref.Activity, at.UnixNano())
	if extra := len(ref.Activity) - activityKept; extra > 0 {
		ref.Activity = ref.Activity[extra:]
	}
}

// unforget undoes note's count of a reply that was deleted. The participants
// stay: they did post.
func unforget(ref *ThreadRef, at time.Time) {
	if ref.ReplyCount > 0 {
		ref.ReplyCount--
	}
	if index := slices.Index(ref.Activity, at.UnixNano()); index >= 0 {
		ref.Activity = slices.Delete(ref.Activity, index, index+1)
	}
}

// UnreadOf is what a member has not read in the room: the threads opened since
// they last marked the timeline read, and the replies of each thread since
// they last marked it read. A member the room has no read state for, such as
// an admin who is no member, has none.
func UnreadOf(state *RoomState, login string) *Unread {
	unread := &Unread{}
	read := findRead(state, login)
	if read == nil {
		return unread
	}
	timeline := read.Since.AsTime()
	if read.Timeline != nil {
		timeline = read.Timeline.AsTime()
	}
	cursors := map[string]time.Time{}
	for _, seen := range read.Threads {
		cursors[seen.Thread] = seen.Read.AsTime()
	}
	for _, ref := range state.Threads {
		if ref.Created.AsTime().After(timeline) {
			unread.Timeline++
		}
		cursor, ok := cursors[ref.Id]
		if !ok {
			cursor = read.Since.AsTime()
		}
		count := int32(0)
		for _, at := range ref.Activity {
			if time.Unix(0, at).After(cursor) {
				count++
			}
		}
		if count > 0 {
			if unread.Threads == nil {
				unread.Threads = map[string]int32{}
			}
			unread.Threads[ref.Id] = count
		}
		unread.Total += count
	}
	unread.Total += unread.Timeline
	return unread
}

// View is the room as one member may read it: without the read state and the
// preferences of the members and the thread activity that unread is counted
// from, and with what that member has not read (PreferencesOf has their own). The room workflow's own state holds both.
func View(state *RoomState, login string) (*RoomState, *Unread) {
	unread := UnreadOf(state, login)
	view := proto.Clone(state).(*RoomState)
	view.Reads, view.Preferences = nil, nil
	for _, ref := range view.Threads {
		ref.Activity = nil
	}
	return view, unread
}

// Package room holds the workflows of rooms and threads: a room is a
// long-lived conversation that several people share with one agent, a message
// in it opens a thread, and each thread owns one agent session that answers
// its messages. docs/rooms.md describes the model.
//
// The messages themselves are not kept in the workflows. Every change is an
// event on the room's subject of the p7-rooms JetStream stream
// (pkg/transport/stream), and the workflows hold only what they decide on.
//
// The package holds no prompt text. An app gives Register the words the agent
// reads, its tools, its session template and its permission handler (Options).
package room

import (
	"slices"
	"strings"

	naviv1 "github.com/gfx-labs/protocol7/pkg/transport/naviapi/navi/v1"
)

// The payloads of the workflows and the events are the navi.v1 messages that
// RoomService serves, so the API and the workflows cannot drift apart.
type (
	RoomState      = naviv1.RoomState
	ThreadState    = naviv1.ThreadState
	RoomEvent      = naviv1.RoomEvent
	RoomMessage    = naviv1.RoomMessage
	RoomSettings   = naviv1.RoomSettings
	Member         = naviv1.Member
	Binding        = naviv1.Binding
	Author         = naviv1.Author
	Part           = naviv1.Part
	Role           = naviv1.Role
	Exchange       = naviv1.Exchange
	Inbound        = naviv1.Inbound
	Receipt        = naviv1.Receipt
	ThreadRef      = naviv1.ThreadRef
	ThreadOrigin   = naviv1.ThreadOrigin
	ExternalRef    = naviv1.ExternalRef
	Reaction       = naviv1.Reaction
	MemberRead     = naviv1.MemberRead
	ThreadRead     = naviv1.ThreadRead
	Unread         = naviv1.Unread
	PresentMember  = naviv1.PresentMember
	ThreadActivity = naviv1.ThreadActivity

	PostMessageRequest          = naviv1.PostMessageRequest
	PostMessageResponse         = naviv1.PostMessageResponse
	EditMessageRequest          = naviv1.EditMessageRequest
	DeleteMessageRequest        = naviv1.DeleteMessageRequest
	ForkThreadRequest           = naviv1.ForkThreadRequest
	ForkThreadResponse          = naviv1.ForkThreadResponse
	UpdateRoomRequest           = naviv1.UpdateRoomRequest
	StopTurnRequest             = naviv1.StopTurnRequest
	AddReactionRequest          = naviv1.AddReactionRequest
	RemoveReactionRequest       = naviv1.RemoveReactionRequest
	MarkReadRequest             = naviv1.MarkReadRequest
	SetMemberPreferencesRequest = naviv1.SetMemberPreferencesRequest
	MemberPreferences           = naviv1.MemberPreferences
)

// When the agent answers, and what it is doing.
const (
	AgentRepliesAll     = naviv1.AgentReplies_AGENT_REPLIES_ALL
	AgentRepliesMention = naviv1.AgentReplies_AGENT_REPLIES_MENTION
	AgentRepliesOff     = naviv1.AgentReplies_AGENT_REPLIES_OFF

	AgentIdle    = naviv1.AgentState_AGENT_STATE_IDLE
	AgentWorking = naviv1.AgentState_AGENT_STATE_WORKING
	AgentFailed  = naviv1.AgentState_AGENT_STATE_FAILED
)

// Roles of a member.
const (
	RoleOwner  = naviv1.Role_ROLE_OWNER
	RoleMember = naviv1.Role_ROLE_MEMBER
	RoleViewer = naviv1.Role_ROLE_VIEWER
)

// Kinds of author.
const (
	AuthorHuman = naviv1.AuthorKind_AUTHOR_KIND_HUMAN
	AuthorGuest = naviv1.AuthorKind_AUTHOR_KIND_GUEST
	AuthorAgent = naviv1.AuthorKind_AUTHOR_KIND_AGENT
)

// Names of the workflows, to register them under and to start them by.
const (
	RoomWorkflowName   = "p7.Room"
	ThreadWorkflowName = "p7.Thread"
)

// Names of the room's updates, and of the room's and thread's query and
// signals.
const (
	// UpdatePost posts a message in the room or in a thread. It takes a
	// PostMessageRequest and returns a PostMessageResponse once the message
	// is in the log and queued for its thread, not when the reply is done.
	UpdatePost = "post"
	// UpdateFork opens a thread from a message of another. It takes a
	// ForkThreadRequest and returns a ForkThreadResponse.
	UpdateFork = "fork"
	// UpdateRoom changes the room's settings, members and bindings. It takes
	// an UpdateRoomRequest and returns the RoomState.
	UpdateRoom = "update-room"
	// UpdateStop stops the turn of a thread. It takes a StopTurnRequest.
	UpdateStop = "stop"
	// UpdateEdit replaces the parts of a message (an EditMessageRequest), and
	// UpdateDelete removes one (a DeleteMessageRequest). A message that still
	// waits for its turn is changed in the thread's queue as well.
	UpdateEdit   = "edit-message"
	UpdateDelete = "delete-message"
	// UpdateAddReaction puts a member's reaction on a message (an
	// AddReactionRequest), and UpdateRemoveReaction takes it off (a
	// RemoveReactionRequest).
	UpdateAddReaction    = "add-reaction"
	UpdateRemoveReaction = "remove-reaction"
	// UpdatePreferences changes the caller's preferences in the room. It takes
	// a SetMemberPreferencesRequest and returns the member's MemberPreferences.
	UpdatePreferences = "set-preferences"
	// UpdateRead moves a member's read cursor. It takes a MarkReadRequest and
	// returns the member's Unread in the room.
	UpdateRead = "mark-read"
	// QueryRoom returns the RoomState, and QueryThread the ThreadState.
	QueryRoom   = "room"
	QueryThread = "thread"
	// SignalInbound hands a message to a thread (an Inbound), and SignalStop
	// stops its turn (a StopTurnRequest). The room sends both.
	SignalInbound = "inbound"
	SignalStop    = "stop"
	// SignalEdit and SignalDelete tell a thread that a message changed (an
	// EditMessageRequest and a DeleteMessageRequest).
	SignalEdit   = "edit"
	SignalDelete = "delete"
	// SignalNotify gives a thread a message from the workflow that works for
	// it (a Notice). It is in the log and the agent answers it, as Notify does.
	SignalNotify = "notify"
	// SignalThread tells the room what a thread's agent does (a
	// ThreadActivity). A thread sends it when a turn starts and when it ends.
	SignalThread = "thread-activity"
)

// Names of the activities Register registers.
const (
	ActivityPublish    = "p7.room.Publish"
	ActivityTranscript = "p7.room.Transcript"
	ActivityMessage    = "p7.room.Message"
	ActivityProgress   = "p7.room.Progress"
)

// RoomWorkflowID is the workflow ID of a room.
func RoomWorkflowID(room string) string { return "room/" + room }

// ThreadWorkflowID is the workflow ID of a thread, a child of its room.
func ThreadWorkflowID(room, thread string) string { return "room/" + room + "/thread/" + thread }

// Statuses of a thread.
const (
	StatusIdle    = "idle"
	StatusOpening = "opening"
	StatusRunning = "running"
	StatusClosing = "closing"
	StatusClosed  = "closed"
)

// Plain is the text of a message's parts: markdown as it is, a mention as
// @login, an attachment by its name and a choice by its label. It is what an
// app puts in a prompt when it has no use for the structure.
func Plain(message *RoomMessage) string {
	var lines []string
	for _, part := range message.GetParts() {
		switch {
		case part.GetMarkdown() != "":
			lines = append(lines, part.GetMarkdown())
		case part.GetMention() != nil:
			lines = append(lines, "@"+part.GetMention().GetLogin())
		case part.GetAttachment() != nil:
			lines = append(lines, part.GetAttachment().GetName())
		case part.GetChoice() != nil:
			lines = append(lines, part.GetChoice().GetLabel())
		}
	}
	return strings.Join(lines, "\n")
}

// Text is a message of plain markdown, as an agent's reply is.
func Text(text string) []*Part {
	return []*Part{{Part: &naviv1.Part_Markdown{Markdown: text}}}
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	return keys
}

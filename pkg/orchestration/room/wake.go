package room

import (
	"regexp"
	"slices"
	"strings"

	"google.golang.org/protobuf/proto"
)

// AgentHandle is the name a message mentions the agent by, whatever a room's
// own handle is: a Mention part with this login, or @agent in its markdown.
const AgentHandle = "agent"

// handles are the names that mention a room's agent.
func handles(settings *RoomSettings) []string {
	found := []string{AgentHandle}
	if handle := strings.ToLower(strings.TrimPrefix(strings.TrimSpace(settings.GetAgentHandle()), "@")); handle != "" && handle != AgentHandle {
		found = append(found, handle)
	}
	return found
}

// mentionsAgent says whether the parts of a message mention the agent: a
// Mention part with one of its names, or @name in the markdown.
func mentionsAgent(settings *RoomSettings, parts []*Part) bool {
	names := handles(settings)
	var quoted []string
	for _, name := range names {
		quoted = append(quoted, regexp.QuoteMeta(name))
	}
	// @name not inside a word or an address, and not the start of a longer
	// name.
	inText := regexp.MustCompile(`(?i)(?:^|[^\w@.-])@(?:` + strings.Join(quoted, "|") + `)(?:$|[^\w-])`)
	for _, part := range parts {
		if mention := part.GetMention(); mention != nil && isHandle(names, mention.GetLogin()) {
			return true
		}
		if text := part.GetMarkdown(); text != "" && inText.MatchString(text) {
			return true
		}
	}
	return false
}

func isHandle(names []string, login string) bool {
	login = strings.ToLower(strings.TrimPrefix(login, "@"))
	return slices.Contains(names, login)
}

// Default of a member's preference: a message that opens a thread needs its
// own mention. There is no preference for a message in a thread: the agent
// answers every one (see wakes), so auto_mention_thread is not read and a
// request that sets it changes nothing. The field stays, always reported as
// true, because a schema cannot drop a field in use.
const defaultAutoMentionRoom = false

// Preferences of a member of the room, with the defaults where they chose
// nothing. A person who is no member, a guest, has the defaults.
func preferencesOf(state *RoomState, login string) *MemberPreferences {
	chosen := &MemberPreferences{}
	for _, known := range state.GetPreferences() {
		if login != "" && strings.EqualFold(known.Login, login) {
			chosen = known
		}
	}
	return &MemberPreferences{
		Login:             login,
		AutoMentionRoom:   proto.Bool(orDefault(chosen.AutoMentionRoom, defaultAutoMentionRoom)),
		AutoMentionThread: proto.Bool(true),
	}
}

func orDefault(chosen *bool, fallback bool) bool {
	if chosen == nil {
		return fallback
	}
	return *chosen
}

// PreferencesOf is what a member chose for themselves in the room, with both
// values set: the default where they chose nothing.
func PreferencesOf(state *RoomState, login string) *MemberPreferences {
	return preferencesOf(state, login)
}

// wakes says whether a message calls for an answer from the room's agent. The
// rule is the same for every message and every way it comes in. A quiet message
// never calls for one, and nothing does in a room whose agent_replies is OFF.
// ref is nil for a message that opens a thread.
//
// A message in a thread always does, whether or not it mentions the agent and
// whether or not the root did: a thread is a conversation with the agent, and
// what was said in it before is the context of its answer. A message that opens
// a thread does when agent_replies is ALL (rooms from before the setting behave
// so), and in MENTION (the default of a new room) when it mentions the agent,
// explicitly (a Mention part or @agent) or because its author's auto_mention_room
// preference counts it as mentioning it.
func wakes(settings *RoomSettings, prefs *MemberPreferences, ref *ThreadRef, parts []*Part, quiet bool) bool {
	mode := settings.GetAgentReplies()
	if quiet || mode == AgentRepliesOff {
		return false
	}
	if ref != nil {
		return true
	}
	if prefs == nil {
		prefs = preferencesOf(nil, "")
	}
	return mode != AgentRepliesMention || prefs.GetAutoMentionRoom() || mentionsAgent(settings, parts)
}

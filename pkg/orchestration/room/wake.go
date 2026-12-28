package room

import (
	"regexp"
	"slices"
	"strings"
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

// wakes says whether a message calls for an answer from the room's agent. A
// quiet message never does. ref is nil for a message that opens a thread.
//
//   - A message in a thread always does: the agent answers everything said in
//     a thread, whether or not the message or the root mentions it.
//   - A message that opens a thread does in ALL, does only when it mentions the
//     agent in MENTION, and never in OFF.
//   - In OFF the agent answers nothing at all, in threads too.
//
// A room's setting is unset (ALL) for rooms from before it; the SDK's client
// gives a new room MENTION.
func wakes(settings *RoomSettings, ref *ThreadRef, parts []*Part, quiet bool) bool {
	mode := settings.GetAgentReplies()
	switch {
	case quiet || mode == AgentRepliesOff:
		return false
	case ref != nil:
		return true
	default:
		return mode != AgentRepliesMention || mentionsAgent(settings, parts)
	}
}

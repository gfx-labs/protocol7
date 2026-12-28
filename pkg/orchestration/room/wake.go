package room

import (
	"regexp"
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

// mentions says whether the parts of a message mention the agent, and whether
// they mention anyone else.
func mentions(settings *RoomSettings, parts []*Part) (agent, others bool) {
	names := handles(settings)
	var quoted []string
	for _, name := range names {
		quoted = append(quoted, regexp.QuoteMeta(name))
	}
	// @name not inside a word or an address, and not the start of a longer
	// name.
	inText := regexp.MustCompile(`(?i)(?:^|[^\w@.-])@(?:` + strings.Join(quoted, "|") + `)(?:$|[^\w-])`)
	for _, part := range parts {
		if mention := part.GetMention(); mention != nil {
			if isHandle(names, mention.GetLogin()) {
				agent = true
			} else if mention.GetLogin() != "" {
				others = true
			}
		}
		if text := part.GetMarkdown(); text != "" && inText.MatchString(text) {
			agent = true
		}
	}
	return agent, others
}

func isHandle(names []string, login string) bool {
	login = strings.ToLower(strings.TrimPrefix(login, "@"))
	for _, name := range names {
		if name == login {
			return true
		}
	}
	return false
}

// wakes says whether a message calls for an answer from the room's agent, by
// the room's setting, whether the agent has joined the thread, and what the
// message mentions. A quiet message never wakes it. ref is nil for a message
// that opens a thread.
//
//   - ALL (the default): every message that opens a thread wakes it, and so
//     does every message in a thread, except one that mentions only other
//     people.
//   - MENTION: a message wakes it when it mentions the agent, or is in a
//     thread the agent has joined (it was mentioned there before) and does not
//     mention only other people.
//   - OFF: none does.
func wakes(settings *RoomSettings, ref *ThreadRef, parts []*Part, quiet bool) bool {
	mode := settings.GetAgentReplies()
	if quiet || mode == AgentRepliesOff {
		return false
	}
	agent, others := mentions(settings, parts)
	switch {
	case ref == nil:
		return mode != AgentRepliesMention || agent
	case agent:
		return true
	case others:
		return false
	default:
		return mode != AgentRepliesMention || ref.GetAgentJoined()
	}
}

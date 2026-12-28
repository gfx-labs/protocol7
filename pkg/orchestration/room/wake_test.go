package room

import (
	"testing"

	naviv1 "github.com/gfx-labs/protocol7/pkg/transport/naviapi/navi/v1"
)

func mention(login string) *Part {
	return &Part{Part: &naviv1.Part_Mention{Mention: &naviv1.Mention{Login: login}}}
}

// wakes decides from the room's setting, whether the agent has joined the
// thread, and what the message mentions.
func TestWakes(t *testing.T) {
	agent, bob := mention("agent"), mention("bob")
	hello := Text("hello")[0]
	call := Text("could you look, @agent.")[0]
	tests := []struct {
		name   string
		mode   naviv1.AgentReplies
		joined *bool // nil: a message that opens a thread
		quiet  bool
		parts  []*Part
		want   bool
	}{
		{"all: a root", AgentRepliesAll, nil, false, []*Part{hello}, true},
		{"unset is all", 0, nil, false, []*Part{hello}, true},
		{"all: a root that mentions only a person", AgentRepliesAll, nil, false, []*Part{bob, hello}, true},
		{"all: a reply", AgentRepliesAll, ptr(false), false, []*Part{hello}, true},
		{"all: a reply that mentions only a person", AgentRepliesAll, ptr(true), false, []*Part{bob, hello}, false},
		{"all: a reply that mentions both", AgentRepliesAll, ptr(true), false, []*Part{bob, agent}, true},
		{"quiet never wakes", AgentRepliesAll, ptr(true), true, []*Part{agent}, false},
		{"mention: a root", AgentRepliesMention, nil, false, []*Part{hello}, false},
		{"mention: a root with a mention part", AgentRepliesMention, nil, false, []*Part{agent, hello}, true},
		{"mention: a root with @agent in the text", AgentRepliesMention, nil, false, []*Part{call}, true},
		{"mention: a quiet root", AgentRepliesMention, nil, true, []*Part{agent}, false},
		{"mention: a reply in a thread without the agent", AgentRepliesMention, ptr(false), false, []*Part{hello}, false},
		{"mention: a mention in it brings it in", AgentRepliesMention, ptr(false), false, []*Part{call}, true},
		{"mention: a reply once it is in", AgentRepliesMention, ptr(true), false, []*Part{hello}, true},
		{"mention: a reply to a person once it is in", AgentRepliesMention, ptr(true), false, []*Part{bob, hello}, false},
		{"mention: not the start of a longer name", AgentRepliesMention, nil, false, []*Part{Text("@agent-smith and me@agent.example")[0]}, false},
		{"off: a mention", AgentRepliesOff, nil, false, []*Part{agent}, false},
		{"off: a reply in a thread it joined", AgentRepliesOff, ptr(true), false, []*Part{agent}, false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var ref *ThreadRef
			if test.joined != nil {
				ref = &ThreadRef{AgentJoined: *test.joined}
			}
			if got := wakes(&RoomSettings{AgentReplies: test.mode}, ref, test.parts, test.quiet); got != test.want {
				t.Errorf("wakes = %v, want %v", got, test.want)
			}
		})
	}
}

// A room can name its agent besides "agent".
func TestAgentHandle(t *testing.T) {
	settings := &RoomSettings{AgentReplies: AgentRepliesMention, AgentHandle: "@Ada"}
	for text, want := range map[string]bool{"@ada help": true, "hey @ADA": true, "@agent help": true, "@adam": false, "ada": false} {
		if got := wakes(settings, nil, Text(text), false); got != want {
			t.Errorf("%q wakes = %v, want %v", text, got, want)
		}
	}
	if !wakes(settings, nil, []*Part{mention("ada")}, false) {
		t.Error("a mention part of the room's handle did not wake the agent")
	}
}

func ptr(b bool) *bool { return &b }

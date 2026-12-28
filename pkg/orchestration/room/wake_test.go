package room

import (
	"testing"

	naviv1 "github.com/gfx-labs/protocol7/pkg/transport/naviapi/navi/v1"
)

func mention(login string) *Part {
	return &Part{Part: &naviv1.Part_Mention{Mention: &naviv1.Mention{Login: login}}}
}

// A message that opens a thread wakes the agent by the room's setting. A
// message in a thread wakes it in every setting but OFF, whatever it mentions
// and whether or not the root did, unless it is quiet.
func TestWakes(t *testing.T) {
	agent, bob := mention("agent"), mention("bob")
	hello := Text("hello")[0]
	call := Text("could you look, @agent.")[0]
	tests := []struct {
		name   string
		mode   naviv1.AgentReplies
		thread bool
		quiet  bool
		parts  []*Part
		want   bool
	}{
		{"all: a root", AgentRepliesAll, false, false, []*Part{hello}, true},
		{"unset is all, as rooms from before the setting", 0, false, false, []*Part{hello}, true},
		{"all: a reply", AgentRepliesAll, true, false, []*Part{hello}, true},
		{"quiet never wakes", AgentRepliesAll, true, true, []*Part{agent}, false},
		{"mention: a root", AgentRepliesMention, false, false, []*Part{hello}, false},
		{"mention: a root that mentions only a person", AgentRepliesMention, false, false, []*Part{bob, hello}, false},
		{"mention: a root with a mention part", AgentRepliesMention, false, false, []*Part{agent, hello}, true},
		{"mention: a root with @agent in the text", AgentRepliesMention, false, false, []*Part{call}, true},
		{"mention: a quiet root", AgentRepliesMention, false, true, []*Part{agent}, false},
		{"mention: not the start of a longer name", AgentRepliesMention, false, false, []*Part{Text("@agent-smith and me@agent.example")[0]}, false},
		{"mention: a reply that mentions nobody", AgentRepliesMention, true, false, []*Part{hello}, true},
		{"mention: a reply that mentions only a person", AgentRepliesMention, true, false, []*Part{bob, hello}, true},
		{"mention: a quiet reply that mentions the agent", AgentRepliesMention, true, true, []*Part{agent}, false},
		{"off: a root that mentions the agent", AgentRepliesOff, false, false, []*Part{agent}, false},
		{"off: a reply that mentions the agent", AgentRepliesOff, true, false, []*Part{agent}, false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var ref *ThreadRef
			if test.thread {
				ref = &ThreadRef{}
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

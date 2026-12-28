package room

import (
	"testing"

	"google.golang.org/protobuf/proto"

	naviv1 "github.com/gfx-labs/protocol7/pkg/transport/naviapi/navi/v1"
)

func mention(login string) *Part {
	return &Part{Part: &naviv1.Part_Mention{Mention: &naviv1.Mention{Login: login}}}
}

// The agent answers a message that mentions it, explicitly or through its
// author's preferences, and not a quiet one. The room's setting says whose
// messages that open a thread count: all, those who chose it, or none.
func TestWakes(t *testing.T) {
	agent, bob := mention("agent"), mention("bob")
	hello := Text("hello")[0]
	call := Text("could you look, @agent.")[0]
	defaults := &MemberPreferences{}
	tests := []struct {
		name   string
		mode   naviv1.AgentReplies
		prefs  *MemberPreferences // nil: a guest, who has the defaults
		thread bool
		quiet  bool
		parts  []*Part
		want   bool
	}{
		{"all: a root, whatever the member chose", AgentRepliesAll, defaults, false, false, []*Part{hello}, true},
		{"unset is all, as rooms from before the setting", 0, defaults, false, false, []*Part{hello}, true},
		{"all: a guest's root", AgentRepliesAll, nil, false, false, []*Part{hello}, true},
		{"all: a reply by default", AgentRepliesAll, defaults, true, false, []*Part{hello}, true},
		{"all: a quiet root", AgentRepliesAll, defaults, false, true, []*Part{hello}, false},
		{"mention: a root by default", AgentRepliesMention, defaults, false, false, []*Part{hello}, false},
		{"mention: a guest's root", AgentRepliesMention, nil, false, false, []*Part{hello}, false},
		{"mention: a root of a member who turned the room on", AgentRepliesMention, &MemberPreferences{AutoMentionRoom: proto.Bool(true)}, false, false, []*Part{hello}, true},
		{"mention: a root that mentions only a person", AgentRepliesMention, defaults, false, false, []*Part{bob, hello}, false},
		{"mention: a root with a mention part", AgentRepliesMention, defaults, false, false, []*Part{agent, hello}, true},
		{"mention: a root with @agent in the text", AgentRepliesMention, defaults, false, false, []*Part{call}, true},
		{"mention: not the start of a longer name", AgentRepliesMention, defaults, false, false, []*Part{Text("@agent-smith and me@agent.example")[0]}, false},
		{"mention: a reply by default", AgentRepliesMention, defaults, true, false, []*Part{hello}, true},
		{"mention: a guest's reply", AgentRepliesMention, nil, true, false, []*Part{hello}, true},
		{"mention: a reply that does not mention the agent", AgentRepliesMention, defaults, true, false, []*Part{hello}, true},
		{"mention: a reply that mentions only a person", AgentRepliesMention, defaults, true, false, []*Part{bob, hello}, true},
		{"mention: a room toggle does not turn threads off", AgentRepliesMention, &MemberPreferences{AutoMentionRoom: proto.Bool(true)}, true, false, []*Part{hello}, true},
		{"mention: a reply of a member who set the old thread preference off", AgentRepliesMention, &MemberPreferences{AutoMentionThread: proto.Bool(false)}, true, false, []*Part{hello}, true},
		{"all: a reply of a member who set the old thread preference off", AgentRepliesAll, &MemberPreferences{AutoMentionThread: proto.Bool(false)}, true, false, []*Part{hello}, true},
		{"mention: a quiet reply that mentions the agent", AgentRepliesMention, defaults, true, true, []*Part{agent}, false},
		{"off: a root that mentions the agent", AgentRepliesOff, defaults, false, false, []*Part{agent}, false},
		{"off: a reply, whatever it mentions", AgentRepliesOff, defaults, true, false, []*Part{agent}, false},
		{"all: a quiet reply", AgentRepliesAll, defaults, true, true, []*Part{hello}, false},
		{"off: a reply of a member with every toggle on", AgentRepliesOff, &MemberPreferences{AutoMentionRoom: proto.Bool(true)}, true, false, []*Part{agent}, false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var ref *ThreadRef
			if test.thread {
				ref = &ThreadRef{}
			}
			var prefs *MemberPreferences
			if test.prefs != nil {
				prefs = preferencesOf(&RoomState{Preferences: []*MemberPreferences{{Login: "m", AutoMentionRoom: test.prefs.AutoMentionRoom, AutoMentionThread: test.prefs.AutoMentionThread}}}, "m")
			}
			if got := wakes(&RoomSettings{AgentReplies: test.mode}, prefs, ref, test.parts, test.quiet); got != test.want {
				t.Errorf("wakes = %v, want %v", got, test.want)
			}
		})
	}
}

// A room can name its agent besides "agent".
func TestAgentHandle(t *testing.T) {
	settings := &RoomSettings{AgentReplies: AgentRepliesMention, AgentHandle: "@Ada"}
	for text, want := range map[string]bool{"@ada help": true, "hey @ADA": true, "@agent help": true, "@adam": false, "ada": false} {
		if got := wakes(settings, nil, nil, Text(text), false); got != want {
			t.Errorf("%q wakes = %v, want %v", text, got, want)
		}
	}
	if !wakes(settings, nil, nil, []*Part{mention("ada")}, false) {
		t.Error("a mention part of the room's handle did not wake the agent")
	}
}

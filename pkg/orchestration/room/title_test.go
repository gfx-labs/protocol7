package room

import (
	"strings"
	"testing"
)

func TestThreadTitle(t *testing.T) {
	long := "fix the build of the release workflow so that the image is built again after a merge to master and tell me"
	for _, test := range []struct{ name, text, want string }{
		{"short", "fix the build", "fix the build"},
		{"lines are joined", "fix\n  the\tbuild", "fix the build"},
		{"the agent's mention goes", "@agent fix the build", "fix the build"},
		{"and the punctuation after it", "@agent, fix the build", "fix the build"},
		{"in any case", "@Agent: fix the build", "fix the build"},
		{"another login stays", "@agentsmith fix the build", "@agentsmith fix the build"},
		{"a mention alone stays", "@agent", "@agent"},
		{"another mention stays", "@eddy please look", "@eddy please look"},
		{"cut at a word", long, "fix the build of the release workflow so that the image is built again after a…"},
	} {
		if got := ThreadTitle(test.text, 80); got != test.want {
			t.Errorf("%s: ThreadTitle(%q) = %q, want %q", test.name, test.text, got, test.want)
		}
	}
	if got := ThreadTitle(strings.Repeat("x", 100), 80); got != strings.Repeat("x", 80)+"…" {
		t.Errorf("a word longer than the limit is cut inside it: %q", got)
	}
	if got := ThreadTitle("one two three", 7); got != "one two…" {
		t.Errorf("a cut at the end of a word keeps the word: %q", got)
	}
}

func TestCleanTitleFixesWhatOlderRoomsStored(t *testing.T) {
	for _, test := range []struct{ stored, want string }{
		{"fix the build", "fix the build"},
		{"fix the build\n(cut)", "fix the…"},
		{"@agent fix the build of the release wor\n(cut)", "fix the build of the release…"},
		{"@agent fix the build…", "fix the build…"},
		{"", ""},
	} {
		if got := CleanTitle(test.stored, 80); got != test.want {
			t.Errorf("CleanTitle(%q) = %q, want %q", test.stored, got, test.want)
		}
	}
	once := CleanTitle("@agent fix the build of the release workflow so that the image is built again after a merge to mast\n(cut)", 80)
	if CleanTitle(once, 80) != once {
		t.Errorf("a clean title changed: %q", once)
	}
}

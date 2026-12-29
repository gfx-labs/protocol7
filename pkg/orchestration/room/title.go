package room

import (
	"strings"
	"unicode"
)

// ThreadTitle is the title of a thread for its first message's text: one line,
// without a leading mention of the agent, cut at a word with "…" when it is
// longer than limit characters.
func ThreadTitle(text string, limit int) string {
	return cutTitle(text, limit, false)
}

// CleanTitle makes a title that an older room stored fit to show. Those
// titles were cut at a byte count and ended in "\n(cut)", and began with the
// mention that woke the agent. A title that is clean already comes back as it
// was.
func CleanTitle(title string, limit int) string {
	title, cut := strings.CutSuffix(strings.TrimSpace(title), "(cut)")
	return cutTitle(title, limit, cut)
}

// cutTitle is ThreadTitle. cut says that the text was cut already, at a place
// that may be inside a word.
func cutTitle(text string, limit int, cut bool) string {
	text = strings.Join(strings.Fields(text), " ")
	text = dropMention(text)
	runes := []rune(text)
	partial := cut
	if len(runes) > limit {
		partial = runes[limit] != ' '
		runes, cut = runes[:limit], true
	}
	if !cut {
		return text
	}
	if partial {
		if space := lastSpace(runes); space > 0 {
			runes = runes[:space]
		}
	}
	return strings.TrimRightFunc(string(runes), func(r rune) bool { return unicode.IsSpace(r) || strings.ContainsRune(",;:.-–—", r) }) + "…"
}

func lastSpace(runes []rune) int {
	for i := len(runes) - 1; i >= 0; i-- {
		if runes[i] == ' ' {
			return i
		}
	}
	return -1
}

// dropMention removes the agent's mention that a message starts with, and the
// punctuation after it: "@agent, fix the build" is a title of "fix the build".
func dropMention(text string) string {
	mention := "@" + AgentHandle
	if len(text) < len(mention) || !strings.EqualFold(text[:len(mention)], mention) {
		return text
	}
	rest := text[len(mention):]
	if rest != "" {
		if first := []rune(rest)[0]; unicode.IsLetter(first) || unicode.IsDigit(first) || first == '-' || first == '_' {
			return text // another login that begins with "agent"
		}
	}
	if trimmed := strings.TrimLeftFunc(rest, func(r rune) bool { return unicode.IsSpace(r) || strings.ContainsRune(",:;-–—", r) }); trimmed != "" {
		return trimmed
	}
	return text
}

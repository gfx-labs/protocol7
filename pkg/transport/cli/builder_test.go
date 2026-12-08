package cli

import (
	"context"
	"testing"

	"github.com/gfx-labs/protocol7/pkg/transport/hooks"
)

type recordedPush struct {
	events []string
	bodies []string
}

func (r *recordedPush) Handle(_ context.Context, event string, body []byte) error {
	r.events, r.bodies = append(r.events, event), append(r.bodies, string(body))
	return nil
}

// The receiver sets Hook-Source to the route path, not "github", so the
// builder must take a delivery by that. These are the values of a real
// delivery on /github/oku-trade and /github/gfx-agent, and of a Linear one.
func TestBuilderTakesGitHubDeliveriesBySourcePath(t *testing.T) {
	for _, tc := range []struct {
		name     string
		delivery hooks.Delivery
		handled  bool
	}{
		{"oku-trade repository webhook", hooks.Delivery{Source: "/github/oku-trade", Event: "push", Subject: "hooks.github.oku-trade.oku-development.push", Body: []byte(`{"ref":"refs/heads/main"}`)}, true},
		{"gfx-agent app webhook", hooks.Delivery{Source: "/github/gfx-agent", Event: "push", Subject: "hooks.github.gfx-labs.protocol7.push", Body: []byte(`{}`)}, true},
		{"the source name used before the path", hooks.Delivery{Source: "github", Event: "push", Body: []byte(`{}`)}, true},
		{"only the subject names GitHub", hooks.Delivery{Event: "push", Subject: "hooks.github.oku-trade.oku-review.push", Body: []byte(`{}`)}, true},
		{"Linear", hooks.Delivery{Source: "/linear/protocol7", Event: "Issue", Subject: "hooks.linear.OKU.Issue", Body: []byte(`{}`)}, false},
		{"a source that only starts with github", hooks.Delivery{Source: "/githubber/x", Event: "push", Subject: "hooks.other.x", Body: []byte(`{}`)}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			recorded := &recordedPush{}
			if err := pushDelivery(recorded)(context.Background(), tc.delivery); err != nil {
				t.Fatal(err)
			}
			if handled := len(recorded.events) == 1; handled != tc.handled {
				t.Fatalf("handled = %v, want %v", handled, tc.handled)
			}
			if tc.handled && (recorded.events[0] != tc.delivery.Event || recorded.bodies[0] != string(tc.delivery.Body)) {
				t.Fatalf("passed %v %v", recorded.events, recorded.bodies)
			}
		})
	}
}

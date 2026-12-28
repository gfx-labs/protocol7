package chat_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/protocol7/pkg/domain/navi"
	"github.com/gfx-labs/protocol7/pkg/orchestration/chat"
	"github.com/gfx-labs/protocol7/pkg/p7"
)

// Work that runs like a chat without being one has the chat's session: its
// placement, models, the pool its permissions name, and a clone of each
// repository on the branch of its ID. A State of its own carries the session.
func TestSessionSpecOfWorkThatIsNoChat(t *testing.T) {
	request := &chat.Request{
		Id: "thread1", Backend: p7.BackendKubernetes, Models: []string{"a/model"}, PoolScope: "scope",
		Repositories: []*chat.Repository{{Name: "one", Url: "https://github.com/o/one.git"}},
	}
	spec := chat.SessionSpecOf(request)
	require.Equal(t, []string{"a/model"}, spec.Models)
	require.Equal(t, p7.BackendKubernetes, spec.Placement.Backend)
	require.NotNil(t, spec.Pool, "the pool is named from the request")
	require.Equal(t, request.Pool, spec.Pool.Name)
	require.Len(t, spec.Inputs, 1)
	require.Equal(t, "/one", spec.Inputs[0].Destination)
	require.Equal(t, chat.Branch("thread1"), spec.Inputs[0].Source.(p7.GitClone).Branch)

	state := chat.NewState(&navi.ChatState{Request: request})
	require.Nil(t, state.OpenSession())
	state.UseSession(&p7.Session{ID: "s1"})
	require.Equal(t, "s1", state.OpenSession().ID)
}

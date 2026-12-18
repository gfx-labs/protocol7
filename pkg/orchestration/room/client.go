package room

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"golang.org/x/sync/errgroup"

	"github.com/gfx-labs/protocol7/pkg/support/ids"
)

// Client drives rooms through Temporal: the calls of RoomService, as the
// room workflows take them. A caller that serves RoomService (navi) checks
// access first and sets the authors of the requests.
type Client struct {
	Temporal client.Client
	// TaskQueue is the queue of the worker that Register put the room
	// workflows on.
	TaskQueue string
}

// Create starts a room and returns it. The room's ID is made here.
func (c *Client) Create(ctx context.Context, state *RoomState) (*RoomState, error) {
	if !slices.ContainsFunc(state.Members, func(member *Member) bool { return member.Role == RoleOwner }) {
		return nil, errors.New("create room: a room needs a member who owns it")
	}
	state.Id = ids.New()
	state.Created = nil
	if _, err := c.Temporal.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID: RoomWorkflowID(state.Id), TaskQueue: c.TaskQueue,
		Memo: map[string]any{"project": state.Project, "name": state.Name},
	}, RoomWorkflowName, state); err != nil {
		return nil, fmt.Errorf("create room %s: %w", state.Id, err)
	}
	return state, nil
}

// Room reads a room's state.
func (c *Client) Room(ctx context.Context, room string) (*RoomState, error) {
	var state *RoomState
	if err := c.query(ctx, RoomWorkflowID(room), QueryRoom, &state); err != nil {
		return nil, err
	}
	return state, nil
}

// Thread reads a thread's state.
func (c *Client) Thread(ctx context.Context, room, thread string) (*ThreadState, error) {
	var state *ThreadState
	if err := c.query(ctx, ThreadWorkflowID(room, thread), QueryThread, &state); err != nil {
		return nil, err
	}
	return state, nil
}

func (c *Client) query(ctx context.Context, workflowID, name string, result any) error {
	value, err := c.Temporal.QueryWorkflow(ctx, workflowID, "", name)
	if err != nil {
		return fmt.Errorf("query %s of %s: %w", name, workflowID, err)
	}
	return value.Get(result)
}

func (c *Client) update(ctx context.Context, room, name string, request, result any) error {
	handle, err := c.Temporal.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{
		WorkflowID: RoomWorkflowID(room), UpdateName: name, Args: []any{request},
		WaitForStage: client.WorkflowUpdateStageCompleted,
	})
	if err != nil {
		return fmt.Errorf("%s in room %s: %w", name, room, err)
	}
	if err := handle.Get(ctx, result); err != nil {
		return fmt.Errorf("%s in room %s: %w", name, room, err)
	}
	return nil
}

// Post posts a message in a room or a thread. A retry with the same client ID
// returns the first result.
func (c *Client) Post(ctx context.Context, request *PostMessageRequest) (*PostMessageResponse, error) {
	var response *PostMessageResponse
	if err := c.update(ctx, request.Room, UpdatePost, request, &response); err != nil {
		return nil, err
	}
	return response, nil
}

// Fork opens a thread from a message of another.
func (c *Client) Fork(ctx context.Context, request *ForkThreadRequest) (*ForkThreadResponse, error) {
	var response *ForkThreadResponse
	if err := c.update(ctx, request.Room, UpdateFork, request, &response); err != nil {
		return nil, err
	}
	return response, nil
}

// Update changes a room's settings, members and bindings and returns the room.
func (c *Client) Update(ctx context.Context, request *UpdateRoomRequest) (*RoomState, error) {
	var state *RoomState
	if err := c.update(ctx, request.Room, UpdateRoom, request, &state); err != nil {
		return nil, err
	}
	return state, nil
}

// Stop stops the turn a thread runs.
func (c *Client) Stop(ctx context.Context, request *StopTurnRequest) error {
	return c.update(ctx, request.Room, UpdateStop, request, nil)
}

// Edit replaces the parts of a message. Only its author may.
func (c *Client) Edit(ctx context.Context, request *EditMessageRequest) error {
	return c.update(ctx, request.Room, UpdateEdit, request, nil)
}

// Delete removes a message. Its author may, and so may an owner.
func (c *Client) Delete(ctx context.Context, request *DeleteMessageRequest) error {
	return c.update(ctx, request.Room, UpdateDelete, request, nil)
}

// MaxRooms bounds what List returns.
const MaxRooms = 500

// List returns the rooms that run in the client's namespace, each read from
// its workflow. A room that does not answer its query is left out.
func (c *Client) List(ctx context.Context) ([]*RoomState, error) {
	var ids []string
	var token []byte
	for len(ids) < MaxRooms {
		response, err := c.Temporal.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{
			Query:         fmt.Sprintf("WorkflowType = %q AND ExecutionStatus = \"Running\"", RoomWorkflowName),
			NextPageToken: token,
		})
		if err != nil {
			return nil, fmt.Errorf("list rooms: %w", err)
		}
		for _, execution := range response.Executions {
			ids = append(ids, execution.Execution.WorkflowId)
		}
		if token = response.NextPageToken; len(token) == 0 {
			break
		}
	}
	rooms := make([]*RoomState, len(ids))
	var group errgroup.Group
	group.SetLimit(8)
	for i, id := range ids {
		group.Go(func() error {
			var state *RoomState
			if err := c.query(ctx, id, QueryRoom, &state); err == nil {
				rooms[i] = state
			}
			return nil
		})
	}
	_ = group.Wait()
	rooms = slices.DeleteFunc(rooms, func(state *RoomState) bool { return state == nil })
	slices.SortFunc(rooms, func(a, b *RoomState) int { return strings.Compare(a.Id, b.Id) })
	return rooms, nil
}

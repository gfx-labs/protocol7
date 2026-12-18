# Rooms and threads

Status: proposed 2026-12-18. The ACP chat (`pkg/orchestration/chat`, `ChatService`) does not change. Rooms are a separate conversation model that reuses its session mechanics.

## Goal

A room is a long-lived conversation that several people share with one agent. A message posted in the room starts a thread, and the agent replies in that thread. A message posted in a thread gets a reply in the same thread. A thread can be forked from any of its messages. The same room is reachable from our own UI and, through a gateway, from Discord. Discord is the only gateway planned. The gateway interface does not assume Discord, so another platform can be added later without changing rooms.

Each person in a room has a configured identity. It says who they are on each platform, and which models and credentials the agent uses when it answers them.

This replaces the pattern of opening a new chat for every question and naming it.

## Model

| Thing | What it is | Owner |
|---|---|---|
| Room | Members, their identities, the agent settings and the thread index | `room.Room` workflow, one per room, long-running with continue-as-new |
| Thread | An ordered list of messages and one ACP session that answers them | `room.Thread` workflow, child of the room |
| Message | One post by a member, the agent or a gateway user | An event on the room's JetStream subject |
| Member | A person with an identity and a role in the room | Room workflow state |
| Binding | A link from a room to an external channel (a Discord channel) | Room workflow state |
| External ref | The ID a message or thread has on one platform | Stored on the message event |

```mermaid
flowchart LR
  UI[navi UI] -->|RoomService| API
  Discord[Discord gateway] -->|RoomService| API
  API[room API] -->|update| R[room.Room workflow]
  R -->|child| T1[room.Thread]
  R -->|child| T2[room.Thread]
  T1 -->|PromptText| S1[ACP session]
  T2 -->|PromptText| S2[ACP session]
  R -->|publish| JS[(JetStream room.<id>)]
  T1 -->|publish| JS
  JS -->|feed with cursor| UI
  JS -->|feed with cursor| Discord
```

### Messages live in JetStream

The message log is a JetStream stream, `p7-rooms`, with one subject per room: `p7.room.<room>.events`. Every change is an event: a message posted, edited or deleted, a thread opened or forked, a turn started or ended, a member added. The stream sequence is the feed cursor, so a client that reconnects asks for events after the last sequence it saw instead of replaying everything. The publish message ID is the event ID, so a retried publish is stored once.

The workflows hold only what they decide on: the room keeps members, bindings and the thread index, and a thread keeps its queue, its session and the last exchanges it needs to brief a new session. Neither keeps the full log, so continue-as-new stays small however long the room lives.

This uses the NATS JetStream deployment that already carries session frames (`pkg/transport/stream`). The stream is created with file storage and no age limit. Postgres is not needed for the first version. If we later need search across rooms, a consumer can project the stream into Postgres.

### Who answers

- A message in the room opens a thread with that message as its root, and the thread's agent answers it.
- A message in a thread is queued for the thread's agent. Messages that arrive during a turn are answered together in the next turn, each with its author, so two people typing at once get one reply.
- A member can post without waking the agent by marking the message `quiet` (in Discord, a message that starts with a configured prefix, for example `//`). Quiet messages are still shown to the agent in the next turn as context.

### Sessions

Each thread owns one ACP session opened with `p7.OpenSession`, with the room's `SessionSpec` (models, inputs, placement, pool). It is kept between turns and closed after the room's idle limit. A message to a thread whose session was closed reopens it with `Session.Reopen` from its snapshot, or, when the snapshot is gone, opens a new one and briefs it with the thread's last exchanges, as `chat` does after a lost session.

### Forking

`ForkThread(thread, message)` opens a new thread whose root is a copy of `message`, with `forked_from` set to the source thread and message. Its session is opened from the source thread's latest snapshot (the workspace), and its first prompt carries the source thread's messages up to `message` as context. ACP's session fork is not used: it is unstable and not every harness implements it. When it is, the brief can be replaced by a fork of the conversation itself.

## Identities

A member's identity is room configuration, not something the agent infers:

```go
// Member is one person in a room and how the agent acts for them.
type Member struct {
	// Login is the member's p7 login, the same one navi authenticates.
	Login string `json:"login"`
	Name  string `json:"name"`
	Role  Role   `json:"role"`
	// Accounts are the member's user IDs on each platform a gateway serves,
	// keyed by platform: "discord": "8123...".
	Accounts map[string]string `json:"accounts,omitempty"`
	// Models are the models a turn this member started may use, in the
	// provider:account/model form of SessionSpec.Models. Empty uses the room's.
	Models []string `json:"models,omitempty"`
	// Credentials names the PDP profile the agent's tools use on this member's
	// behalf. Empty uses the room's.
	Credentials string `json:"credentials,omitempty"`
}

type Role string

const (
	RoleOwner  Role = "owner"  // changes members, bindings and settings
	RoleMember Role = "member" // posts and forks
	RoleViewer Role = "viewer" // reads
)
```

A gateway resolves a platform user to a member through `Accounts`. An unknown platform user is a guest: the gateway posts their message only when the room allows guests, and their turns use the room's models and credentials.

A turn runs with the identity of the member whose message started it. When a turn answers several queued messages, it uses the identity of the first one. The identity decides:

1. the author shown on the message,
2. the models the turn may use, and
3. the credential profile of the room's p7 tools (the tools in `SessionSpec.Tools`, which run in the workflow).

The shell credentials inside the session pod belong to the session, not the turn, because PDP grants them to the pod's workload identity. A room whose members need different shell credentials should give each member their own room or thread policy. Per-turn shell credentials need a PDP change and are out of scope here.

Per-turn model choice needs one SDK change: `p7.TextPrompt` gets `Models []string`, which the shim applies with ACP `session/set_model` before the prompt.

## API

A new service beside `ChatService`, in `proto/navi/v1/room.proto`. Access is per room: the room's member role, with navi project admins as owners of every room in their project.

```proto
service RoomService {
  rpc CreateRoom(CreateRoomRequest) returns (CreateRoomResponse);
  rpc GetRoom(GetRoomRequest) returns (GetRoomResponse);
  rpc ListRooms(ListRoomsRequest) returns (ListRoomsResponse);
  rpc UpdateRoom(UpdateRoomRequest) returns (UpdateRoomResponse);        // settings, members, bindings
  rpc PostMessage(PostMessageRequest) returns (PostMessageResponse);     // room or thread
  rpc EditMessage(EditMessageRequest) returns (EditMessageResponse);
  rpc DeleteMessage(DeleteMessageRequest) returns (DeleteMessageResponse);
  rpc ForkThread(ForkThreadRequest) returns (ForkThreadResponse);
  rpc StopTurn(StopTurnRequest) returns (StopTurnResponse);
  rpc ListMessages(ListMessagesRequest) returns (ListMessagesResponse);  // a page of one thread, before a cursor
  rpc Feed(FeedRequest) returns (stream FeedResponse);                   // events after a cursor
}

message PostMessageRequest {
  string room = 1;
  string thread = 2;            // empty: a room message, which opens a thread
  string client_id = 3;         // idempotency key, required; a retry returns the first result
  Author author = 4;            // set by a gateway; navi uses the caller
  repeated Part parts = 5;
  bool quiet = 6;
  ExternalRef external = 7;     // the platform message this came from
}

message Part {
  oneof part {
    string markdown = 1;        // CommonMark subset: emphasis, code, links, lists
    Mention mention = 2;
    Attachment attachment = 3;  // stored in artifact storage, referenced here
    Choice choice = 4;          // buttons the agent offers, answered by PostMessage
  }
}

message ExternalRef {
  string platform = 1;          // discord
  string channel = 2;
  string thread = 3;            // Discord thread channel ID
  string message = 4;
}

message FeedRequest {
  string room = 1;              // empty: every room the caller is a member of
  uint64 after = 2;             // stream sequence; 0 starts at the newest event
}
```

The agent's reply is a message with `author.kind = AGENT`, written by the thread workflow when a turn ends. While the turn runs, the feed carries `TurnProgress` events (text so far, tool calls) from the session's frames, so the UI can show the reply as it is written and a gateway can edit a placeholder message.

## Gateways

A gateway is a process per platform, in `pkg/transport/gateway/<platform>`, that the app deploys. The first and only one planned is `discord`. It holds the bot token (through PDP) and a navi credential with the gateway role, which may set `author` on a post.

Inbound, it receives Discord Gateway events (MESSAGE_CREATE, MESSAGE_UPDATE, MESSAGE_DELETE, THREAD_CREATE), maps the channel to a room through the room's bindings and the user to a member through `Accounts`, and calls `PostMessage` with the platform message as `external` and `client_id` set to the platform's message ID. A platform that redelivers an event posts it once.

Outbound, it follows `Feed` for its rooms from its last cursor, which it stores in a JetStream key-value bucket. For each event that did not come from its own platform, it posts, edits or deletes the platform message and records the platform IDs on the message with `ExternalRef`, so the next edit finds it. A room message maps to a message in the bound Discord channel and its thread to a Discord thread started from that message. A fork is a new channel message, with its own thread, that links to the source thread. A message posted in a Discord thread the room does not know (one a person started by hand) opens a room thread bound to it.

Discord rendering: markdown passes through (Discord supports the subset the parts use), mentions become `<@id>` for members with a Discord account, choices become message components (buttons), and a reply longer than 2000 characters is split across messages, each recorded in the message's external refs. A turn in progress is shown as a placeholder message that the gateway edits, at most once every few seconds to stay under Discord's rate limits.

## Workflows

```go
// Room is the workflow of one room. Its ID is RoomWorkflowID(room).
func Room(ctx workflow.Context, state RoomState) error

// Thread is the workflow of one thread, a child of its room. Its ID is
// ThreadWorkflowID(room, thread).
func Thread(ctx workflow.Context, state ThreadState) error
```

The room takes updates `post`, `fork`, `update-room` and `stop`. `post` without a thread allocates the thread ID, publishes the message, starts the thread child and returns the thread and message IDs. `post` to a thread is forwarded to the thread child as an update and returns when the message is queued, not when the reply is done. Each update checks `client_id` against the room's recent IDs before doing anything, so a retry after a timeout returns the first result.

Events are published by an activity in the workflow that made the change, with the event ID (recorded in history before the publish) as the JetStream message ID. JetStream drops a copy only within its duplicate window, so readers also drop an event whose ID they have already applied. The feed API does this, so clients see each event once.

An app configures rooms the way it configures chats, with options it passes to the worker: the `SessionSpec` template, the prompt text the agent reads, the tools, and the permission handler. The SDK holds no prompt text.

## Phases

1. SDK: `room.proto` and generated code, `pkg/orchestration/room` (Room and Thread workflows, the event stream, the idle and reopen logic), `p7.TextPrompt.Models`, and a fake-session test that runs a room message, a thread reply, two queued messages and a fork against the Temporal dev server.
2. navi: the RoomService handler in protocol7-selfdev, the rooms UI (room list, room view with threads, thread view with fork from a message, live replies from the feed), room settings with members and identities.
3. Discord gateway, with one room bound to a test channel on our server.

## Decisions to confirm

- The log is JetStream, not Postgres, for the first version.
- A turn uses the identity of the first queued message's author.
- Shell credentials are per session, not per member.
- Fork briefs a new session from the source's snapshot and transcript instead of forking the ACP conversation.

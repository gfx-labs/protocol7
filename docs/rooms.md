# Rooms and threads

Status: proposed 2026-12-18. Phase 1 (the SDK) is built, and the sections below say where it differs from the first proposal. The ACP chat (`pkg/orchestration/chat`, `ChatService`) does not change. Rooms are a separate conversation model that reuses its session mechanics.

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

A message in the room opens a thread with that message as its root, in every setting. One rule says whether the agent answers a message, wherever the message comes from (navi or a gateway, since the room workflow applies it):

> The agent answers a message that **mentions it**, explicitly or through its author's auto-mention preference, unless the message is `quiet`.

- **Explicit mention.** A `Mention` part whose login is `agent` (or the room's `agent_handle`), or `@agent` in the markdown (not inside a longer name or an address). It works whatever the preferences are.
- **Auto-mention preference.** Each member has two toggles in each room (`MemberPreferences`), kept in the room workflow's state (`RoomState.preferences`), changed with the room update `set-preferences` (`SetMemberPreferences`) and read with `GetRoom` (`preferences`, both values set):
  - `auto_mention_room`, for the member's messages that open a thread. Default **off**.
  - `auto_mention_thread`, for the member's messages in a thread. Default **on**.

  When the toggle that fits a message is on, the message counts as mentioning the agent. With the defaults, a message in the room needs `@agent` and a message in a thread is answered. The server applies it, not the page, so a post through a gateway behaves the same. Two members with different settings in one room get different behaviour: a message in a thread from a member who turned the thread toggle off is held as context, and gets no reply unless it mentions `@agent`. A member changes only their own, and only a member has any: a guest of a gateway has the defaults. The agent's reply and the log do not change: the toggle is not added to the message.
- **The room's `agent_replies`** (`RoomSettings`, for owners) says whose messages the toggles are read for:

  | Setting | Messages that open a thread | Messages in a thread |
  |---|---|---|
  | `MENTION` (the default of a new room) | the author's `auto_mention_room` | the author's `auto_mention_thread` |
  | `ALL` (unset, so every room from before the setting) | count as mentioning, for every member | the author's `auto_mention_thread` |
  | `OFF` | none | none |

  So a room from before the setting, whose members chose nothing, behaves as it did: every message is answered. `Client.Create` gives a room that has no setting `MENTION`. An update of the room's settings that leaves `agent_replies` unset leaves it as it was.
- A `quiet` message never calls for an answer, whatever it mentions and whatever its author chose (in Discord, a message that starts with a configured prefix, for example `//`).
- A fork asks the agent again, as the forker's own gesture, and so does not depend on the toggles, unless the room is `OFF`.

A message that does not call for an answer is still in its thread. The thread's workflow keeps it, marked `Inbound.hold`, with the quiet messages, and the next turn is given it as context: `Turn.Messages` lists it in order with `Quiet` set (on the prompt's copy; the log keeps the message as it was), so `Asked` leaves it out and an app that shows quiet messages as context shows it too. This is how the agent that is woken by the first answered reply of a thread knows the root and what was said before. A thread keeps the root and its latest 200 held messages.

Messages that call for an answer and arrive during a turn are answered together in the next turn, each with its author, so two people typing at once get one reply. The turn's identity is the first message that called for it.

### Sessions

Each thread owns one ACP session opened with `p7.OpenSession`, with the app's `SessionSpec` template (models, inputs, placement, pool) plus the thread's tools and permission handler. It is kept between turns and closed after the room's idle limit (`RoomSettings.idle_limit`, 30 minutes when unset).

The first proposal said that a message to a thread whose session was closed reopens it from its snapshot. That does not work: `Session.Close` marks the session closed for good and deletes its snapshot (`Manager.Close`), and opening a closed session fails. So a session that was closed for idleness is gone with its workspace, and the next message opens a new session from the template and briefs it with the thread's last exchanges (`Briefing{Reason: BriefIdle}`, at most 8 exchanges of 1200 bytes each, kept in `ThreadState.history`). Work that was not pushed is lost, as with any closed session. A session that is lost while open (a turn fails with `p7.IsSessionNotFound`) is reopened with `Session.Reopen`, which restores its snapshot if one exists, and otherwise starts a new conversation that is briefed the same way (`BriefLost`), as `chat` does. Keeping a workspace across an idle close needs a way to park a session and keep its snapshot, which p7 does not have.

### What a thread's tools can reach

The tools of a thread's session (`Options.Tools`) run in the thread's workflow, so they reach the thread through `room.Thread`. It is the same value for the whole run, so a tool made once reads it at each call:

- `ID`, `Room` and `Project`: stable, so a tool can name a workspace, a branch or a pull request after the thread.
- `Authors`: everyone whose messages the running turn answers (messages that arrive together get one turn), for a tool that asks for the authority of all of them.
- `Author`: who the running turn works for, the author of the first message that called for it (with the `Admin` flag navi set), or the member that a `Notify` message is on behalf of. Nil between turns. It is how a tool says who asked, and whom it answers.
- `Session`: the thread's open session, which is another one after an idle close, so a tool reads it at the call.
- `Say`: a message of the agent in the thread now, in the middle of a turn, such as a question for the author. The turn's own reply is posted as before.
- `Notify`: a message that the agent did not write, such as the result of work the thread started. It is in the log, and queued as a message that calls for a turn on behalf of a member, with the models and credentials of the latest turn, so the agent goes on from it.
- `SignalNotify` (a `Notice`): the same for a workflow outside the thread, such as a research run that works for it: a message from a name, on behalf of a login, with an ID that makes a repeat one message. The thread knows the people it answered in this run (their `Admin` flag too), so the turn that answers a notice has the asker's identity; a run that began after a continue-as-new knows them again when they write.
- `Options.Report`: what a chat that the thread's tools started reports (`navi.SignalReport`, sent to the chat's `Request.Owner`, which is the thread's workflow ID). It runs in a goroutine of the thread's workflow, so it may run activities and `Notify` the agent, and the thread does not continue as new meanwhile.
- `Hold`: keeps the thread from continuing as new while a goroutine of the workflow waits for something that a new run would lose, such as the result of a child workflow that will `Notify`.

`chat.SessionSpecOf` is the session template of work that runs like a chat without being one (the placement, models, pool and a clone of each repository on the branch of its ID), and `chat.State.UseSession` lets such work give a chat's tools the session that they read.

### Forking

`ForkThread(thread, message)` opens a new thread whose root is a copy of `message`, with `forked_from` set to the source thread and message. Its session is opened from the source thread's latest snapshot (the workspace), and its first prompt carries the source thread's messages up to `message` as context. ACP's session fork is not used: it is unstable and not every harness implements it. When it is, the brief can be replaced by a fork of the conversation itself.

In phase 1 the fork does not copy the source's workspace: the snapshot of a session can only be restored under its own session ID, and p7 has no input that places another session's snapshot. The new session is opened from the app's template (an app that clones a branch gets the same clone) and briefed with the transcript (`Briefing{Reason: BriefFork}`: the source thread's messages before the message, at most the last 40, read from the log). `ForkThread` also takes optional `parts`, the forker's first message in the new thread. The root is a copy of the message under a new ID. If a person wrote it, it is asked again, with the identity of whoever forks, together with `parts` in one turn. If the agent wrote it, it is part of the transcript, and the thread waits for `parts`.

## Identities

A member's identity is room configuration, not something the agent infers. `Member` is a message of `room.proto`, as every payload below is; the Go struct shows its fields:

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

Per-turn model choice is one SDK change: `p7.TextPrompt` gets `Models []string`, which the session manager applies before it sends the prompt. go-acp has no `session/set_model` (ACP replaced it with config options), so it sets the harness's `model` config option with `session/set_config_option`, trying the models in order and keeping the first the harness accepts. The strings go to the harness as they are, in the forms its `--models` takes (towa resolves the same forms for the option), so an app that sets models names ones its harness knows. A turn whose models are all refused fails with the non-retryable `ModelRefused` (`p7.ErrorModelRefused`). The model stays set for the later turns of the session, so a turn with no models runs on the last one set.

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
  rpc Feed(FeedRequest) returns (stream FeedResponse);                   // events after a cursor, and presence
  rpc AddReaction(AddReactionRequest) returns (AddReactionResponse);
  rpc RemoveReaction(RemoveReactionRequest) returns (RemoveReactionResponse);
  rpc MarkRead(MarkReadRequest) returns (MarkReadResponse);
  rpc SetMemberPreferences(SetMemberPreferencesRequest) returns (SetMemberPreferencesResponse); // the caller's own
  rpc Typing(TypingRequest) returns (TypingResponse);                    // ephemeral, not in the log
  rpc ListRoomCandidates(ListRoomCandidatesRequest) returns (ListRoomCandidatesResponse);
}

message PostMessageRequest {
  string project = 1;           // every request names the navi project, for access
  string room = 2;
  string thread = 3;            // empty: a room message, which opens a thread
  string client_id = 4;         // idempotency key, required; a retry returns the first result
  Author author = 5;            // set by a gateway; navi uses the caller
  repeated Part parts = 6;
  bool quiet = 7;
  ExternalRef external = 8;     // the platform message this came from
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
  string project = 1;
  string room = 2;              // empty: every room the caller is a member of
  uint64 after = 3;             // stream sequence; 0 starts at the newest event
}
```

The agent's reply is a message with `author.kind = AGENT`, written by the thread workflow when a turn ends. The feed carries `TurnStarted` and `TurnEnded` events around a turn, and `TurnProgress` events while it runs: the text written so far (its last 4000 bytes, with `truncated` set when it is longer) and the turn's tool calls with their title, kind and status, and none of their input or output. A thread whose app gave the room a reader of session frames (`Options.Frames`) starts an activity beside each turn that follows the frames of the turn from `P7_SESSIONS` and publishes at most one event per `Options.ProgressInterval` (2 seconds by default), and only when something changed. Each event has all the text so far, so a reader that skips one loses nothing, and the Discord gateway can edit a placeholder from the latest. An event that is published after the turn's `TurnEnded` is stale and a reader ignores it. The agent's message replaces the last progress. Progress events stay in the log with the rest; a retention limit on them is a later question.

`EditMessage` replaces the parts of a message and `DeleteMessage` removes one (`MessageEdited` and `MessageDeleted` events). The room reads the message from the log to check its author: only the author edits a message, and the author or an owner deletes it. A message that still waits for its turn is changed in the thread's queue, so the turn is asked the new text, or nothing; one that was answered is changed in the log only, and the agent is not asked again. A fork's transcript has the edits and leaves out the deleted messages. `ListMessages` reads the room's whole log and folds it, so its cost grows with the room; an index of threads would replace that. It returns a page of one thread, oldest first, as the messages stand now. The cursor is the stream sequence of the event that posted a message, and `next` is the cursor of the older page. The response also has `cursor`, the newest stream sequence when the page was read, so that a client reads history and then follows the feed from there without a gap, and `running`, the thread's `TurnStarted` and latest `TurnProgress` while a turn runs, so that a page opened mid-turn shows the reply in the making.

## What a Slack-like page needs

The room's pieces below are in the SDK so that a page can show a room as a channel: a timeline of threads, each with a summary, reactions, unread markers and who is typing.

### Thread summaries

`ThreadRef` in the room's index has, besides what it had: `reply_count` (messages after the root, the agent's included), `participants` (logins of the members who posted, the latest first, at most 8), `last_reply_at` (unset with no reply), `agent_state` (`IDLE`, `WORKING` or `FAILED`; unset is idle). A page renders the timeline from `GetRoom` alone.

The room keeps them current without reading a thread: it updates them when it takes a post, and each thread tells the room when a turn starts (`WORKING`) and ends (`IDLE`, or `FAILED` when the turn ended with an error, until the next turn), with the agent's reply, as a `ThreadActivity` signal to the room (`SignalThread`). A deleted reply is taken off the count. Participants are not taken back. A client that follows the feed updates its copy from the events (a `message_posted` is a reply, `turn_started` and `turn_ended` are the agent's state) and reads `GetRoom` again after a gap.

The signal is sent only by threads that began after the change (`workflow.GetVersion` `thread-activity`): a thread that ran turns before it replays without it, and its entry keeps `agent_state` unset. The room's workflow has no new command for rooms that stay on `ALL`.

### Reactions

`AddReaction` and `RemoveReaction` (updates `add-reaction` and `remove-reaction` of the room) put a member's emoji on a message or take it off. An emoji is a shortcode (`thumbsup`, with or without colons, lower-cased, letters, digits, `_`, `+`, `-`), kept per member per message. Each is a `reaction_added` or `reaction_removed` event in the log, and the log folds them: `ListMessages` returns each message with `reactions` (the emoji in order of first use, each with the logins that put it there), and a client that follows `Feed` from the page's `cursor` applies the same events to its copy. An emoji added twice or removed when it is not there changes nothing. A viewer may not react, a guest has no login to keep it by, and the agent does not react. A reaction to a message the log does not have is ignored when the log is read.

### Read state

`MarkRead(room, thread, cursor)` moves the caller's cursor in a thread, or in the room's timeline when `thread` is empty. The cursor is a time: the `time` of the newest message of the thread the caller has seen, and, for the timeline, the `created` time of the newest thread they have seen. It never moves back and is cut to now. The state is the room workflow's, in `RoomState.reads`, one `MemberRead` per member, and so follows the person across devices. A call is an update of the room's workflow, so a client sends it when a person has looked at new messages, not on every one.

Unread counts are made from the room's index, not the log: the timeline's count is the threads opened after the timeline cursor, and a thread's is the replies after its cursor, counted from the times of the thread's latest 100 messages (`ThreadRef.activity`), so it says at most 100. A member's own post moves their cursor, as in Slack: the thread, or the timeline for a thread they open. A member who is new, or whom the room first counts (a room from before read state, at its next post), has read everything before then.

`room.View(state, login)` is the room as that member may read it, with the read state of all members and the thread activity left out, and `room.UnreadOf` is what they have not read. `GetRoom` returns `unread` for the caller and `ListRooms` returns `unread` by room, with `Unread{timeline, threads, total}`. `MarkRead` returns the new `Unread`. An admin who is no member has no read state.

### Typing and presence

`Typing(room, thread)` is not an event and goes through no workflow. `Log.Typing` publishes a message on core NATS, `p7.room.<room>.typing`, a subject outside the `p7-rooms` stream, so nothing is stored. `Log.WatchTyping` subscribes, and a reader that is not subscribed loses it. The time to live is the reader's: `room.Presence` is a tracker for one reader (one `Feed`) that is fed the typing signals and the events it passes on, and `Snapshot` gives the room's members who posted or typed within `ActiveFor` (2 minutes), the latest first, with `typing` set when the last typing is within `TypingFor` (6 seconds, so a client resends every 3 seconds). `Feed` sends a `Presence` update when that changes (and the reader's clock expires typing), and the history of a room has none of it.

### Members

An owner adds a person with `UpdateRoom` (`upsert_members`) by their navi login, and the person reads and writes the room by their role there. `ListRoomCandidates` lists the people of the project that may be added: the people the project's access policy knows, without those who are already members of the room. The SDK holds the messages; navi answers them, since the people are navi's.

## Gateways

A gateway is a process per platform, in `pkg/transport/gateway/<platform>`, that the app deploys. The first and only one planned is `discord`. It holds the bot token (through PDP) and a navi credential with the gateway role, which may set `author` on a post.

Inbound, it receives Discord Gateway events (MESSAGE_CREATE, MESSAGE_UPDATE, MESSAGE_DELETE, THREAD_CREATE), maps the channel to a room through the room's bindings and the user to a member through `Accounts`, and calls `PostMessage` with the platform message as `external` and `client_id` set to the platform's message ID. A platform that redelivers an event posts it once.

Outbound, it follows `Feed` for its rooms from its last cursor, which it stores in a JetStream key-value bucket. For each event that did not come from its own platform, it posts, edits or deletes the platform message and records the platform IDs on the message with `ExternalRef`, so the next edit finds it. A room message maps to a message in the bound Discord channel and its thread to a Discord thread started from that message. A fork is a new channel message, with its own thread, that links to the source thread. A message posted in a Discord thread the room does not know (one a person started by hand) opens a room thread bound to it.

Discord rendering: markdown passes through (Discord supports the subset the parts use), mentions become `<@id>` for members with a Discord account, choices become message components (buttons), and a reply longer than 2000 characters is split across messages, each recorded in the message's external refs. A turn in progress is shown as a placeholder message that the gateway edits, at most once every few seconds to stay under Discord's rate limits.

## Workflows

```go
// Room is the workflow of one room. Its ID is RoomWorkflowID(room).
func Room(ctx workflow.Context, state *RoomState) error

// Thread is the workflow of one thread, a child of its room. Its ID is
// ThreadWorkflowID(room, thread).
func NewThread(options Options) func(ctx workflow.Context, state *ThreadState) error
```

The room takes updates `post`, `fork`, `update-room`, `stop`, `edit-message`, `delete-message`, `add-reaction`, `remove-reaction`, `mark-read` and `set-preferences`, and the signal `thread-activity` from its threads. `post` without a thread allocates the thread ID, publishes the message, starts the thread child and returns the thread and message IDs. `post` to a thread is forwarded to the thread child as a signal (a workflow cannot send another an update) and returns once the signal is delivered, not when the reply is done. The thread is started with `ParentClosePolicy` abandon and signalled by ID, so it outlives the room's continue-as-new. Each update checks `client_id` against the room's recent IDs before doing anything, so a retry after a timeout returns the first result.

Events are published by an activity in the workflow that made the change, with the event ID (recorded in history before the publish) as the JetStream message ID. JetStream drops a copy only within its duplicate window, so readers also drop an event whose ID they have already applied (`stream.Rooms.Read` keeps the last 4096 IDs of the read). A reader that resumes from a cursor cannot know the IDs before it, so a copy stored after the window and read after the cursor would pass twice. A publish retries for seconds, far inside the window of ten minutes, so this is a hazard of an outage, not of normal running.

A turn runs with the identity that the room resolved when it handed the message to the thread: the room puts the member's models and credentials, or the room's, in the message (`Inbound`), so the thread does not read the room's settings. A change of the room's settings reaches a thread with its next message. The room trusts the author of a request, including `admin` and a platform account: its callers (the RoomService handler and the gateways) set them from who is authenticated, and Temporal's access is the boundary.

The room decides at a post whether it wakes the agent (see "Who answers") and tells the thread with `Inbound.hold`. The thread keeps what it was told and starts a turn only for a message that is not held and not quiet.

A turn that fails (the session cannot open, the harness refuses every model) consumes the messages it was to answer: the failure is in its `TurnEnded` event and the people send again, as in a chat. Requeueing them would loop on a failure that does not pass. A post that fails after its message was published (the thread cannot be signalled) is not remembered, so a retry publishes the message again; the events come first so that a reply never precedes its question.

An app configures rooms the way it configures chats, with options it passes to the worker: the `SessionSpec` template, the prompt text the agent reads, the tools, and the permission handler. The SDK holds no prompt text.

## In navi

Rooms are how people use p7 in navi. A person starts work by posting in a room, and the agent answers in the thread. What follows is the shape of navi's page, which the app (protocol7-selfdev) builds. The SDK holds none of it, except that a thread can say which record in the app it was made for (`ThreadRef.external`).

- **Rooms are the way to use navi, not chats.** Rooms is the first item of the navigation and the home page: it lists the project's rooms with their latest threads. A project has one room that its workflows write to (named in navi's settings); the others are for people. Trace is for inspecting work.
- **A thread is idle, working or failed.** A thread whose turn ended is idle: nothing is owed to it, and no page says "your turn", sorts by it or notifies about it. What asks a person is an open escalation (an explicit question) and a pull request handed over. The header counts running work, failures and open escalations, and the escalation counter opens the escalation's thread.
- **Work chats are in the trace.** A chat that a workflow started (issue work, a feature request, a review, a project request, the learning curator, a sub-chat of any of them) is not in a list of chats. It is shown from the work trace: the Workflows view of the issue, pull request or request that started it, with the chat's transcript, status, stop and guidance as before, and links to its parent and its children. A workflow that is a thread (`room/<room>/thread/<thread>`) opens in its room. `ChatService` is unchanged, because workflows start chats through it.
- **Escalations go to the room.** An escalation that needs a person (the handler forwarded or declined it) appears as a thread in the project's room: a quiet message, so no turn runs, whose `external` is `{platform: "navi", channel: "escalation", message: <escalation id>}`. The thread's index entry carries it, so navi finds the thread of an escalation, and the escalation of a thread, without reading the log. A reply in that thread is the answer: navi resolves the escalation the way the escalation page does, with the replier's identity and the same checks, and then records the reply in the thread, quiet. A reply that the escalation refuses (it ended, or someone answered first) is not posted and the person is told why. A thread of an escalation cannot be forked. The escalation page stays as the detail view and links to the thread.
- **Legacy chats.** The chats that people started by hand before rooms are not migrated. They are not in the navigation: the trace has them as a filter ("hand-started chats"), and old `/c/<id>` links still open.
- **No new chat.** The "New chat" page and button are removed once posting in a room works end to end on the deployed navi.
- **The dock.** The dock lists the threads the person posted in or was mentioned in, the latest activity first, each with an unread dot. There is no list of threads that wait.
- **Unread, and "threads I'm in".** The room keeps what each member has read (`MarkRead`, `RoomState.reads`), so it follows the person across devices, and `ListRooms` and `GetRoom` return the unread counts. The rooms page marks unread threads, marks the open thread read with the time of its newest message, and polls the rooms to show new activity. "Threads I'm in" are the threads the person posted in (`ThreadRef.participants`) and those that mention them. The index does not say who is mentioned, so navi reads the mentions from the log (`GET /api/projects/<project>/mentions`). A `ThreadRef.mentions` would let the page do without that read.

## Phases

1. SDK (built): `room.proto` and generated code, `pkg/orchestration/room` (Room and Thread workflows, the log, the idle and reopen logic, a Temporal client), the room stream in `pkg/transport/stream`, `p7.TextPrompt.Models`, and a test with the real shim and a scripted agent on the Temporal dev server and an embedded NATS that runs a room message, a thread reply, a quiet message, a stop, two queued messages, a fork, an idle close and a resumed feed. Phase 2 added the progress events, edit, delete and ListMessages to it. The Slack-like pieces (when the agent answers, thread summaries, reactions, read state, typing and presence, room candidates) came after. An app registers the rooms with `room.Register(worker, room.Options{...})`: the prompt, the session template, the tools and the permission handler are its own.
2. navi: the RoomService handler in protocol7-selfdev, the rooms UI (room list, room view with threads, thread view with fork from a message, live replies from the feed), room settings with members and identities, and the navi page described in "In navi": rooms as the home page, work chats in the trace, escalations as threads.
3. Discord gateway, with one room bound to a test channel on our server.

## Decisions to confirm

- The log is JetStream, not Postgres, for the first version.
- A turn uses the identity of the first queued message's author.
- Shell credentials are per session, not per member.
- Fork briefs a new session from the source's snapshot and transcript instead of forking the ACP conversation.

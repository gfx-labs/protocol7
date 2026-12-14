# API schemas with Connect

Status: pilot steps 1, 2 and 4 are built (protocol7 #39, protocol7-selfdev #136). Step 3, the React chat pages calling `ChatService`, is not.

## Goal

navi's HTTP API gets one schema that the server, the web UI and other clients are generated from. Before the pilot, `protocol7-selfdev/pkg/web/server.go` registered 47 routes by hand, and a hand-written TypeScript types file in its page restated their JSON shapes ("as far as the page reads them"). Nothing checked that the two agreed. Tenants' own tools and the `p7` CLI would also get typed clients from the same schema.

## Decision

- Protobuf schemas in protocol7, served and called with connect-go v2 (`connectrpc.com/connect/v2`, v2.0.2) and Connect-ES in the browser.
- The Connect protocol is plain HTTP. Unary calls are `POST /<package>.<Service>/<Method>` with a JSON or binary body, so curl, the tailnet ingress and navi's `Tailscale-User-Login` identity keep working unchanged.
- v2 specifics that matter here: handlers and clients take plain messages (no `connect.Request` wrapper), services register on a `connect.Server` mounted with `connecthttp.Mount`, interceptors are `connect.ServerInterceptor` functions that apply to every service on a server, and `connectinprocess` runs a client against a server with no listener, which is how the handler tests run.

## Temporal payloads

The same protobuf messages are the Temporal contract. Workflow inputs and results, signals, queries, updates and activity inputs and results between navi and app workers are `navi.v1` messages, not hand-written Go structs. The Go SDK's default data converter already encodes proto messages, so this uses Temporal's own mechanism and adds no converter.

- `pkg/domain/navi` keeps the names (workflow types, task queue, signal, query and update names, search attributes, memo keys) and helpers as functions over the generated types. Its Go structs are replaced by aliases to `naviv1` messages, then removed.
- The ChatService messages and the chat workflow's state are the same message, so the API and the workflow cannot drift apart.
- `buf breaking` guards the Temporal contract as well as the API.
- No migration. No workflow history has to be carried over: when the switch lands, running executions are terminated and start again from navi. This was decided on 2026-11-19, when nothing important was running.
- App flows that stay in their own repo (oku-review's reviewers and releases, protocol7-selfdev's issue and review flows) define their own protobuf packages in their repo the same way, for example `okureview.release.v1`, generated with the same buf setup.

## What it does not cover

- **A2A and MCP.** Fixed external protocols, served with a2a-go and the MCP SDK.
- **The GitHub and Linear webhooks.** Their payloads are defined upstream.
- **Byte streams and pages**: artifacts, blobs, the board preview (`/chats/{id}/preview/...`) and static files stay plain HTTP handlers on the same mux.

## Layout

```
protocol7/
  proto/navi/v1/*.proto        schemas, one file per service
  buf.yaml, buf.gen.yaml       lint, breaking-change check, generation
  pkg/transport/naviapi/       generated Go: messages and naviv1connect
  web/naviapi/                 generated TypeScript (protoc-gen-es), published as an npm package or vendored
```

Generated code is committed, so building protocol7 or an app needs only Go. CI runs `buf lint`, `buf breaking` against master, and `buf generate` with a clean-diff check.

Package `navi.v1`. Breaking changes go into `navi.v2` side by side.

## Services

Grouped by what the page does, from the current routes:

| Service | Methods (current route) |
|---|---|
| `IdentityService` | `GetMe` (`GET /api/me`), `ListModels` |
| `PolicyService` | `GetPolicy`, `PutPolicy` (admin only) |
| `ChatService` | `ListChats`, `ListArchivedChats`, `ListSessions`, `GetChat`, `CreateChat`, `SendMessage`, `Stop`, `StopDiscard`, `Dequeue`, `Close`, `Archive`, `Unarchive`, `WatchChat` (server stream, replaces the SSE `events` route) |
| `EscalationService` | `ListEscalations`, `GetEscalation`, `Answer`, `Review` |
| `LearningService` | `ListLearnings`, `Decide` |
| `WorkflowService` | `ListWorkflows`, `GetWorkflow`, `Retry`, `Cancel` |
| `ScannerService` | `GetScanner`, `Pause`, `Resume` |
| `GitHubService` | `ListGitHub`, `GetPull`, `ListReviews`, `FileReview` |
| `ProjectService` | `Health`, `ListErrors`, `ListArtifacts` |
| `BoardService` | `GetBoard`, `WatchBoard` (server stream) |

Every project-scoped request carries `string project = 1`. Each method is marked view, modify or admin with a custom method option (`navi.v1.access`). One server interceptor reads the option, resolves the caller from the identity header and checks the access policy. This replaces the `inProject(needView, ...)` wrappers, and a method with no option fails a test, so a new method cannot ship without an access level.

Server streams use the Connect protocol's streaming over HTTP/1.1 and HTTP/2, which works through the tailnet ingress. The ingress timeout for long-lived streams needs checking in the pilot.

## Web UI

navi's UI becomes a Vite, React and TypeScript app, built in its own project. It imports the generated Connect-ES code from `web/naviapi` as a normal ES module dependency, next to `@connectrpc/connect` and `@connectrpc/connect-web` from npm. Vite bundles all of it, so there is no import map and no runtime vendored into `static/`.

`web/naviapi` is an npm package (`package.json`) whose `src/` is generated by `protoc-gen-es`. The React app depends on it, and on `@bufbuild/protobuf` through it.

## Pilot

`ChatService` first, because it is what A2A, the MCP client and the UI all use.

1. protocol7: buf setup, `proto/navi/v1/chat.proto` and `common.proto`, the access option, generated Go and TS, CI checks.
2. protocol7-selfdev: implement `ChatService` in `protocol7-selfdev/pkg/web` on a `connect.Server` mounted at the same listener, with the access interceptor. The old `/api/projects/{project}/chats...` routes stay and call the same code.
3. protocol7-selfdev: the React chat pages call `ChatService` through the generated client.
4. Tests: one `connectinprocess` test of `ChatService` against the chat workflow on Temporal's test environment, covering access (viewer cannot send, non-member gets nothing), create, send, watch and stop.
5. Measure: binary size, navi memory, and UI load before and after. The project cares about low memory and CPU, so a regression here stops the rollout.

After the pilot, one PR per service, then remove the old routes and `types.d.ts`.

## Clients outside navi

- The `p7 chat` CLI and MCP server keep using A2A for driving chats. Reading lists and state (`p7 chat list`) can use `ChatService` once it exists.
- Tenants and apps import `pkg/transport/naviapi` for a typed Go client.

## Not checked yet

- That the tailnet ingress keeps Connect server streams open as long as SSE today.

## Pilot measurements

navi before is image `8d2e3ed4b687-3b13cace5472` (protocol7-selfdev 8d2e3ed). navi after is image `57b8a46407fd-29e6a57333e2` (protocol7-selfdev #136, merge 57b8a46, on protocol7 29e6a57). Image `5f204613489d-29e6a57333e2` rolled out about four minutes later and holds #136 and #137 (the Vite UI) together, so its numbers are not the API change alone. All numbers are from 2026-11-19 (UTC).

### What was run

Binary size of navi (`selfdev`), built locally as the Dockerfile builds it (`CGO_ENABLED=0 go build -trimpath ./cmd/selfdev`):

| Build | Bytes |
|---|---|
| master 7a17ea4, before | 50,444,659 |
| connect-chat branch, after | 51,356,758 |
| Difference | +912,099 (+1.8%) |

navi pod memory, `kubectl top pod` in namespace `navi` (limit 256Mi, request 48Mi):

| Time | Image | Pod age | CPU | Memory |
|---|---|---|---|---|
| 03:48 | `8d2e3ed4b687` (before) | 23 min | 4m | 38Mi |
| 03:54 | `57b8a46407fd` (after) | under 1 min | 57m | 30Mi |
| 03:55 | `57b8a46407fd` (after) | 2 min | 4m | 32Mi |
| 03:56 | `57b8a46407fd` (after) | 3 min | 4m | 32Mi |
| 03:58 | `5f204613489d` (after, with #137) | 1 min | 5m | 26Mi |
| 04:00 | `5f204613489d` (after, with #137) | 3 min | 4m | 30Mi |
| 04:01 | `5f204613489d` (after, with #137) | 4 min | 4m | 29Mi |

Memory did not rise. The samples are single readings of young pods, so they show no regression, not a saving.

Live calls through `kubectl port-forward svc/navi 18788:8787`:

| Call | Before | After |
|---|---|---|
| `ListChats` `{"project":"selfdev"}` as eddy@gfxlabs.io | 405 (no such route) | 200, 27 chats, 5,400 bytes, 0.35 s |
| `GET /api/projects/selfdev/chats` as eddy@gfxlabs.io | 200, 27 chats, 5,283 bytes, 0.30 s | 200, 27 chats, 5,283 bytes, 0.41 s |
| `ListChats` as nobody@example.com | | 403 `permission_denied`, "has no access to navi" |
| `ListChats` with no login header | | 403 `permission_denied` |
| `CreateChat` as nobody@example.com | | 403 `permission_denied` |
| `ListChats` `{"project":"nope"}` as eddy@gfxlabs.io | | 404 `not_found` |
| `WatchChat` (Connect streaming, JSON) as eddy@gfxlabs.io | | first message is the chat's state (curl stopped after 4 s) |

Tests: `TestEveryMethodHasAnAccessLevel`, `TestAMethodWithoutAnAccessLevelIsRefused`, and `TestChatService`, which runs `ChatService` through `connectinprocess` against the chat workflow on a Temporal dev server with an embedded NATS for session events. It covers an unknown login, no login and a member of another project refused, a viewer refused on `CreateChat`, `SendMessage` and `Stop`, then create, send, watch (state and session events) and stop. The protocol7 `proto` CI job ran `buf lint`, skipped `buf breaking` because master had no `proto/` yet, and found `buf generate` output identical to the committed code, with no Buf Schema Registry fetch.

### What was not run

- A viewer-only login against the live navi. The live access policy has no users besides the two bootstrap admins, and the policy was not changed to make one. The viewer refusals are covered by `TestChatService` only.
- UI load time. Step 3 is not built, so the page does not call `ChatService` yet.
- A server stream through the tailnet ingress. `WatchChat` was checked through a port forward only, for 4 seconds.
- Memory over hours or under load, and CPU beyond single `kubectl top` readings.
- Binary size from the CI image build. The image build log does not print the binary's size, so the sizes above are local builds of the same commands.

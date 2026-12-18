package session

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"time"

	acp "github.com/gfx-labs/go-acp"

	"github.com/gfx-labs/protocol7/pkg/domain"
	"github.com/gfx-labs/protocol7/pkg/execution/acpshim"
	"github.com/gfx-labs/protocol7/pkg/execution/journal"
	"github.com/gfx-labs/protocol7/pkg/execution/snapshot"
	"github.com/gfx-labs/protocol7/pkg/internal/util"
)

// Version is sent to the harness as the client version.
const Version = "0.0.0"

// DefaultIdleLimit is how long a session's processes are kept with no turn
// running when its request names no limit.
const DefaultIdleLimit = 15 * time.Minute

const (
	// answerGrace is how long the journal may trail the answer to a prompt.
	// The shim journals an answer before it forwards it, so this only covers
	// the journal reader waking up.
	answerGrace = 10 * time.Second
	// cancelGrace bounds how long a harness may take to end a cancelled turn.
	cancelGrace = 2 * time.Minute
)

// ErrDetached is returned by RunTurn when its caller went away. The turn
// keeps running, and a repeated RunTurn with the same turn ID picks it up.
var ErrDetached = errors.New("detached from a running turn")

// ErrModelRefused is returned by RunTurn when the harness accepts none of the
// models the turn may use.
var ErrModelRefused = errors.New("the harness accepts none of the turn's models")

// ErrClosed is returned for a session that was closed.
var ErrClosed = errors.New("the session is closed")

// ErrHarnessStopped is returned when the harness exited before the session
// was ready for a prompt. The error carries the end of what it printed.
var ErrHarnessStopped = errors.New("the agent harness stopped while it started")

// Harness says how the agent harness is started. It speaks ACP on its
// standard input and output.
type Harness struct {
	Command string
	Args    []string
	// Env is added to the worker's own environment (KEY=VALUE).
	Env []string
	// ModelsFlag is the flag that takes a session's model list, joined with
	// commas. towa's is "--models". Empty leaves the list out, and the
	// harness uses its own configuration.
	ModelsFlag string
	// StoreFlag is the flag that takes the directory where the harness keeps
	// its conversations, as an absolute path. towa's is "--store.root". It
	// is passed, with a directory inside the session's, only when the manager
	// keeps snapshots, so that a snapshot holds the conversation. Empty
	// leaves the harness's own place, and a snapshot then has no conversation:
	// after a restore the harness cannot load it, and the next turn starts
	// a new one from a summary of the journal.
	StoreFlag string
}

// Config configures a Manager.
type Config struct {
	// Root holds one directory per session. It should be short: the shim's
	// socket path is under it and may be at most 107 bytes.
	Root string
	// ShimBinary is the p7acpshim command.
	ShimBinary string
	Harness    Harness
	// Publisher receives the journal's frames. Nil publishes nothing.
	Publisher Publisher
	// Tools runs the calls of sessions opened with tools. Nil offers no
	// tools to any session.
	Tools  ToolCaller
	Logger *slog.Logger
	// Retention is how long a closed session's directory (its workspace,
	// journal and shim files) stays on disk after Close, so that its journal
	// stays readable for a while. Zero is DefaultRetention. A negative value
	// keeps the directories for ever. Close removes the directory once the
	// time has run out, and Sweep and Retain do it for the sessions that no
	// Close visits again. A session that is open is never removed.
	Retention time.Duration
	// Now is the clock. Nil is time.Now. Tests set it.
	Now func() time.Time
}

// Manager runs sessions on this machine.
type Manager struct {
	config Config
	log    *slog.Logger

	// snapshots, if set, keeps a copy of each session's directory.
	snapshots *snapshot.Store
	// restoring serializes restores from a snapshot.
	restoring sync.Mutex
	// snapshotLocks serializes writing a session's snapshot with deleting it.
	snapshotLocks util.KeyedMutex
}

// NewManager returns a manager, creating its root directory.
func NewManager(config Config) (*Manager, error) {
	if config.Root == "" || config.ShimBinary == "" || config.Harness.Command == "" {
		return nil, errors.New("session manager: Root, ShimBinary and Harness.Command are required")
	}
	if err := os.MkdirAll(config.Root, 0o700); err != nil {
		return nil, fmt.Errorf("session manager: create root: %w", err)
	}
	logger := config.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	return &Manager{config: config, log: logger}, nil
}

// Open creates a session: its workspace with every input placed in it, its
// shim and a conversation in the harness. Opening an ID that exists returns
// the existing session.
func (m *Manager) Open(ctx context.Context, request domain.SessionRequest) (domain.SessionHandle, error) {
	var handle domain.SessionHandle
	if err := checkID(request.ID); err != nil {
		return handle, err
	}
	// A session that was snapshotted is not opened again: it comes back.
	if _, err := m.Restore(ctx, request.ID); err != nil {
		return handle, fmt.Errorf("open session %s: %w", request.ID, err)
	}
	rec, err := m.load(request.ID)
	switch {
	case isMissing(err):
		if err := os.MkdirAll(m.workspace(request.ID), 0o755); err != nil {
			return handle, fmt.Errorf("create workspace of session %s: %w", request.ID, err)
		}
		rec = record{ID: request.ID, Request: request}
		if err := m.save(rec); err != nil {
			return handle, err
		}
	case err != nil:
		return handle, err
	case rec.Closed:
		return handle, fmt.Errorf("open session %s: %w", request.ID, ErrClosed)
	}

	// An earlier attempt may have placed some inputs. Each is recorded as it
	// is placed, so its commit is resolved once.
	for index := len(rec.Inputs); index < len(rec.Request.Inputs); index++ {
		resolved, err := materialize(ctx, m.workspace(rec.ID), m.gitCacheDir(), rec.Request.Inputs[index])
		if err != nil {
			return handle, fmt.Errorf("open session %s: %w", rec.ID, err)
		}
		rec.Inputs = append(rec.Inputs, resolved)
		if err := m.save(rec); err != nil {
			return handle, err
		}
	}

	p := newPump(ctx, m, rec.ID, "")
	client, _, err := m.ensure(ctx, &rec)
	if err != nil {
		return handle, fmt.Errorf("open session %s: %w", rec.ID, err)
	}
	client.Close()
	if err := p.catchUp(ctx); err != nil {
		m.log.Warn("publish the journal after opening", "session", rec.ID, "error", err)
	}
	m.snapshotAfter(ctx, rec.ID, "open", nil)
	return domain.SessionHandle{ID: rec.ID, Inputs: rec.Inputs}, nil
}

// workingDirectory is where the harness starts and where its conversation's
// working directory is.
func (m *Manager) workingDirectory(rec record) (string, error) {
	if rec.Request.WorkingDirectory == "" {
		return m.workspace(rec.ID), nil
	}
	return insideWorkspace(m.workspace(rec.ID), rec.Request.WorkingDirectory)
}

// ensure makes the session ready for a prompt: its shim running, and its
// conversation open in the harness behind that shim. A shim that was started
// since the conversation was last open runs a new harness process, which has
// to load the conversation. If it cannot, a new conversation is opened and
// seed is a summary of the journal to put in front of the next prompt.
func (m *Manager) ensure(ctx context.Context, rec *record) (client *acpshim.Client, seed string, err error) {
	dir := m.shimDir(rec.ID)
	workingDirectory, err := m.workingDirectory(*rec)
	if err != nil {
		return nil, "", err
	}
	logged := acpshim.LogSize(dir)
	started := !acpshim.Alive(dir)
	if started {
		lease := rec.Request.IdleLimit
		if lease <= 0 {
			lease = DefaultIdleLimit
		}
		args := append([]string(nil), m.config.Harness.Args...)
		if m.config.Harness.ModelsFlag != "" && len(rec.Request.Models) > 0 {
			args = append(args, m.config.Harness.ModelsFlag+"="+strings.Join(rec.Request.Models, ","))
		}
		if m.snapshots != nil && m.config.Harness.StoreFlag != "" {
			store, err := m.harnessDir(rec.ID)
			if err != nil {
				return nil, "", err
			}
			args = append(args, m.config.Harness.StoreFlag+"="+store)
		}
		spec := acpshim.Spec{
			Session: rec.ID, Command: m.config.Harness.Command, Args: args, Env: m.config.Harness.Env,
			WorkingDirectory: workingDirectory, Lease: lease,
		}
		if err := acpshim.WriteSpec(dir, spec); err != nil {
			return nil, "", err
		}
		if err := acpshim.Start(ctx, m.config.ShimBinary, dir); err != nil {
			return nil, "", err
		}
	}

	tools := m.tools(*rec)
	client, err = acpshim.Connect(ctx, dir, tools, m.log)
	if err != nil {
		// A harness that exits at once can take its shim down before the
		// connection is made.
		if started {
			err = m.harnessStopped(rec.ID, logged, err)
		}
		return nil, "", err
	}
	defer func() {
		if err != nil {
			client.Close()
			client = nil
			// An answer from the harness means it runs. Any other failure
			// may be the harness going away: a closed connection or a
			// failed write, depending on timing.
			if _, answered := errors.AsType[*acp.RequestError](err); !answered && ctx.Err() == nil {
				err = m.harnessStopped(rec.ID, logged, err)
			}
		}
	}()
	initialized, err := client.Initialize(ctx, acp.Implementation{Name: "protocol7", Version: Version})
	if err != nil {
		return client, "", err
	}
	if len(tools.Specs) > 0 && !initialized.AgentCapabilities.McpCapabilities.Acp {
		return client, "", fmt.Errorf("session %s has tools, and the harness does not take MCP servers over ACP (towa does from 0.4.0)", rec.ID)
	}

	switch {
	case rec.ACPSession == "":
		// A new conversation.
	case rec.ShimPid == client.ShimPid():
		return client, "", nil
	case initialized.AgentCapabilities.LoadSession:
		err = client.LoadSession(ctx, rec.ACPSession, workingDirectory)
		if err == nil {
			rec.ShimPid = client.ShimPid()
			return client, "", m.save(*rec)
		}
		if _, refused := errors.AsType[*acp.RequestError](err); !refused {
			return client, "", err
		}
		// A load that the harness refuses would be refused on every retry.
		m.log.Warn("the harness could not load the conversation, starting a new one from a summary", "session", rec.ID, "error", err)
		seed = acpshim.Summarize(dir)
	default:
		seed = acpshim.Summarize(dir)
	}

	rec.ACPSession, err = client.NewSession(ctx, workingDirectory)
	if err != nil {
		return client, "", err
	}
	rec.ShimPid = client.ShimPid()
	err = m.save(*rec)
	return client, seed, err
}

// harnessStopped turns a connection that failed or closed while the session
// was made ready into ErrHarnessStopped, if the shim is gone. A shim that
// still runs closed the connection for a newer client.
func (m *Manager) harnessStopped(session string, logged int64, err error) error {
	dir := m.shimDir(session)
	// The connection fails a moment before the shim has exited.
	for deadline := time.Now().Add(2 * time.Second); acpshim.Alive(dir); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			return err
		}
	}
	stopped := fmt.Errorf("%w: %s", ErrHarnessStopped, acpshim.ExitReason(dir))
	if output := acpshim.LastOutput(dir, session, logged); output != "" {
		stopped = fmt.Errorf("%w. Its last output:\n%s", stopped, output)
	}
	return stopped
}

// TurnControl lets the caller of RunTurn watch a turn and leave it.
type TurnControl struct {
	// Detach, when closed, makes RunTurn return ErrDetached and leave the
	// turn running. A worker closes it when it shuts down.
	Detach <-chan struct{}
	// Beat is called every two seconds while the turn runs.
	Beat func()
}

// RunTurn sends one prompt and returns when the turn has ended. The turn ID
// makes it repeatable: a turn that ended returns its recorded result, and a
// turn that is running is waited for, never prompted again.
//
// Cancelling ctx asks the agent to stop the turn. RunTurn then still waits
// for the turn to end and returns its result, with the stop reason the
// agent gave.
//
// When the manager keeps snapshots, one is written once the turn has ended.
// A snapshot that fails is logged and does not fail the turn.
func (m *Manager) RunTurn(ctx context.Context, request domain.TurnRequest, control TurnControl) (domain.TurnResult, error) {
	if request.Turn != "" {
		// A restore of a large snapshot takes longer than the activity's
		// heartbeat timeout.
		stop := util.StartHeartbeat(ctx, snapshotBeat, control.Beat)
		_, err := m.Restore(ctx, request.Session)
		stop()
		if err != nil {
			return domain.TurnResult{}, fmt.Errorf("run turn in session %s: %w", request.Session, err)
		}
	}
	result, err := m.runTurn(ctx, request, control)
	if err == nil {
		m.snapshotAfter(ctx, request.Session, "turn "+request.Turn, control.Beat)
	}
	return result, err
}

func (m *Manager) runTurn(ctx context.Context, request domain.TurnRequest, control TurnControl) (domain.TurnResult, error) {
	var none domain.TurnResult
	if request.Turn == "" {
		return none, errors.New("run turn: a turn ID is required")
	}
	rec, err := m.load(request.Session)
	if err != nil {
		return none, err
	}
	if rec.Closed {
		return none, fmt.Errorf("run turn in session %s: %w", rec.ID, ErrClosed)
	}
	dir := m.shimDir(rec.ID)

	// The journal outlives this call. Reading and publishing it must not
	// stop when ctx is cancelled, because a cancelled turn still has to be
	// followed to its end.
	background := context.WithoutCancel(ctx)
	p := newPump(background, m, rec.ID, request.Turn)
	if err := p.catchUp(background); err != nil {
		return none, err
	}
	if p.ended() {
		return p.result(), nil
	}

	var client *acpshim.Client
	answered := make(chan error, 1)
	if p.started() {
		// An earlier attempt sent the prompt. The turn is running, or the
		// session's processes stopped during it.
		if !acpshim.Alive(dir) {
			return interrupted(p), nil
		}
		if client, err = acpshim.Connect(ctx, dir, m.tools(rec), m.log); err != nil {
			return none, err
		}
		defer client.Close()
		if err := p.catchUp(background); err != nil {
			return none, err
		}
		if p.ended() {
			return p.result(), nil
		}
		if !client.Busy() {
			// This shim was started after the prompt was sent.
			return interrupted(p), nil
		}
	} else {
		var seed string
		if client, seed, err = m.ensure(ctx, &rec); err != nil {
			return none, err
		}
		defer client.Close()
		if err := p.catchUp(background); err != nil {
			return none, err
		}
		if err := setModels(ctx, client, rec.ACPSession, request.Models); err != nil {
			return none, fmt.Errorf("turn %s of session %s: %w", request.Turn, rec.ID, err)
		}
		prompt, err := promptRequest(rec.ACPSession, request, seed)
		if err != nil {
			return none, err
		}
		go func() {
			_, err := client.Prompt(prompt)
			answered <- err
		}()
	}

	followCtx, stopFollowing := context.WithCancel(background)
	ended := make(chan struct{})
	followed := make(chan error, 1)
	go func() { followed <- p.follow(followCtx, func() { close(ended) }) }()
	defer func() {
		stopFollowing()
		<-followed
	}()

	beat := time.NewTicker(2 * time.Second)
	defer beat.Stop()
	cancelled := ctx.Done()
	connectionClosed := client.Closed()
	var deadline <-chan time.Time
	var pending error
	for {
		select {
		case <-ended:
			return p.result(), nil

		case err := <-answered:
			// The answer is in the journal before it reaches this client, so
			// the journal reader ends the turn next. An answer that is an
			// error is a turn that failed, and it is in the journal too.
			answered = nil
			connectionClosed = nil
			if errors.Is(err, acpshim.ErrShimGone) {
				pending = m.connectionLost(rec.ID, err)
			} else if err != nil {
				pending = fmt.Errorf("turn %s of session %s: %w", request.Turn, rec.ID, err)
			} else {
				pending = fmt.Errorf("turn %s of session %s: the prompt was answered and the journal does not show it", request.Turn, rec.ID)
			}
			deadline = time.After(answerGrace)

		case <-connectionClosed:
			// Waiting for a turn another attempt started, and the shim closed
			// the connection.
			connectionClosed = nil
			pending = m.connectionLost(rec.ID, acpshim.ErrShimGone)
			deadline = time.After(answerGrace)

		case <-deadline:
			if errors.Is(pending, errInterrupted) {
				return interrupted(p), nil
			}
			return none, pending

		case <-cancelled:
			cancelled = nil
			if err := client.Cancel(background, rec.ACPSession); err != nil {
				return none, fmt.Errorf("cancel turn %s of session %s: %w", request.Turn, rec.ID, err)
			}
			if deadline == nil {
				pending = fmt.Errorf("turn %s of session %s: the harness did not end the turn within %s of a cancel", request.Turn, rec.ID, cancelGrace)
				deadline = time.After(cancelGrace)
			}

		case <-control.Detach:
			return none, fmt.Errorf("turn %s of session %s: %w", request.Turn, rec.ID, ErrDetached)

		case <-beat.C:
			if control.Beat != nil {
				control.Beat()
			}
		}
	}
}

// setModels sets the first of models that the harness accepts. A harness that
// is gone or fails in another way than refusing the model is an error of its
// own, which the turn's retries may get past.
func setModels(ctx context.Context, client *acpshim.Client, acpSession string, models []string) error {
	var refusals []string
	for _, model := range models {
		err := client.SetModel(ctx, acpSession, model)
		if err == nil {
			return nil
		}
		if _, answered := errors.AsType[*acp.RequestError](err); !answered {
			return err
		}
		refusals = append(refusals, fmt.Sprintf("%s: %v", model, err))
	}
	if len(refusals) == 0 {
		return nil
	}
	return fmt.Errorf("%w: %s", ErrModelRefused, strings.Join(refusals, "; "))
}

var errInterrupted = errors.New("the session's processes stopped during the turn")

// connectionLost says what a closed connection means. A shim that is gone
// took the turn with it. A shim that still runs closed this connection for a
// newer one, and the turn goes on.
func (m *Manager) connectionLost(session string, cause error) error {
	if !acpshim.Alive(m.shimDir(session)) {
		return errInterrupted
	}
	return fmt.Errorf("session %s: another client took the shim's connection: %w", session, cause)
}

// interrupted is the result of a turn whose processes stopped before it
// ended. What the agent did until then is in the journal.
func interrupted(p *pump) domain.TurnResult {
	result := p.result()
	result.StopReason = domain.StopInterrupted
	result.Failure = &domain.TurnFailure{Message: errInterrupted.Error()}
	return result
}

// promptRequest builds the session/prompt of a turn. The turn ID travels in
// the request's _meta, which the journal keeps, so a later attempt can tell
// that the prompt was sent.
func promptRequest(acpSession string, request domain.TurnRequest, seed string) (acp.PromptRequest, error) {
	var blocks []acp.ContentBlock
	for _, text := range []string{seed, request.Context} {
		if text != "" {
			blocks = append(blocks, acp.ContentBlock{Text: &acp.ContentBlockText{Type: "text", Text: text + "\n\n"}})
		}
	}
	contextBlocks := len(blocks)
	if request.Prompt == "" {
		return acp.PromptRequest{}, errors.New("run turn: the prompt is empty")
	}
	blocks = append(blocks, acp.ContentBlock{Text: &acp.ContentBlockText{Type: "text", Text: request.Prompt}})
	return acp.PromptRequest{
		SessionId: acp.SessionId(acpSession),
		Prompt:    blocks,
		Meta:      map[string]any{journal.MetaKey: journal.PromptMeta{Turn: request.Turn, ContextBlocks: contextBlocks}},
	}, nil
}

// Close stops the session's processes and marks it closed. Its workspace and
// journal stay on disk. Its snapshot is deleted: a closed session is not
// restored. Closing a closed session does nothing.
func (m *Manager) Close(ctx context.Context, request domain.CloseRequest) error {
	rec, err := m.load(request.Session)
	if isMissing(err) {
		// The machine may have lost the session while its snapshot is still
		// there.
		return m.deleteSnapshot(ctx, request.Session)
	}
	if err != nil {
		return err
	}
	if err := acpshim.Stop(ctx, m.shimDir(rec.ID)); err != nil {
		return fmt.Errorf("close session %s: %w", rec.ID, err)
	}
	if !rec.Closed {
		rec.Closed, rec.ClosedAt = true, m.now()
		if err := m.save(rec); err != nil {
			return err
		}
	}
	if err := m.deleteSnapshot(ctx, rec.ID); err != nil {
		return err
	}
	// A close that comes after the retention (a repeated one) removes the
	// files at once, and the sweep does the rest.
	if _, err := m.purgeIfDue(ctx, rec); err != nil {
		m.log.Warn("remove a closed session from disk failed", "session", rec.ID, "error", err)
	}
	return nil
}

func (m *Manager) deleteSnapshot(ctx context.Context, id string) error {
	if m.snapshots == nil {
		return nil
	}
	defer m.snapshotLocks.Lock(id)()
	return m.snapshots.Delete(ctx, id)
}

// State says whether a session was opened here and whether it was closed.
func (m *Manager) State(session string) (domain.SessionState, error) {
	state := domain.SessionState{Session: session}
	rec, err := m.load(session)
	if isMissing(err) {
		return state, nil
	}
	if err != nil {
		return state, err
	}
	state.Exists, state.Closed = true, rec.Closed
	return state, nil
}

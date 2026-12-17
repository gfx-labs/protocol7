package learning

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/gfx-labs/protocol7/pkg/domain/navi"

	"go.temporal.io/api/serviceerror"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/sdk/client"
)

// TaskQueue is the app worker's queue, where the learning workflow runs. It
// is the base chat's TaskQueue, and a test says so.
const TaskQueue = navi.TaskQueue

// ListLimit bounds the entries one read returns, the newest first.
const ListLimit = navi.LearningListLimit

// Store is the log, read and written through the Temporal client of the
// project's namespace.
type Store struct {
	Client client.Client
}

// ErrExists is returned by Record for an ID that is recorded already. The
// entry is then not changed.
var ErrExists = errors.New("this learning is recorded already")

// Record starts the entry's workflow. The ID makes it idempotent: an
// activity that is retried records the entry once.
func (s Store) Record(ctx context.Context, entry Entry) error {
	entry.Normalize()
	if err := entry.Validate(); err != nil {
		return err
	}
	_, err := s.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:                    WorkflowID(entry.ID),
		TaskQueue:             TaskQueue,
		Memo:                  Memo(entry),
		TypedSearchAttributes: SearchAttributes(entry),
	}, WorkflowName, entry)
	var started *serviceerror.WorkflowExecutionAlreadyStarted
	if errors.As(err, &started) {
		return ErrExists
	}
	return err
}

// openQuery names the open states, so that a log of more than ListLimit
// entries does not hide an old open one behind newer settled ones.
const openQuery = navi.LearningQueryRunning + " AND (SelfdevLearningState = '" + string(Open) + "' OR SelfdevLearningState = '" + string(Proposed) + "')"

// List reads the entries that run (open, accepted and applied), newest first,
// at most ListLimit. Each entry's state is the search attribute's, which a
// decision changes, and its text is the memo's.
func (s Store) List(ctx context.Context) ([]Entry, error) {
	return s.list(ctx, navi.LearningQueryRunning)
}

// ListAll reads the entries that run and the settled ones that Temporal still
// holds, newest first, at most ListLimit. It is what a page that shows how
// entries were settled reads.
func (s Store) ListAll(ctx context.Context) ([]Entry, error) {
	return s.list(ctx, navi.LearningQueryAll)
}

// Open reads the open entries, oldest first. The curator takes them in that
// order, so that none waits for ever behind newer ones.
func (s Store) Open(ctx context.Context) ([]Entry, error) {
	entries, err := s.list(ctx, openQuery)
	if err != nil {
		return nil, err
	}
	open := entries[:0]
	for _, entry := range entries {
		if entry.State.IsOpen() {
			open = append(open, entry)
		}
	}
	slices.Reverse(open)
	return open, nil
}

func (s Store) list(ctx context.Context, query string) ([]Entry, error) {
	return navi.ListLearningExecutions(ctx, s.Client, query, func(execution *workflowpb.WorkflowExecutionInfo) (Entry, string, time.Time, bool) {
		entry, ok := entryOf(execution)
		return entry, entry.ID, entry.Recorded, ok
	})
}

// entryOf reads an entry from a workflow's memo and search attribute. It is
// false for a workflow that holds no entry.
func entryOf(execution *workflowpb.WorkflowExecutionInfo) (Entry, bool) {
	var entry Entry
	state, ok := navi.DecodeLearningExecution(execution, &entry)
	if !ok || entry.ID == "" {
		return Entry{}, false
	}
	if state != "" {
		entry.State = state
	}
	return entry, true
}

// ErrNotFound is returned by Get for an entry that is not in the log.
var ErrNotFound = errors.New("no such learning")

// Get reads one entry, in any state that Temporal still holds: the running
// ones, and a rejected or retired one until its retention ends. Its state is
// the search attribute's.
func (s Store) Get(ctx context.Context, id string) (Entry, error) {
	if !ValidID(id) {
		return Entry{}, ErrNotFound
	}
	response, err := s.Client.DescribeWorkflowExecution(ctx, WorkflowID(id), "")
	var missing *serviceerror.NotFound
	if errors.As(err, &missing) {
		return Entry{}, ErrNotFound
	}
	if err != nil {
		return Entry{}, err
	}
	entry, ok := entryOf(response.GetWorkflowExecutionInfo())
	if !ok {
		return Entry{}, ErrNotFound
	}
	return entry, nil
}

// Decide moves an entry (accept, reject, retire, apply or cover), as an update that the
// workflow refuses when the state does not allow it. It returns the entry
// as it is after.
func (s Store) Decide(ctx context.Context, id string, decision Decision) (Entry, error) {
	var entry Entry
	if err := navi.DecideLearningInto(ctx, s.Client, id, decision, &entry); err != nil {
		return Entry{}, err
	}
	return entry, nil
}

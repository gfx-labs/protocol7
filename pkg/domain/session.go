package domain

import (
	"errors"
	"fmt"
	"path/filepath"
	"regexp"
	"time"
)

// Error types of session activity failures.
const (
	// ErrorSessionClosed and ErrorSessionNotFound are non-retryable failures.
	ErrorSessionClosed   = "SessionClosed"
	ErrorSessionNotFound = "SessionNotFound"
	// ErrorHarnessStopped is retryable: the workflow's retry policy decides how often.
	ErrorHarnessStopped = "HarnessStopped"
	// ErrorModelRefused is non-retryable: the harness accepts none of the
	// models a turn may use, and asking again gets the same answer.
	ErrorModelRefused = "ModelRefused"
)

// Activity names of the core worker.
const (
	ActivityOpenSession  = "p7.OpenSession"
	ActivityRunTurn      = "p7.RunTurn"
	ActivityCloseSession = "p7.CloseSession"
	// ActivityStartSessionPod and ActivityDeleteSessionPod run on the
	// kubernetes backend's queue. The session activities above then run in
	// the session's pod, on its own queue.
	ActivityStartSessionPod  = "p7.StartSessionPod"
	ActivityDeleteSessionPod = "p7.DeleteSessionPod"
	// ActivitySessionState runs on a session's own queue and says whether the
	// session is closed. The kubernetes backend's reconciliation asks it.
	ActivitySessionState = "p7.SessionState"
)

// WorkflowProbeSessionPod is the workflow of the kubernetes backend's queue
// that runs ActivitySessionState on a session's queue for the reconciliation,
// which is not a workflow itself and so cannot run an activity.
const WorkflowProbeSessionPod = "p7.ProbeSessionPod"

// BackendHost runs a session as a process on a named machine.
const BackendHost = "host"

// BackendKubernetes runs each session in a pod of its own, made from a pod
// template that the deployment supplies.
const BackendKubernetes = "kubernetes"

// KubernetesQueue is the queue of the worker that creates and deletes
// session pods.
const KubernetesQueue = "p7-kubernetes"

// SessionQueue is the queue of the worker in a session's pod.
func SessionQueue(session string) string { return "p7-session-" + session }

// Placement says where a session or step runs.
type Placement struct {
	Backend string `json:"backend"`
	// Host names the machine. The host backend requires it.
	Host string `json:"host,omitempty"`
}

// TaskQueue is the core queue a placement's activities are sent to.
func (p Placement) TaskQueue() (string, error) {
	switch p.Backend {
	case BackendHost:
		if p.Host == "" {
			return "", errors.New("placement: the host backend needs a host name")
		}
		return "local-" + p.Host, nil
	case BackendKubernetes:
		return KubernetesQueue, nil
	case "":
		return "", errors.New("placement: no backend named, and there is no default backend yet")
	default:
		return "", fmt.Errorf("placement: backend %q is not implemented", p.Backend)
	}
}

// InputGitClone is a working clone of a repository.
const InputGitClone = "git_clone"

// Input is one thing placed in a session's workspace before it starts.
type Input struct {
	Kind string `json:"kind"`
	// Destination is a path relative to the workspace root.
	Destination string `json:"destination"`
	Repository  string `json:"repository,omitempty"`
	// Ref is a commit, tag or branch. Empty means the default branch.
	Ref string `json:"ref,omitempty"`
	// Branch, if set, is checked out at Ref so the session can commit.
	Branch string `json:"branch,omitempty"`
}

// ResolvedInput records what an input resolved to when the session opened.
type ResolvedInput struct {
	Destination string `json:"destination"`
	Repository  string `json:"repository,omitempty"`
	Ref         string `json:"ref,omitempty"`
	Commit      string `json:"commit,omitempty"`
}

// SessionRequest is the input of ActivityOpenSession.
type SessionRequest struct {
	// ID is chosen by the caller and makes opening idempotent: a session
	// that exists under the ID is attached to, not created again.
	ID     string   `json:"id"`
	Models []string `json:"models,omitempty"`
	Inputs []Input  `json:"inputs,omitempty"`
	// WorkingDirectory is relative to the workspace root.
	WorkingDirectory string `json:"working_directory,omitempty"`
	// IdleLimit is how long the session's processes are kept with nobody
	// connected. The conversation outlives them.
	IdleLimit time.Duration `json:"idle_limit,omitempty"`
	// Tools are offered to the agent as one MCP server over the ACP
	// connection. A call is sent as the update UpdateToolCall to Owner.
	Tools []ToolSpec `json:"tools,omitempty"`
	// Owner is the ID of the workflow that opened the session.
	Owner string `json:"owner,omitempty"`
	// Permissions makes the owner decide the agent's permission requests,
	// each sent as the update UpdatePermission to Owner. False allows them all.
	Permissions bool `json:"permissions,omitempty"`
}

// SessionHandle is the result of ActivityOpenSession.
type SessionHandle struct {
	ID        string          `json:"id"`
	TaskQueue string          `json:"task_queue"`
	Inputs    []ResolvedInput `json:"inputs,omitempty"`
}

// PodRequest is the input of ActivityStartSessionPod and
// ActivityDeleteSessionPod.
type PodRequest struct {
	Session string `json:"session"`
	// Owner is the ID of the workflow that opened the session. It is kept on
	// the pod, so that a pod nobody owns can be found.
	Owner string `json:"owner,omitempty"`
	// OpenTimeout is how long the pod may take to become ready. It is kept
	// on the pod, and a pod that is still not ready after it is deleted.
	// Zero is the backend's default.
	OpenTimeout time.Duration `json:"open_timeout,omitempty"`
}

// PodHandle is the result of ActivityStartSessionPod.
type PodHandle struct {
	Name string `json:"name"`
	// TaskQueue is the queue the worker in the pod polls.
	TaskQueue string `json:"task_queue"`
}

// TurnRequest is the input of ActivityRunTurn.
type TurnRequest struct {
	Session string `json:"session"`
	// Turn identifies the turn. A repeated request with the same value
	// returns the first outcome and never prompts twice.
	Turn string `json:"turn"`
	// Context is sent in front of the prompt and is not shown as the
	// person's message.
	Context string `json:"context,omitempty"`
	Prompt  string `json:"prompt"`
	// Models are the models this turn may use, in order of preference, in the
	// form of SessionRequest.Models. The first the harness accepts is set
	// before the prompt is sent. Empty leaves the session's model alone.
	Models []string `json:"models,omitempty"`
}

// Stop reasons protocol7 adds to those of ACP.
const (
	// StopInterrupted: the session's processes went away during the turn.
	StopInterrupted = "interrupted"
	// StopFailed: the agent answered the prompt with an error.
	StopFailed = "failed"
)

// TurnFailure says why a turn did not end normally.
type TurnFailure struct {
	// Kind is the harness's typed stop where it gave one (rate_limit, auth,
	// overload, context_full, limit, network, request, denied), else empty.
	Kind    string    `json:"kind,omitempty"`
	Message string    `json:"message"`
	ResetAt time.Time `json:"reset_at,omitzero"`
	Account string    `json:"account,omitempty"`
	Model   string    `json:"model,omitempty"`
}

// TurnResult is the result of ActivityRunTurn.
type TurnResult struct {
	Turn       string `json:"turn"`
	StopReason string `json:"stop_reason"`
	// Text is the agent's message text of the turn, cut to TextLimit bytes.
	Text string `json:"text,omitempty"`
	// FinalText is the part of Text after the turn's last tool call: what the
	// agent said once it had finished working, without the notes it wrote
	// between calls. When nothing came after the last call it is the last text
	// before it. Empty when the turn has no text or the result is from before
	// the field: use Answer.
	FinalText string       `json:"final_text,omitempty"`
	Truncated bool         `json:"truncated,omitempty"`
	FirstSeq  int64        `json:"first_seq"`
	LastSeq   int64        `json:"last_seq"`
	Failure   *TurnFailure `json:"failure,omitempty"`
	// Usage is what the turn's model requests used. Nil when the harness
	// reported none.
	Usage *TurnUsage `json:"usage,omitempty"`
}

// Answer is the text that answers the turn's prompt: FinalText, or Text for a
// result that has none.
func (r TurnResult) Answer() string {
	if r.FinalText != "" {
		return r.FinalText
	}
	return r.Text
}

// TurnUsage sums the usage updates of one turn.
type TurnUsage struct {
	// Requests is how many model requests reported usage.
	Requests int `json:"requests"`
	// Tokens is the sum over the requests of the tokens each filled in its
	// context (see UsageEvent.Tokens).
	Tokens int64 `json:"tokens"`
	// ByModel is the same count for each model that the harness named.
	ByModel map[string]ModelUsage `json:"by_model,omitempty"`
	// SessionCost is the session's cumulative cost after the turn's last
	// request, when the harness knew every price. The cost of this turn alone
	// is the difference from the last turn's value, which only the caller
	// that ran both can take.
	SessionCost *Cost `json:"session_cost,omitempty"`
}

// ModelUsage is the usage of one model in a turn.
type ModelUsage struct {
	Requests int   `json:"requests"`
	Tokens   int64 `json:"tokens"`
}

// TextLimit bounds TurnResult.Text so a result stays far below Temporal's
// payload limit. The whole conversation is in the session's journal.
const TextLimit = 32 << 10

// SessionState is the result of ActivitySessionState.
type SessionState struct {
	Session string `json:"session"`
	// Exists is false for a session that was never opened on this machine.
	Exists bool `json:"exists"`
	Closed bool `json:"closed"`
}

// CloseRequest is the input of ActivityCloseSession.
type CloseRequest struct {
	Session string `json:"session"`
}

// The ID is a directory name, part of a unix socket path, which Linux limits
// to 107 bytes, and one token of a stream subject, so it holds no dot.
var sessionIDPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,47}$`)

// CheckSessionID rejects an ID that is not a valid session directory name.
func CheckSessionID(id string) error {
	if !sessionIDPattern.MatchString(id) {
		return fmt.Errorf("session ID %q: use up to 48 lower-case letters, digits, '_' or '-', starting with a letter or digit", id)
	}
	return nil
}

// SessionWorkspace returns the workspace directory of session id under root.
func SessionWorkspace(root, id string) (string, error) {
	if err := CheckSessionID(id); err != nil {
		return "", err
	}
	return filepath.Join(root, "sessions", id, "work"), nil
}

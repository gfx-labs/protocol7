// Package acptest provides shared scripted ACP agent boilerplate for tests
// that run the real acpshim against an in-binary test harness.
package acptest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"

	acp "github.com/gfx-labs/go-acp"
)

// ErrUnused is returned by ACP methods a scripted test agent does not implement.
var ErrUnused = errors.New("the test agent does not implement this")

// Agent is a scripted ACP test agent that embeds Stub and can be served over stdio.
type Agent interface {
	acp.Agent
	setConnection(*acp.AgentSideConnection)
}

// ServeStdio connects agent to os.Stdout/os.Stdin and blocks until the ACP
// stream ends.
func ServeStdio(agent Agent) {
	conn := acp.NewAgentSideConnection(agent, os.Stdout, os.Stdin, slog.New(slog.DiscardHandler))
	agent.setConnection(conn)
	_ = conn.Serve(context.Background())
}

// Stub implements the common ACP agent boilerplate for scripted test agents.
// Embed Stub in a test agent struct and override Prompt (and any session
// methods that need custom behavior).
type Stub struct {
	Connection *acp.AgentSideConnection
	Server     acp.UnstableMcpServerAcpId
	mcpCalls   int
}

var _ acp.Agent = (*Stub)(nil)

func (s *Stub) setConnection(c *acp.AgentSideConnection) { s.Connection = c }

func (s *Stub) Initialize(context.Context, acp.InitializeRequest) (acp.InitializeResponse, error) {
	return acp.InitializeResponse{
		ProtocolVersion:   acp.ProtocolVersionNumber,
		AgentCapabilities: acp.AgentCapabilities{LoadSession: true, McpCapabilities: acp.McpCapabilities{Acp: true}},
	}, nil
}

func (s *Stub) NewSession(_ context.Context, request acp.NewSessionRequest) (acp.NewSessionResponse, error) {
	for _, server := range request.McpServers {
		if server.Acp != nil {
			s.Server = acp.UnstableMcpServerAcpId(server.Acp.ServerId)
		}
	}
	return acp.NewSessionResponse{SessionId: "conversation"}, nil
}

func (s *Stub) LoadSession(context.Context, acp.LoadSessionRequest) (acp.LoadSessionResponse, error) {
	return acp.LoadSessionResponse{}, nil
}

func (s *Stub) Cancel(context.Context, acp.CancelNotification) error { return nil }

// Reply sends text as an agent message chunk and ends the turn.
func (s *Stub) Reply(ctx context.Context, id acp.SessionId, text string) (acp.PromptResponse, error) {
	err := s.Connection.SessionUpdate(ctx, acp.SessionNotification{
		SessionId: id,
		Update: acp.SessionUpdate{AgentMessageChunk: &acp.SessionUpdateAgentMessageChunk{
			Content: acp.ContentBlock{Text: &acp.ContentBlockText{Type: "text", Text: text}},
		}},
	})
	return acp.PromptResponse{StopReason: acp.StopReasonEndTurn}, err
}

// AskPermission sends a RequestPermission for command on tool call "call-1",
// offering allow (and reject unless allowOnly is true). It returns the selected
// option ID, or "" if the client cancelled the request.
func (s *Stub) AskPermission(ctx context.Context, id acp.SessionId, command string, allowOnly bool) (string, error) {
	kind, title := acp.ToolKindExecute, command
	options := []acp.PermissionOption{{OptionId: "allow", Name: "Allow", Kind: acp.PermissionOptionKindAllowOnce}}
	if !allowOnly {
		options = append(options, acp.PermissionOption{OptionId: "reject", Name: "Reject", Kind: acp.PermissionOptionKindRejectOnce})
	}
	response, err := s.Connection.RequestPermission(ctx, acp.RequestPermissionRequest{
		SessionId: id,
		ToolCall:  acp.ToolCallUpdate{ToolCallId: "call-1", Kind: &kind, Title: &title, RawInput: map[string]any{"command": command}},
		Options:   options,
	})
	if err != nil {
		return "", err
	}
	if response.Outcome.Selected == nil {
		return "", nil
	}
	return string(response.Outcome.Selected.OptionId), nil
}

// CallMCP sends an MCP-over-ACP message to the server captured in NewSession
// and returns the JSON-encoded result.
func (s *Stub) CallMCP(ctx context.Context, method string, params map[string]any) (string, error) {
	s.mcpCalls++
	response, err := s.Connection.UnstableMessageMcp(ctx, acp.UnstableMessageMcpRequest{
		ServerId:  s.Server,
		RequestId: acp.UnstableMcpRequestId(fmt.Sprint(s.mcpCalls)),
		Method:    method,
		Params:    params,
	})
	if err != nil {
		return "", err
	}
	if response.Error != nil {
		return "", fmt.Errorf("%s: %s", method, response.Error.Error.Message)
	}
	content, err := json.Marshal(response.Result.Result)
	return string(content), err
}

func (s *Stub) Prompt(context.Context, acp.PromptRequest) (acp.PromptResponse, error) {
	return acp.PromptResponse{}, ErrUnused
}

func (s *Stub) Authenticate(context.Context, acp.AuthenticateRequest) (acp.AuthenticateResponse, error) {
	return acp.AuthenticateResponse{}, ErrUnused
}

func (s *Stub) Logout(context.Context, acp.LogoutRequest) (acp.LogoutResponse, error) {
	return acp.LogoutResponse{}, ErrUnused
}

func (s *Stub) AuthStatus(context.Context, acp.AuthStatusRequest) (acp.AuthStatusResponse, error) {
	return acp.AuthStatusResponse{}, ErrUnused
}

func (s *Stub) SessionOptions(context.Context, acp.SessionOptionsRequest) (acp.SessionOptionsResponse, error) {
	return acp.SessionOptionsResponse{}, ErrUnused
}

func (s *Stub) SetSessionTitle(context.Context, acp.SetSessionTitleRequest) (acp.SetSessionTitleResponse, error) {
	return acp.SetSessionTitleResponse{}, ErrUnused
}

func (s *Stub) CloseSession(context.Context, acp.CloseSessionRequest) (acp.CloseSessionResponse, error) {
	return acp.CloseSessionResponse{}, ErrUnused
}

func (s *Stub) DeleteSession(context.Context, acp.DeleteSessionRequest) (acp.DeleteSessionResponse, error) {
	return acp.DeleteSessionResponse{}, ErrUnused
}

func (s *Stub) ListSessions(context.Context, acp.ListSessionsRequest) (acp.ListSessionsResponse, error) {
	return acp.ListSessionsResponse{}, ErrUnused
}

func (s *Stub) ResumeSession(context.Context, acp.ResumeSessionRequest) (acp.ResumeSessionResponse, error) {
	return acp.ResumeSessionResponse{}, ErrUnused
}

func (s *Stub) SetSessionConfigOption(context.Context, acp.SetSessionConfigOptionRequest) (acp.SetSessionConfigOptionResponse, error) {
	return acp.SetSessionConfigOptionResponse{}, ErrUnused
}

func (s *Stub) SetSessionMode(context.Context, acp.SetSessionModeRequest) (acp.SetSessionModeResponse, error) {
	return acp.SetSessionModeResponse{}, ErrUnused
}

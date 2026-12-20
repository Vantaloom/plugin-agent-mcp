package service

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"connectrpc.com/connect"

	sessionfilesv1 "vantaloom.dev/proto/gen/vantaloom/plugins/session_files/v1"
	"vantaloom.dev/proto/gen/vantaloom/plugins/session_files/v1/session_filesv1connect"
)

// SessionDirs resolves a conversation's capabilities/ folder (session-level MCP servers are listed in capabilities/mcp-servers.json).
type SessionDirs interface {
	CapabilitiesDir(ctx context.Context, conversationID string) (string, error)
}

// SessionFilesDirs asks builtin.session-files (it creates the folder skeleton on first use).
type SessionFilesDirs struct {
	Client session_filesv1connect.SessionFilesServiceClient
}

func (d SessionFilesDirs) CapabilitiesDir(ctx context.Context, conversationID string) (string, error) {
	res, err := d.Client.ResolveSession(ctx, connect.NewRequest(&sessionfilesv1.ResolveSessionRequest{ConversationId: conversationID}))
	if err != nil {
		return "", fmt.Errorf("resolve session folder of %s: %w", conversationID, err)
	}
	dir := strings.TrimSpace(res.Msg.GetPaths().GetCapabilities())
	if dir == "" {
		return "", errors.New("session-files returned no capabilities folder")
	}
	return dir, nil
}

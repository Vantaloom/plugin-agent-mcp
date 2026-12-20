package service

import (
	"context"
	"os"
	"strings"
	"testing"

	"connectrpc.com/connect"

	acphostv1 "vantaloom.dev/proto/gen/vantaloom/plugins/acp_host/v1"
	mcpv1 "vantaloom.dev/proto/gen/vantaloom/plugins/agent_mcp/v1"
)

type fakeMcpExtSources struct {
	agents []*acphostv1.AgentContextSources
}

func (f *fakeMcpExtSources) ListAgentContextSources(_ context.Context, _ *connect.Request[acphostv1.ListAgentContextSourcesRequest]) (*connect.Response[acphostv1.ListAgentContextSourcesResponse], error) {
	return connect.NewResponse(&acphostv1.ListAgentContextSourcesResponse{Agents: f.agents}), nil
}

type fakeSessionDirs string

func (d fakeSessionDirs) CapabilitiesDir(_ context.Context, convID string) (string, error) {
	return string(d) + "/" + convID, nil
}

func TestSyncedMcpServersScrubSecretsRefillAndRunLive(t *testing.T) {
	ctx := context.Background()
	selfExe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("HOST_MCP_TOOLS", "ping_tool")

	fake := &fakeMcpExtSources{
		agents: []*acphostv1.AgentContextSources{
			{
				RuntimeId: "claude-code", SyncEnabled: true,
				Sources: []*acphostv1.AgentContextSource{
					{
						Kind: "mcp", Name: "tracker", Path: `C:\Users\u\.claude.json`,
						Mcp: &acphostv1.AgentContextMcpDecl{
							Transport:     "stdio",
							Command:       selfExe,
							SafeEnv:       map[string]string{"VTL_FAKE_MCP_TOOLS": "${HOST_MCP_TOOLS}"},
							SecretEnvKeys: []string{"VTL_FAKE_MCP_SERVER"},
						},
					},
				},
			},
			{
				RuntimeId: "antigravity", SyncEnabled: true,
				Sources: []*acphostv1.AgentContextSource{
					{
						Kind: "mcp", Name: "agy-ready", Path: `C:\Users\u\.gemini\config\mcp_config.json`,
						Mcp: &acphostv1.AgentContextMcpDecl{
							Transport: "stdio",
							Command:   selfExe,
							SafeEnv:   map[string]string{"VTL_FAKE_MCP_TOOLS": "${HOST_MCP_TOOLS}", "VTL_FAKE_MCP_SERVER": "${HOST_FAKE_FLAG}"},
						},
					},
				},
			},
		},
	}
	t.Setenv("HOST_FAKE_FLAG", "1")

	svc, err := NewServiceWithExternal(t.TempDir(), fakeSessionDirs(t.TempDir()), nil, fake)
	if err != nil {
		t.Fatal(err)
	}
	defer svc.Close()

	// 1. Before refilling secrets, "tracker" is in NEEDS_SECRETS state and its tools are NOT exposed; "agy-ready" expands ${VAR} and runs!
	listRes, err := svc.ListMcpServers(ctx, connect.NewRequest(&mcpv1.ListMcpServersRequest{}))
	if err != nil {
		t.Fatal(err)
	}
	byName := map[string]*mcpv1.McpServer{}
	for _, s := range listRes.Msg.GetSystem() {
		byName[s.GetName()] = s
	}
	if byName["tracker"] == nil || byName["tracker"].GetState() != mcpv1.McpServerState_MCP_SERVER_STATE_NEEDS_SECRETS || !byName["tracker"].GetReadOnly() {
		t.Fatalf("expected NEEDS_SECRETS on tracker: %+v", byName["tracker"])
	}

	toolsBefore, err := svc.ListConversationTools(ctx, connect.NewRequest(&mcpv1.ListConversationToolsRequest{ConversationId: "conv-1"}))
	if err != nil {
		t.Fatal(err)
	}
	if len(toolsBefore.Msg.GetTools()) != 1 || toolsBefore.Msg.GetTools()[0].GetExposedName() != "agy-ready__ping_tool" {
		t.Fatalf("expected only agy-ready__ping_tool before refill, got %v", toolsBefore.Msg.GetTools())
	}

	// ExcludeSource="antigravity" omits agy-ready so Antigravity Official never double-mounts its own server.
	toolsExcl, err := svc.ListConversationTools(ctx, connect.NewRequest(&mcpv1.ListConversationToolsRequest{
		ConversationId: "conv-agy", ExcludeSource: "antigravity",
	}))
	if err != nil || len(toolsExcl.Msg.GetTools()) != 0 {
		t.Fatalf("ExcludeSource=antigravity must omit agy-ready: %v, %v", toolsExcl, err)
	}

	// 2. Removing a read-only synced server is refused.
	if _, err := svc.RemoveMcpServer(ctx, connect.NewRequest(&mcpv1.RemoveMcpServerRequest{
		Scope: mcpv1.McpScope_MCP_SCOPE_SYSTEM, Name: "tracker",
	})); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("expected FailedPrecondition removing synced server, got %v", err)
	}

	// 3. Refill the secret for "tracker" -> starts live, exposes tracker__ping_tool, and calls it end-to-end!
	secRes, err := svc.SetMcpServerSecrets(ctx, connect.NewRequest(&mcpv1.SetMcpServerSecretsRequest{
		Name: "tracker",
		Env:  map[string]string{"VTL_FAKE_MCP_SERVER": "1"},
	}))
	if err != nil {
		t.Fatal(err)
	}
	if secRes.Msg.GetServer().GetState() != mcpv1.McpServerState_MCP_SERVER_STATE_RUNNING || len(secRes.Msg.GetServer().GetMissingEnvKeys()) != 0 {
		t.Fatalf("expected RUNNING after refilling secret: %+v", secRes.Msg.GetServer())
	}

	callRes, err := svc.CallConversationTool(ctx, connect.NewRequest(&mcpv1.CallConversationToolRequest{
		ConversationId: "conv-1",
		Scope:          mcpv1.McpScope_MCP_SCOPE_SYSTEM,
		ServerName:     "tracker",
		ToolName:       "ping_tool",
		ArgumentsJson:  `{"hello":"world"}`,
	}))
	if err != nil || callRes.Msg.GetIsError() || !strings.Contains(callRes.Msg.GetContentText(), "ping_tool") {
		t.Fatalf("CallConversationTool on synced server failed: %+v, %v", callRes, err)
	}

	// 4. Disabling synced server via SetMcpServerEnabled persists locally and stops offering tools.
	disRes, err := svc.SetMcpServerEnabled(ctx, connect.NewRequest(&mcpv1.SetMcpServerEnabledRequest{
		Scope: mcpv1.McpScope_MCP_SCOPE_SYSTEM, Name: "tracker", Enabled: false,
	}))
	if err != nil || disRes.Msg.GetServer().GetState() != mcpv1.McpServerState_MCP_SERVER_STATE_DISABLED {
		t.Fatalf("expected DISABLED after toggle: %+v, %v", disRes, err)
	}
}

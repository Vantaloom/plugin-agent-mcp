package service

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"

	"connectrpc.com/connect"

	acphostv1 "vantaloom.dev/proto/gen/vantaloom/plugins/acp_host/v1"
	mcpv1 "vantaloom.dev/proto/gen/vantaloom/plugins/agent_mcp/v1"
)

type stubExternalMcpClient struct {
	agents []*acphostv1.AgentContextSources
	err    error
}

func (c stubExternalMcpClient) ListAgentContextSources(context.Context, *connect.Request[acphostv1.ListAgentContextSourcesRequest]) (*connect.Response[acphostv1.ListAgentContextSourcesResponse], error) {
	if c.err != nil {
		return nil, c.err
	}
	return connect.NewResponse(&acphostv1.ListAgentContextSourcesResponse{Agents: c.agents}), nil
}

func TestSyncedMcpStableDisambiguationVaultSecretsAndUnicodeNames(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	ext := &stubExternalMcpClient{
		agents: []*acphostv1.AgentContextSources{
			{
				RuntimeId:   "claude-code",
				SyncEnabled: true,
				Sources: []*acphostv1.AgentContextSource{
					{
						Kind: "mcp",
						Name: "github",
						Path: "/home/alice/.claude.json",
						Mcp: &acphostv1.AgentContextMcpDecl{
							Transport:     "http",
							Url:           "https://api.githubcopilot.com/mcp/",
							SafeHeaders:   map[string]string{"Authorization": "Bearer ${VTL_TEST_MISSING_GH_PAT}"},
							SecretEnvKeys: []string{"EXTRA_SECRET"},
						},
					},
					{
						Kind: "mcp",
						Name: "代码审查",
						Path: "/home/alice/.claude.json",
						Mcp: &acphostv1.AgentContextMcpDecl{
							Transport: "http",
							Url:       "https://review.example.com/mcp",
						},
					},
				},
			},
			{
				RuntimeId:   "antigravity",
				SyncEnabled: true,
				Sources: []*acphostv1.AgentContextSource{
					{
						Kind: "mcp",
						Name: "github",
						Path: "/home/alice/.gemini/config/mcp_config.json",
						Mcp: &acphostv1.AgentContextMcpDecl{
							Transport: "http",
							Url:       "https://other-github.example.com/mcp",
						},
					},
				},
			},
		},
	}

	_ = os.Unsetenv("VTL_TEST_MISSING_GH_PAT")
	svc, err := NewServiceWithExternal(dataDir, fakeSessions{root: t.TempDir()}, newFakeGate(), ext)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(svc.Close)

	// 1. Both colliding `github` servers get disambiguated, Unicode `代码审查` is preserved, and missing `${VTL_TEST_MISSING_GH_PAT}` triggers NEEDS_SECRETS.
	listAll, err := svc.listSystemServers(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	var ccGithub *serverConfig
	var unicodeSrv *serverConfig
	for i := range listAll {
		if listAll[i].Name == "github--claude-code" {
			ccGithub = &listAll[i]
		}
		if listAll[i].OriginName == "代码审查" {
			unicodeSrv = &listAll[i]
		}
	}
	if ccGithub == nil {
		t.Fatalf("expected github--claude-code in full list, got %+v", listAll)
	}
	if unicodeSrv == nil || !strings.HasPrefix(unicodeSrv.Name, "ext-") {
		t.Fatalf("expected Chinese MCP server preserved with ext- slug, got %+v", unicodeSrv)
	}
	if !ccGithub.needsSecrets() {
		t.Fatalf("expected missing host env template var to require secrets, got %+v", ccGithub)
	}

	// 2. Store secrets via SetMcpServerSecrets -> verify synced-overlays.json does NOT contain plaintext secret!
	const superSecret = "ghp_TopSecretValue12345"
	_, err = svc.SetMcpServerSecrets(ctx, connect.NewRequest(&mcpv1.SetMcpServerSecretsRequest{
		Name: "github--claude-code",
		Env: map[string]string{
			"EXTRA_SECRET":            superSecret,
			"VTL_TEST_MISSING_GH_PAT": superSecret,
		},
	}))
	if err != nil {
		t.Fatal(err)
	}
	overlayRaw, err := os.ReadFile(svc.syncedFile)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(overlayRaw), superSecret) {
		t.Fatalf("CRITICAL: synced-overlays.json leaked plaintext secret: %s", string(overlayRaw))
	}

	// 3. P0-02: When `excludeSource="antigravity"` is passed, `github--claude-code` MUST keep its exact name and secrets!
	listExcl, err := svc.listSystemServers(ctx, "antigravity")
	if err != nil {
		t.Fatal(err)
	}
	foundStable := false
	for _, c := range listExcl {
		if c.Name == "github" {
			t.Fatalf("CRITICAL P0-02 regression: github--claude-code mutated to 'github' under excludeSource=antigravity")
		}
		if c.Name == "github--claude-code" {
			foundStable = true
			if c.needsSecrets() || c.Env["EXTRA_SECRET"] != superSecret {
				t.Fatalf("expected github--claude-code secrets to stay bound under excludeSource, got %+v", c)
			}
		}
	}
	if !foundStable {
		t.Fatalf("expected github--claude-code present when excluding antigravity, got %+v", listExcl)
	}

	// 4. R3: a failing acp-host is an error, not a silent drop of every synced server …
	ext.err = connect.NewError(connect.CodeInternal, errors.New("simulated external failure"))
	if _, err := svc.listSystemServers(ctx, ""); err == nil {
		t.Fatal("a failing acp-host must fail the list, not drop the synced servers silently")
	}
	// … while acp-host switched off (no provider) means there is nothing to sync from.
	ext.err = connect.NewError(connect.CodeUnavailable, errors.New("capability provider unavailable: acp-host"))
	if _, err := svc.listSystemServers(ctx, ""); err != nil {
		t.Fatalf("acp-host switched off should list Vantaloom's own servers only, got %v", err)
	}
}

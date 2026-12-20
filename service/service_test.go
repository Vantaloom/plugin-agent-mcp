package service

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"

	harnessv1 "vantaloom.dev/proto/gen/vantaloom/harness/v1"
	"vantaloom.dev/proto/gen/vantaloom/harness/v1/harnessv1connect"
	mcpv1 "vantaloom.dev/proto/gen/vantaloom/plugins/agent_mcp/v1"
)

type fakeSessions struct{ root string }

func (f fakeSessions) CapabilitiesDir(_ context.Context, convID string) (string, error) {
	dir := filepath.Join(f.root, convID, "capabilities")
	return dir, os.MkdirAll(dir, 0o755)
}

// fakeGate is the harness approval gate: each CheckActionGrant waits for the test's decision (or the caller's
// context) and records what was asked.
type fakeGate struct {
	harnessv1connect.HarnessServiceClient
	asked     chan *harnessv1.CheckActionGrantRequest
	decisions chan bool
}

func newFakeGate() *fakeGate {
	return &fakeGate{asked: make(chan *harnessv1.CheckActionGrantRequest, 4), decisions: make(chan bool, 4)}
}

func (g *fakeGate) CheckActionGrant(ctx context.Context, req *connect.Request[harnessv1.CheckActionGrantRequest]) (*connect.Response[harnessv1.CheckActionGrantResponse], error) {
	g.asked <- req.Msg
	select {
	case ok := <-g.decisions:
		if !ok {
			return connect.NewResponse(&harnessv1.CheckActionGrantResponse{Allowed: false, Reason: "不需要"}), nil
		}
		return connect.NewResponse(&harnessv1.CheckActionGrantResponse{Allowed: true}), nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (g *fakeGate) waitAsked(t *testing.T) *harnessv1.CheckActionGrantRequest {
	t.Helper()
	select {
	case a := <-g.asked:
		return a
	case <-time.After(30 * time.Second):
		t.Fatal("the approval gate was not asked")
		return nil
	}
}

func newTestService(t *testing.T) (*Service, *fakeGate) {
	t.Helper()
	gate := newFakeGate()
	s, err := NewService(t.TempDir(), fakeSessions{root: t.TempDir()}, gate)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return s, gate
}

func fakeServer(t *testing.T, name string, tools ...string) *mcpv1.McpServerConfig {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	return &mcpv1.McpServerConfig{
		Name: name, Transport: mcpv1.McpTransport_MCP_TRANSPORT_STDIO, Command: exe,
		Env: map[string]string{"VTL_FAKE_MCP_SERVER": "1", "VTL_FAKE_MCP_TOOLS": strings.Join(tools, ",")},
	}
}

const (
	sysScope  = mcpv1.McpScope_MCP_SCOPE_SYSTEM
	sessScope = mcpv1.McpScope_MCP_SCOPE_SESSION
)

func add(t *testing.T, s *Service, scope mcpv1.McpScope, conv string, cfg *mcpv1.McpServerConfig) *mcpv1.McpServer {
	t.Helper()
	res, err := s.AddMcpServer(context.Background(), connect.NewRequest(&mcpv1.AddMcpServerRequest{Scope: scope, ConversationId: conv, Config: cfg}))
	if err != nil {
		t.Fatalf("add %s: %v", cfg.GetName(), err)
	}
	return res.Msg.GetServer()
}

func toolsOf(t *testing.T, s *Service, conv string) ([]string, string) {
	t.Helper()
	res, err := s.ListConversationTools(context.Background(), connect.NewRequest(&mcpv1.ListConversationToolsRequest{ConversationId: conv}))
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, tl := range res.Msg.GetTools() {
		names = append(names, tl.GetExposedName())
	}
	return names, res.Msg.GetFingerprint()
}

func call(t *testing.T, s *Service, conv string, scope mcpv1.McpScope, server, tool string) (string, bool) {
	t.Helper()
	res, err := s.CallConversationTool(context.Background(), connect.NewRequest(&mcpv1.CallConversationToolRequest{
		ConversationId: conv, Scope: scope, ServerName: server, ToolName: tool, ArgumentsJson: `{"x":1}`,
	}))
	if err != nil {
		t.Fatal(err)
	}
	return res.Msg.GetContentText(), res.Msg.GetIsError()
}

func TestAddStartsServerAndConversationsSeeItsTools(t *testing.T) {
	s, _ := newTestService(t)
	srv := add(t, s, sysScope, "", fakeServer(t, "files", "read_file", "write_file"))
	if srv.GetState() != mcpv1.McpServerState_MCP_SERVER_STATE_RUNNING || len(srv.GetTools()) != 2 {
		t.Fatalf("added server: %+v", srv)
	}
	names, fp := toolsOf(t, s, "c1")
	if strings.Join(names, ",") != "files__read_file,files__write_file" || fp == "" {
		t.Fatalf("tools %v fp %q", names, fp)
	}
	other, fp2 := toolsOf(t, s, "c2")
	if len(other) != 2 || fp2 != fp {
		t.Fatalf("system server is for every conversation: %v %q", other, fp2)
	}
	out, isErr := call(t, s, "c1", sysScope, "files", "write_file")
	if isErr || !strings.Contains(out, `called write_file {"x":1}`) {
		t.Fatalf("call: %q %v", out, isErr)
	}
	res, _ := s.ListConversationTools(context.Background(), connect.NewRequest(&mcpv1.ListConversationToolsRequest{ConversationId: "c1"}))
	for _, tl := range res.Msg.GetTools() {
		if tl.GetToolName() == "read_file" && !tl.GetReadOnly() {
			t.Fatal("readOnlyHint lost")
		}
	}
}

func TestAddRefusesServerThatCannotStartAndDuplicates(t *testing.T) {
	s, _ := newTestService(t)
	_, err := s.AddMcpServer(context.Background(), connect.NewRequest(&mcpv1.AddMcpServerRequest{
		Scope:  sysScope,
		Config: &mcpv1.McpServerConfig{Name: "broken", Command: filepath.Join(t.TempDir(), "missing.exe")},
	}))
	if connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("missing binary: %v", err)
	}
	if list, _ := s.ListMcpServers(context.Background(), connect.NewRequest(&mcpv1.ListMcpServersRequest{})); len(list.Msg.GetSystem()) != 0 {
		t.Fatal("a server that cannot start must not be saved")
	}
	add(t, s, sysScope, "", fakeServer(t, "dup", "a"))
	_, err = s.AddMcpServer(context.Background(), connect.NewRequest(&mcpv1.AddMcpServerRequest{Scope: sysScope, Config: fakeServer(t, "dup", "a")}))
	if connect.CodeOf(err) != connect.CodeAlreadyExists {
		t.Fatalf("duplicate: %v", err)
	}
	_, err = s.AddMcpServer(context.Background(), connect.NewRequest(&mcpv1.AddMcpServerRequest{Scope: sysScope, Config: &mcpv1.McpServerConfig{Name: "Bad Name", Command: "x"}}))
	if connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("bad name: %v", err)
	}
	_, err = s.AddMcpServer(context.Background(), connect.NewRequest(&mcpv1.AddMcpServerRequest{Scope: sysScope, Config: &mcpv1.McpServerConfig{Name: "both", Command: "x", Url: "http://a"}}))
	if connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("command and url: %v", err)
	}
}

func TestSessionServerShadowsSystemServerOfSameName(t *testing.T) {
	s, _ := newTestService(t)
	add(t, s, sysScope, "", fakeServer(t, "kb", "sys_tool"))
	add(t, s, sessScope, "c1", fakeServer(t, "kb", "sess_tool"))
	if names, _ := toolsOf(t, s, "c1"); strings.Join(names, ",") != "kb__sess_tool" {
		t.Fatalf("c1 should see only its session server: %v", names)
	}
	if names, _ := toolsOf(t, s, "c2"); strings.Join(names, ",") != "kb__sys_tool" {
		t.Fatalf("c2 sees the system server: %v", names)
	}
	list, err := s.ListMcpServers(context.Background(), connect.NewRequest(&mcpv1.ListMcpServersRequest{ConversationId: "c1"}))
	if err != nil {
		t.Fatal(err)
	}
	if len(list.Msg.GetSystem()) != 1 || !list.Msg.GetSystem()[0].GetShadowed() || len(list.Msg.GetSession()) != 1 {
		t.Fatalf("list: %+v", list.Msg)
	}
	// Disabling the session server brings the system one back for c1.
	if _, err := s.SetMcpServerEnabled(context.Background(), connect.NewRequest(&mcpv1.SetMcpServerEnabledRequest{Scope: sessScope, ConversationId: "c1", Name: "kb"})); err != nil {
		t.Fatal(err)
	}
	if names, _ := toolsOf(t, s, "c1"); strings.Join(names, ",") != "kb__sys_tool" {
		t.Fatalf("after disabling the session server: %v", names)
	}
}

func TestCallToRemovedOrDisabledServerFails(t *testing.T) {
	s, _ := newTestService(t)
	add(t, s, sysScope, "", fakeServer(t, "gone", "t"))
	add(t, s, sysScope, "", fakeServer(t, "off", "t"))
	_, fp1 := toolsOf(t, s, "c1")
	if _, err := s.RemoveMcpServer(context.Background(), connect.NewRequest(&mcpv1.RemoveMcpServerRequest{Scope: sysScope, Name: "gone"})); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SetMcpServerEnabled(context.Background(), connect.NewRequest(&mcpv1.SetMcpServerEnabledRequest{Scope: sysScope, Name: "off"})); err != nil {
		t.Fatal(err)
	}
	if out, isErr := call(t, s, "c1", sysScope, "gone", "t"); !isErr || !strings.Contains(out, "uninstalled") {
		t.Fatalf("removed: %q", out)
	}
	if out, isErr := call(t, s, "c1", sysScope, "off", "t"); !isErr || !strings.Contains(out, "disabled") {
		t.Fatalf("disabled: %q", out)
	}
	names, fp2 := toolsOf(t, s, "c1")
	if len(names) != 0 || fp2 != "" || fp1 == "" {
		t.Fatalf("after removal the next listing is empty: %v %q (before %q)", names, fp2, fp1)
	}
}

func TestCrashedServerIsRestartedOnTheNextCall(t *testing.T) {
	s, _ := newTestService(t)
	add(t, s, sessScope, "c1", fakeServer(t, "flaky", "crash", "ok"))
	out, isErr := call(t, s, "c1", sessScope, "flaky", "crash")
	if !isErr || !strings.Contains(out, "boom") {
		t.Fatalf("crash should surface stderr: %q %v", out, isErr)
	}
	out, isErr = call(t, s, "c1", sessScope, "flaky", "ok")
	if isErr || !strings.Contains(out, "called ok") {
		t.Fatalf("restart on next call: %q %v", out, isErr)
	}
	// A crash noticed by the next turn's listing restarts the server too (no start back-off for a crash).
	if _, isErr := call(t, s, "c1", sessScope, "flaky", "crash"); !isErr {
		t.Fatal("crash expected")
	}
	if names, _ := toolsOf(t, s, "c1"); strings.Join(names, ",") != "flaky__crash,flaky__ok" {
		t.Fatalf("listing after a crash restarts the server: %v", names)
	}
}

func TestServerThatFailsIsLeftOutOfTheListing(t *testing.T) {
	s, _ := newTestService(t)
	add(t, s, sysScope, "", fakeServer(t, "good", "a"))
	// A config that no longer starts (binary removed after install).
	servers, err := readServers(s.systemFile)
	if err != nil {
		t.Fatal(err)
	}
	servers = append(servers, serverConfig{Name: "bad", Transport: "stdio", Command: filepath.Join(t.TempDir(), "nope.exe"), Enabled: true})
	if err := writeServers(s.systemFile, servers); err != nil {
		t.Fatal(err)
	}
	names, _ := toolsOf(t, s, "c1")
	if strings.Join(names, ",") != "good__a" {
		t.Fatalf("broken server must be left out, not fail the listing: %v", names)
	}
	list, _ := s.ListMcpServers(context.Background(), connect.NewRequest(&mcpv1.ListMcpServersRequest{}))
	for _, srv := range list.Msg.GetSystem() {
		if srv.GetName() == "bad" && (srv.GetState() != mcpv1.McpServerState_MCP_SERVER_STATE_FAILED || srv.GetError() == "") {
			t.Fatalf("failed server status: %+v", srv)
		}
	}
}

func invokeInstall(ctx context.Context, s *Service, conv, args string) <-chan *harnessv1.InvokeCapabilityToolResponse {
	out := make(chan *harnessv1.InvokeCapabilityToolResponse, 1)
	go func() {
		res, err := Capability{Service: s}.InvokeCapabilityTool(ctx, connect.NewRequest(&harnessv1.InvokeCapabilityToolRequest{
			ConversationId: conv, RoundId: "r1", ToolName: installServerTool, ArgumentsJson: args, ModeId: "acceptEdits",
		}))
		if err != nil {
			out <- &harnessv1.InvokeCapabilityToolResponse{ContentText: err.Error(), IsError: true}
			return
		}
		out <- res.Msg
	}()
	return out
}

func installArgsJSON(t *testing.T, name, scope string) string {
	t.Helper()
	cfg := fakeServer(t, name, "do")
	raw, _ := json.Marshal(map[string]any{"name": name, "scope": scope, "command": cfg.GetCommand(), "env": cfg.GetEnv(), "reason": "需要"})
	return string(raw)
}

// H5: an install goes through the approval gate (with the turn's mode, risk system-exec); the card names the
// server, its command and its environment variable names, never their values; nothing is installed before approval.
func TestInstallRequestApproved(t *testing.T) {
	s, gate := newTestService(t)
	done := invokeInstall(context.Background(), s, "c1", installArgsJSON(t, "helper", "session"))
	asked := gate.waitAsked(t)
	if asked.GetScopeKey() != installServerTool || asked.GetConversationId() != "c1" || asked.GetModeId() != "acceptEdits" ||
		asked.GetRiskLevel() != harnessv1.CapabilityRiskLevel_CAPABILITY_RISK_LEVEL_SYSTEM_EXEC ||
		!strings.Contains(asked.GetTitle(), "helper") || !strings.Contains(asked.GetTitle(), "会话级") ||
		!strings.Contains(asked.GetDetail(), "env: ") || !strings.Contains(asked.GetDetail(), "需要") {
		t.Fatalf("asked: %+v", asked)
	}
	cfg := fakeServer(t, "helper", "do")
	for _, v := range cfg.GetEnv() {
		if strings.Contains(asked.GetDetail(), "="+v) {
			t.Fatalf("an environment value must not be shown: %s", asked.GetDetail())
		}
	}
	if names, _ := toolsOf(t, s, "c1"); len(names) != 0 {
		t.Fatalf("installed before approval: %v", names)
	}
	gate.decisions <- true
	result := <-done
	if result.GetIsError() || !strings.Contains(result.GetContentText(), "helper__do") || !strings.Contains(result.GetContentText(), "next message") {
		t.Fatalf("result: %+v", result)
	}
	if names, _ := toolsOf(t, s, "c1"); strings.Join(names, ",") != "helper__do" {
		t.Fatalf("installed tools: %v", names)
	}
	if names, _ := toolsOf(t, s, "c2"); len(names) != 0 {
		t.Fatalf("session install leaked to another conversation: %v", names)
	}
}

func TestInstallRequestRejectedAndCancelled(t *testing.T) {
	s, gate := newTestService(t)
	done := invokeInstall(context.Background(), s, "c1", installArgsJSON(t, "nope", "system"))
	if asked := gate.waitAsked(t); !strings.Contains(asked.GetTitle(), "系统级") {
		t.Fatalf("asked: %+v", asked)
	}
	gate.decisions <- false
	result := <-done
	if !result.GetIsError() || !strings.Contains(result.GetContentText(), "declined") || !strings.Contains(result.GetContentText(), "不需要") {
		t.Fatalf("rejected: %+v", result)
	}
	if list, _ := s.ListMcpServers(context.Background(), connect.NewRequest(&mcpv1.ListMcpServersRequest{})); len(list.Msg.GetSystem()) != 0 {
		t.Fatal("rejected install must not be saved")
	}

	ctx, cancel := context.WithCancel(context.Background())
	done = invokeInstall(ctx, s, "c1", installArgsJSON(t, "later", "system"))
	gate.waitAsked(t)
	cancel()
	if result := <-done; !result.GetIsError() || !strings.Contains(result.GetContentText(), "cancelled") {
		t.Fatalf("cancelled: %+v", result)
	}
}

// Without the approval gate nothing is installed (fail closed).
func TestInstallWithoutTheApprovalGateIsRefused(t *testing.T) {
	s, err := NewService(t.TempDir(), fakeSessions{root: t.TempDir()}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	if result := <-invokeInstall(context.Background(), s, "c1", installArgsJSON(t, "solo", "session")); !result.GetIsError() || !strings.Contains(result.GetContentText(), "approval gate") {
		t.Fatalf("no gate: %+v", result)
	}
}

func TestInstallRefusesExistingName(t *testing.T) {
	s, _ := newTestService(t)
	add(t, s, sysScope, "", fakeServer(t, "taken", "a"))
	result := <-invokeInstall(context.Background(), s, "c1", installArgsJSON(t, "taken", "system"))
	if !result.GetIsError() || !strings.Contains(result.GetContentText(), "already installed") {
		t.Fatalf("existing name: %+v", result)
	}
}

func TestHTTPServerWithSSEReplies(t *testing.T) {
	var sawSession bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer k" {
			http.Error(w, "no", http.StatusUnauthorized)
			return
		}
		body, _ := io.ReadAll(r.Body)
		var req struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
		}
		_ = json.Unmarshal(body, &req)
		if len(req.ID) == 0 {
			w.WriteHeader(http.StatusAccepted)
			return
		}
		if req.Method != "initialize" && r.Header.Get("Mcp-Session-Id") == "s-1" {
			sawSession = true
		}
		var result any
		switch req.Method {
		case "initialize":
			w.Header().Set("Mcp-Session-Id", "s-1")
			result = map[string]any{"protocolVersion": mcpProtocolVersion, "capabilities": map[string]any{}}
		case "tools/list":
			result = map[string]any{"tools": []map[string]any{{"name": "search", "inputSchema": map[string]any{"type": "object"}}}}
		case "tools/call":
			result = map[string]any{"content": []map[string]any{{"type": "text", "text": "found"}}}
		}
		raw, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": result})
		if req.Method == "tools/call" {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, "event: message\ndata: {\"jsonrpc\":\"2.0\",\"method\":\"notifications/progress\"}\n\n")
			_, _ = io.WriteString(w, "data: "+string(raw)+"\n\n")
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(raw)
	}))
	defer srv.Close()

	s, _ := newTestService(t)
	add(t, s, sysScope, "", &mcpv1.McpServerConfig{Name: "web", Transport: mcpv1.McpTransport_MCP_TRANSPORT_HTTP, Url: srv.URL, Headers: map[string]string{"Authorization": "Bearer k"}})
	if names, _ := toolsOf(t, s, "c1"); strings.Join(names, ",") != "web__search" {
		t.Fatalf("http tools: %v", names)
	}
	if out, isErr := call(t, s, "c1", sysScope, "web", "search"); isErr || out != "found" {
		t.Fatalf("http call: %q %v", out, isErr)
	}
	if !sawSession {
		t.Fatal("Mcp-Session-Id must be sent back")
	}
	list, _ := s.ListMcpServers(context.Background(), connect.NewRequest(&mcpv1.ListMcpServersRequest{}))
	if keys := list.Msg.GetSystem()[0].GetHeaderKeys(); len(keys) != 1 || keys[0] != "Authorization" {
		t.Fatalf("header keys only: %v", keys)
	}
}

func TestExposedNameRules(t *testing.T) {
	if got := exposedName("gh", "create.issue"); got != "gh__create_issue" {
		t.Fatal(got)
	}
	if got := exposedName("gh", strings.Repeat("x", 70)); got != "" {
		t.Fatalf("too long must be dropped: %q", got)
	}
}

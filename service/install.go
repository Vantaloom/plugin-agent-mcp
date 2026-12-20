package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"connectrpc.com/connect"

	commonv1 "vantaloom.dev/proto/gen/vantaloom/common/v1"
	harnessv1 "vantaloom.dev/proto/gen/vantaloom/harness/v1"
	"vantaloom.dev/proto/gen/vantaloom/harness/v1/harnessv1connect"
	mcpv1 "vantaloom.dev/proto/gen/vantaloom/plugins/agent_mcp/v1"
)

const (
	pluginID          = "builtin.agent-mcp"
	installServerTool = "vantaloom_install_mcp_server"
)

// Capability contributes vantaloom_install_mcp_server to the harness. It is a cross-agent tool: every agent outside
// official subscription has it, also in direct mode.
type Capability struct {
	harnessv1connect.UnimplementedHarnessCapabilityServiceHandler
	Service *Service
}

const installSchema = `{"type":"object","properties":{` +
	`"name":{"type":"string","description":"Server name: lowercase letters, digits and -, at most 32 characters. Its tools appear as <name>__<tool>."},` +
	`"scope":{"type":"string","enum":["session","system"],"description":"session = only this conversation; system = every conversation and agent"},` +
	`"command":{"type":"string","description":"stdio server: the executable (e.g. npx, uvx, node)"},` +
	`"args":{"type":"array","items":{"type":"string"}},` +
	`"env":{"type":"object","additionalProperties":{"type":"string"}},` +
	`"url":{"type":"string","description":"Streamable HTTP server: its URL (instead of command)"},` +
	`"headers":{"type":"object","additionalProperties":{"type":"string"}},` +
	`"reason":{"type":"string","description":"Why you need it, in the user's language"}` +
	`},"required":["name","scope"]}`

func (c Capability) DescribeCapabilities(context.Context, *connect.Request[harnessv1.DescribeCapabilitiesRequest]) (*connect.Response[harnessv1.DescribeCapabilitiesResponse], error) {
	return connect.NewResponse(&harnessv1.DescribeCapabilitiesResponse{
		PluginId:      pluginID,
		PluginVersion: "3.0.0",
		Tools: []*harnessv1.CapabilityToolDescriptor{{
			Name:  installServerTool,
			Title: "Install MCP Server",
			Description: "Ask the user to install an MCP server for you (and, with scope \"system\", for every other conversation and agent). " +
				"Give either command (+ args, env) for a stdio server or url (+ headers) for a Streamable HTTP server. " +
				"This waits until the user approves or declines. Vantaloom starts the server once to check it; on success its tools " +
				"become available from the user's next message (not within this turn). Use this instead of editing any agent's own MCP config.",
			InputSchemaJson: installSchema,
			// The install itself goes through the approval gate (requestInstall, with the server's details); the call
			// is not asked about a second time.
			RiskLevel:     harnessv1.CapabilityRiskLevel_CAPABILITY_RISK_LEVEL_READ_ONLY,
			OwnerPluginId: pluginID,
			CrossAgent:    true,
		}},
	}), nil
}

type installArgs struct {
	Name    string            `json:"name"`
	Scope   string            `json:"scope"`
	Command string            `json:"command"`
	Args    []string          `json:"args"`
	Env     map[string]string `json:"env"`
	URL     string            `json:"url"`
	Headers map[string]string `json:"headers"`
	Reason  string            `json:"reason"`
}

func (c Capability) InvokeCapabilityTool(ctx context.Context, req *connect.Request[harnessv1.InvokeCapabilityToolRequest]) (*connect.Response[harnessv1.InvokeCapabilityToolResponse], error) {
	if req.Msg.GetToolName() != installServerTool {
		return nil, connect.NewError(connect.CodeNotFound, fmt.Errorf("unknown tool %q", req.Msg.GetToolName()))
	}
	var a installArgs
	if err := json.Unmarshal([]byte(req.Msg.GetArgumentsJson()), &a); err != nil {
		return capError("invalid arguments: " + err.Error()), nil
	}
	text, isErr := c.Service.requestInstall(ctx, req.Msg.GetConversationId(), strings.TrimSpace(req.Msg.GetModeId()), a)
	return connect.NewResponse(&harnessv1.InvokeCapabilityToolResponse{ContentText: text, IsError: isErr}), nil
}

func capError(text string) *connect.Response[harnessv1.InvokeCapabilityToolResponse] {
	return connect.NewResponse(&harnessv1.InvokeCapabilityToolResponse{ContentText: text, IsError: true})
}

var errNoApprovalGate = errors.New("the approval gate (core.harness) is unavailable")

// installApproval: the install goes through the approval gate (H5, user decision 2026-12-11: every "allow?" is the
// approval gate, which the auto mode will later answer) — risk system-exec, since a stdio server is a command the
// machine runs: approval mode asks, the unrestricted mode lets it through. The card names the server, where it comes
// from and the names of its environment variables and headers, never their values (they may be secrets).
func (s *Service) installApproval(ctx context.Context, convID, modeID string, cfg serverConfig, scope, reason string) (bool, string, error) {
	if s.harness == nil {
		return false, "", errNoApprovalGate
	}
	level := "会话级"
	if scope == "system" {
		level = "系统级"
	}
	var detail []string
	if cfg.URL != "" {
		detail = append(detail, cfg.URL)
		if len(cfg.Headers) > 0 {
			detail = append(detail, "headers: "+strings.Join(slices.Sorted(maps.Keys(cfg.Headers)), ", "))
		}
	} else {
		detail = append(detail, strings.TrimSpace(cfg.Command+" "+strings.Join(cfg.Args, " ")))
		if len(cfg.Env) > 0 {
			detail = append(detail, "env: "+strings.Join(slices.Sorted(maps.Keys(cfg.Env)), ", "))
		}
	}
	if reason = strings.TrimSpace(reason); reason != "" {
		detail = append(detail, reason)
	}
	res, err := s.harness.CheckActionGrant(ctx, connect.NewRequest(&harnessv1.CheckActionGrantRequest{
		Meta:           &commonv1.CommandMeta{TargetNodeId: "local"},
		ConversationId: convID,
		ScopeKey:       installServerTool,
		Title:          fmt.Sprintf("安装 MCP 服务 %s（%s）", cfg.Name, level),
		Detail:         strings.Join(detail, "\n"),
		RiskLevel:      harnessv1.CapabilityRiskLevel_CAPABILITY_RISK_LEVEL_SYSTEM_EXEC,
		ModeId:         modeID,
	}))
	if err != nil {
		return false, "", err
	}
	return res.Msg.GetAllowed(), strings.TrimSpace(res.Msg.GetReason()), nil
}

// requestInstall runs one install request: validate, ask through the approval gate, then try and save. Returns the
// text for the agent and whether it is an error.
func (s *Service) requestInstall(ctx context.Context, convID, modeID string, a installArgs) (string, bool) {
	if strings.TrimSpace(convID) == "" {
		return "no conversation to ask the user in", true
	}
	var scope mcpv1.McpScope
	switch strings.TrimSpace(a.Scope) {
	case "session":
		scope = mcpv1.McpScope_MCP_SCOPE_SESSION
	case "system":
		scope = mcpv1.McpScope_MCP_SCOPE_SYSTEM
	default:
		return `scope must be "session" or "system"`, true
	}
	transport := mcpv1.McpTransport_MCP_TRANSPORT_STDIO
	if strings.TrimSpace(a.URL) != "" {
		transport = mcpv1.McpTransport_MCP_TRANSPORT_HTTP
	}
	cfg, err := configFromProto(&mcpv1.McpServerConfig{
		Name: a.Name, Transport: transport, Command: a.Command, Args: a.Args, Env: a.Env, Url: a.URL, Headers: a.Headers,
	})
	if err != nil {
		return err.Error(), true
	}
	f, err := s.fileFor(ctx, scope, convID)
	if err != nil {
		return err.Error(), true
	}
	existing, err := readServers(f.path)
	if err != nil {
		return err.Error(), true
	}
	if _, i := findServer(existing, cfg.Name); i >= 0 {
		return fmt.Sprintf("An MCP server named %q is already installed at %s level; pick another name (or ask the user to remove the old one in settings).", cfg.Name, a.Scope), true
	}

	approved, reason, err := s.installApproval(ctx, convID, modeID, cfg, a.Scope, a.Reason)
	switch {
	case err != nil && ctx.Err() != nil:
		return "The install request was cancelled (the turn stopped before the user decided).", true
	case err != nil:
		return "could not ask the user: " + err.Error(), true
	case !approved:
		msg := fmt.Sprintf("The user declined installing MCP server %q.", cfg.Name)
		if reason != "" {
			msg += " " + reason
		}
		return msg, true
	}
	srv, err := s.install(ctx, f, cfg)
	if err != nil {
		return fmt.Sprintf("The user approved, but the server could not be installed: %v", err), true
	}
	var names []string
	for _, t := range srv.GetTools() {
		if t.GetExposedName() != "" {
			names = append(names, t.GetExposedName())
		}
	}
	return fmt.Sprintf("Installed MCP server %q (%s level) with %d tools: %s. They become available from the user's next message, not within this turn.",
		cfg.Name, a.Scope, len(names), strings.Join(names, ", ")), false
}

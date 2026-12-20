package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync"

	"connectrpc.com/connect"

	mcpv1 "vantaloom.dev/proto/gen/vantaloom/plugins/agent_mcp/v1"
)

// ListConversationTools starts what the conversation can see (in parallel) and lists their tools. A server that
// fails is left out (its error is on the settings pages); it does not fail the listing.
func (s *Service) ListConversationTools(ctx context.Context, req *connect.Request[mcpv1.ListConversationToolsRequest]) (*connect.Response[mcpv1.ListConversationToolsResponse], error) {
	convID := strings.TrimSpace(req.Msg.GetConversationId())
	if convID == "" {
		return nil, mcpErr(errNeedConv)
	}
	visible, err := s.visibleServers(ctx, convID, req.Msg.GetExcludeSource())
	if err != nil {
		return nil, mcpErr(err)
	}
	results := make([][]mcpTool, len(visible))
	var wg sync.WaitGroup
	for i, v := range visible {
		wg.Add(1)
		go func() {
			defer wg.Done()
			key := instanceKey{scope: v.scope, convID: v.convID, name: v.cfg.Name}
			tools, err := s.rt.ensure(ctx, s.rt.instanceFor(key, v.cfg), v.cfg, false)
			if err == nil {
				results[i] = tools
			}
		}()
	}
	wg.Wait()
	out := &mcpv1.ListConversationToolsResponse{}
	h := sha256.New()
	for i, v := range visible {
		for _, t := range results[i] {
			name := exposedName(v.cfg.Name, t.Name)
			if name == "" {
				continue
			}
			schema := strings.TrimSpace(string(t.InputSchema))
			if schema == "" || schema == "null" {
				schema = `{"type":"object","properties":{}}`
			}
			title := t.Title
			if title == "" && t.Annotations != nil {
				title = t.Annotations.Title
			}
			out.Tools = append(out.Tools, &mcpv1.ConversationMcpTool{
				ExposedName: name, Scope: v.scope, ServerName: v.cfg.Name, ToolName: t.Name,
				Title: title, Description: t.Description, InputSchemaJson: schema, ReadOnly: t.readOnly(),
			})
			fmt.Fprintf(h, "%s\x00%d\x00%s\x00%s\x00%v\n", name, v.scope, t.Description, schema, t.readOnly())
		}
	}
	slices.SortFunc(out.Tools, func(a, b *mcpv1.ConversationMcpTool) int {
		return strings.Compare(a.GetExposedName(), b.GetExposedName())
	})
	if len(out.Tools) > 0 {
		out.Fingerprint = hex.EncodeToString(h.Sum(nil))[:16]
	}
	return connect.NewResponse(out), nil
}

// CallConversationTool calls one tool of a server the conversation saw at its turn start.
func (s *Service) CallConversationTool(ctx context.Context, req *connect.Request[mcpv1.CallConversationToolRequest]) (*connect.Response[mcpv1.CallConversationToolResponse], error) {
	m := req.Msg
	f, err := s.fileFor(ctx, m.GetScope(), m.GetConversationId())
	if err != nil {
		return nil, mcpErr(err)
	}
	var servers []serverConfig
	if m.GetScope() == mcpv1.McpScope_MCP_SCOPE_SYSTEM {
		servers, err = s.listSystemServers(ctx, "")
	} else {
		servers, err = readServers(f.path)
	}
	if err != nil {
		return nil, mcpErr(err)
	}
	cfg, i := findServer(servers, m.GetServerName())
	switch {
	case i < 0:
		return toolErr(fmt.Sprintf("MCP server %q has been uninstalled; its tools are gone from the next user message.", m.GetServerName())), nil
	case !cfg.Enabled:
		return toolErr(fmt.Sprintf("MCP server %q has been disabled; its tools are gone from the next user message.", m.GetServerName())), nil
	case cfg.needsSecrets():
		return toolErr(fmt.Sprintf("MCP server %q is waiting for secret credentials to be entered in Vantaloom.", m.GetServerName())), nil
	}
	tools, err := s.rt.ensure(ctx, s.rt.instanceFor(keyOf(f, cfg.Name), cfg), cfg, true)
	if err != nil {
		return toolErr(fmt.Sprintf("MCP server %q is not running: %v", cfg.Name, err)), nil
	}
	if !slices.ContainsFunc(tools, func(t mcpTool) bool { return t.Name == m.GetToolName() }) {
		return toolErr(fmt.Sprintf("MCP server %q no longer has a tool named %q.", cfg.Name, m.GetToolName())), nil
	}
	inst := s.rt.existing(keyOf(f, cfg.Name))
	if inst == nil {
		return toolErr(fmt.Sprintf("MCP server %q has been stopped.", cfg.Name)), nil
	}
	inst.mu.Lock()
	conn := inst.conn
	inst.mu.Unlock()
	if conn == nil {
		return toolErr(fmt.Sprintf("MCP server %q has been stopped.", cfg.Name)), nil
	}
	out, err := callTool(ctx, conn, m.GetToolName(), json.RawMessage(m.GetArgumentsJson()))
	if err != nil {
		if ctx.Err() != nil {
			return nil, connect.NewError(connect.CodeCanceled, ctx.Err())
		}
		return toolErr(err.Error()), nil
	}
	res := &mcpv1.CallConversationToolResponse{ContentText: out.text, IsError: out.isError}
	for _, im := range out.images {
		res.Images = append(res.Images, &mcpv1.McpContentImage{MimeType: im.mimeType, Data: im.data})
	}
	return connect.NewResponse(res), nil
}

func toolErr(text string) *connect.Response[mcpv1.CallConversationToolResponse] {
	return connect.NewResponse(&mcpv1.CallConversationToolResponse{ContentText: text, IsError: true})
}

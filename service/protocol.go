package service

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"
)

const (
	mcpProtocolVersion = "2025-06-18"
	maxMessageBytes    = 64 << 20
	stderrTailBytes    = 4 << 10
)

// rpcConn is one live connection to an MCP server (a child process on stdio, or a Streamable HTTP endpoint).
type rpcConn interface {
	call(ctx context.Context, method string, params any) (json.RawMessage, error)
	notify(method string, params any) error
	done() <-chan struct{}
	exitReason() string
	close()
}

type rpcEnvelope struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

type rpcError struct {
	Code    int             `json:"code"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data,omitempty"`
}

func (e *rpcError) Error() string { return fmt.Sprintf("MCP error %d: %s", e.Code, e.Message) }

type rpcReply struct {
	result json.RawMessage
	err    error
}

type mcpTool struct {
	Name        string          `json:"name"`
	Title       string          `json:"title,omitempty"`
	Description string          `json:"description,omitempty"`
	InputSchema json.RawMessage `json:"inputSchema,omitempty"`
	Annotations *struct {
		Title        string `json:"title,omitempty"`
		ReadOnlyHint bool   `json:"readOnlyHint,omitempty"`
	} `json:"annotations,omitempty"`
}

func (t mcpTool) readOnly() bool { return t.Annotations != nil && t.Annotations.ReadOnlyHint }

func initialize(ctx context.Context, c rpcConn) error {
	if _, err := c.call(ctx, "initialize", map[string]any{
		"protocolVersion": mcpProtocolVersion,
		"capabilities":    map[string]any{},
		"clientInfo":      map[string]any{"name": "vantaloom", "version": "3.0.0"},
	}); err != nil {
		return fmt.Errorf("initialize: %w", err)
	}
	return c.notify("notifications/initialized", map[string]any{})
}

func listTools(ctx context.Context, c rpcConn) ([]mcpTool, error) {
	var all []mcpTool
	cursor := ""
	for page := 0; page < 50; page++ {
		params := map[string]any{}
		if cursor != "" {
			params["cursor"] = cursor
		}
		raw, err := c.call(ctx, "tools/list", params)
		if err != nil {
			return nil, fmt.Errorf("tools/list: %w", err)
		}
		var res struct {
			Tools      []mcpTool `json:"tools"`
			NextCursor string    `json:"nextCursor"`
		}
		if err := json.Unmarshal(raw, &res); err != nil {
			return nil, fmt.Errorf("tools/list: %w", err)
		}
		all = append(all, res.Tools...)
		if res.NextCursor == "" {
			return all, nil
		}
		cursor = res.NextCursor
	}
	return all, nil
}

type toolOutput struct {
	text    string
	isError bool
	images  []imageBlock
}

type imageBlock struct {
	mimeType string
	data     []byte
}

func callTool(ctx context.Context, c rpcConn, name string, args json.RawMessage) (toolOutput, error) {
	if len(bytes.TrimSpace(args)) == 0 {
		args = json.RawMessage(`{}`)
	}
	raw, err := c.call(ctx, "tools/call", map[string]any{"name": name, "arguments": args})
	if err != nil {
		return toolOutput{}, err
	}
	var res struct {
		Content []struct {
			Type     string          `json:"type"`
			Text     string          `json:"text"`
			Data     []byte          `json:"data"`
			MimeType string          `json:"mimeType"`
			Resource json.RawMessage `json:"resource"`
			URI      string          `json:"uri"`
			Name     string          `json:"name"`
		} `json:"content"`
		StructuredContent json.RawMessage `json:"structuredContent"`
		IsError           bool            `json:"isError"`
	}
	if err := json.Unmarshal(raw, &res); err != nil {
		return toolOutput{}, fmt.Errorf("tools/call result: %w", err)
	}
	out := toolOutput{isError: res.IsError}
	var parts []string
	for _, block := range res.Content {
		switch block.Type {
		case "text":
			parts = append(parts, block.Text)
		case "image":
			out.images = append(out.images, imageBlock{mimeType: block.MimeType, data: block.Data})
		case "resource":
			parts = append(parts, string(block.Resource))
		case "resource_link":
			parts = append(parts, strings.TrimSpace(block.Name+" "+block.URI))
		default:
			parts = append(parts, "["+block.Type+" content]")
		}
	}
	if len(parts) == 0 && len(bytes.TrimSpace(res.StructuredContent)) > 0 {
		parts = append(parts, string(res.StructuredContent))
	}
	out.text = strings.Join(parts, "\n")
	return out, nil
}

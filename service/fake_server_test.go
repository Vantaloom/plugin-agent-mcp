package service

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
)

// The test binary doubles as a stdio MCP server when VTL_FAKE_MCP_SERVER is set (the runtime starts it through
// sdk/go/proc like any real server). VTL_FAKE_MCP_TOOLS lists its tools; calling the tool named "crash" makes it
// exit with a message on stderr.
func TestMain(m *testing.M) {
	if os.Getenv("VTL_FAKE_MCP_SERVER") == "1" {
		serveFakeMCP()
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func serveFakeMCP() {
	tools := strings.Split(os.Getenv("VTL_FAKE_MCP_TOOLS"), ",")
	in := bufio.NewScanner(os.Stdin)
	in.Buffer(make([]byte, 1<<20), 1<<20)
	out := json.NewEncoder(os.Stdout)
	for in.Scan() {
		var req struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
			Params json.RawMessage `json:"params"`
		}
		if json.Unmarshal(in.Bytes(), &req) != nil || len(req.ID) == 0 {
			continue // notifications
		}
		var result any
		switch req.Method {
		case "initialize":
			result = map[string]any{"protocolVersion": mcpProtocolVersion, "capabilities": map[string]any{"tools": map[string]any{}}, "serverInfo": map[string]any{"name": "fake"}}
		case "tools/list":
			var list []map[string]any
			for _, t := range tools {
				if t = strings.TrimSpace(t); t != "" {
					tool := map[string]any{"name": t, "description": "tool " + t, "inputSchema": map[string]any{"type": "object"}}
					if strings.HasPrefix(t, "read") {
						tool["annotations"] = map[string]any{"readOnlyHint": true}
					}
					list = append(list, tool)
				}
			}
			result = map[string]any{"tools": list}
		case "tools/call":
			var p struct {
				Name      string          `json:"name"`
				Arguments json.RawMessage `json:"arguments"`
			}
			_ = json.Unmarshal(req.Params, &p)
			if p.Name == "crash" {
				fmt.Fprintln(os.Stderr, "fake server: boom")
				os.Exit(3)
			}
			result = map[string]any{"content": []map[string]any{{"type": "text", "text": "called " + p.Name + " " + string(p.Arguments)}}}
		default:
			_ = out.Encode(map[string]any{"jsonrpc": "2.0", "id": req.ID, "error": map[string]any{"code": -32601, "message": "no"}})
			continue
		}
		_ = out.Encode(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": result})
	}
}

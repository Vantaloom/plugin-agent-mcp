package service

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type httpConn struct {
	url       string
	headers   map[string]string
	env       map[string]string
	client    *http.Client
	seq       atomic.Int64
	sessionMu sync.Mutex
	sessionID string
	onNotify  func(method string, params json.RawMessage)
	doneCh    chan struct{}
}

func newHTTPConn(cfg serverConfig, onNotify func(string, json.RawMessage)) *httpConn {
	return &httpConn{
		url:      cfg.URL,
		headers:  cfg.Headers,
		env:      cfg.Env,
		client:   &http.Client{Transport: &http.Transport{Proxy: nil, IdleConnTimeout: 90 * time.Second}},
		onNotify: onNotify,
		doneCh:   make(chan struct{}),
	}
}

func (c *httpConn) post(ctx context.Context, env rpcEnvelope) (*http.Response, error) {
	raw, err := json.Marshal(env)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.url, bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	req.Header.Set("MCP-Protocol-Version", mcpProtocolVersion)
	for k, v := range c.headers {
		req.Header.Set(k, expandMCPVarReferencesWith(v, c.env))
	}
	c.sessionMu.Lock()
	if c.sessionID != "" {
		req.Header.Set("Mcp-Session-Id", c.sessionID)
	}
	c.sessionMu.Unlock()
	res, err := c.client.Do(req)
	if err != nil {
		return nil, err
	}
	if sid := res.Header.Get("Mcp-Session-Id"); sid != "" {
		c.sessionMu.Lock()
		c.sessionID = sid
		c.sessionMu.Unlock()
	}
	return res, nil
}

func (c *httpConn) call(ctx context.Context, method string, params any) (json.RawMessage, error) {
	rawParams, err := json.Marshal(params)
	if err != nil {
		return nil, err
	}
	id := c.seq.Add(1)
	idRaw := json.RawMessage(fmt.Sprint(id))
	res, err := c.post(ctx, rpcEnvelope{JSONRPC: "2.0", ID: idRaw, Method: method, Params: rawParams})
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	if res.StatusCode < 200 || res.StatusCode > 299 {
		body, _ := io.ReadAll(io.LimitReader(res.Body, 2048))
		return nil, fmt.Errorf("MCP HTTP %d: %s", res.StatusCode, strings.TrimSpace(string(body)))
	}
	if strings.HasPrefix(strings.ToLower(res.Header.Get("Content-Type")), "text/event-stream") {
		return c.readSSE(res.Body, string(idRaw))
	}
	body, err := io.ReadAll(io.LimitReader(res.Body, maxMessageBytes))
	if err != nil {
		return nil, err
	}
	var env rpcEnvelope
	if err := json.Unmarshal(body, &env); err != nil {
		return nil, fmt.Errorf("MCP HTTP reply is not JSON-RPC: %w", err)
	}
	if env.Error != nil {
		return nil, env.Error
	}
	return env.Result, nil
}

func (c *httpConn) readSSE(r io.Reader, id string) (json.RawMessage, error) {
	br := bufio.NewReaderSize(r, 64<<10)
	var data []byte
	flush := func() (json.RawMessage, bool, error) {
		defer func() { data = nil }()
		if len(bytes.TrimSpace(data)) == 0 {
			return nil, false, nil
		}
		var env rpcEnvelope
		if json.Unmarshal(data, &env) != nil {
			return nil, false, nil
		}
		if env.Method != "" && (len(env.ID) == 0 || string(env.ID) == "null") {
			if c.onNotify != nil {
				c.onNotify(env.Method, env.Params)
			}
			return nil, false, nil
		}
		if string(env.ID) != id {
			return nil, false, nil
		}
		if env.Error != nil {
			return nil, true, env.Error
		}
		return env.Result, true, nil
	}
	for {
		line, err := readLine(br)
		text := string(line)
		switch {
		case text == "":
			if res, ok, ferr := flush(); ok {
				return res, ferr
			}
		case strings.HasPrefix(text, "data:"):
			if len(data) > 0 {
				data = append(data, '\n')
			}
			data = append(data, strings.TrimPrefix(strings.TrimPrefix(text, "data:"), " ")...)
		}
		if err != nil {
			if res, ok, ferr := flush(); ok {
				return res, ferr
			}
			return nil, errors.New("MCP HTTP stream ended without a reply")
		}
	}
}

func (c *httpConn) notify(method string, params any) error {
	rawParams, err := json.Marshal(params)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	res, err := c.post(ctx, rpcEnvelope{JSONRPC: "2.0", Method: method, Params: rawParams})
	if err != nil {
		return err
	}
	_ = res.Body.Close()
	return nil
}

func (c *httpConn) done() <-chan struct{} { return c.doneCh }
func (c *httpConn) exitReason() string    { return "" }

func (c *httpConn) close() {
	defer func() {
		if c.client != nil {
			c.client.CloseIdleConnections()
		}
	}()
	c.sessionMu.Lock()
	sid := c.sessionID
	c.sessionMu.Unlock()
	if sid == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, c.url, nil)
	if err != nil {
		return
	}
	req.Header.Set("Mcp-Session-Id", sid)
	for k, v := range c.headers {
		req.Header.Set(k, expandMCPVarReferencesWith(v, c.env))
	}
	if res, err := c.client.Do(req); err == nil {
		_ = res.Body.Close()
	}
}

var mcpEnvRefPattern = regexp.MustCompile(`\$\{(?:env:)?([A-Za-z_][A-Za-z0-9_]*)(?::-([^}]*))?\}`)

// expandMCPVarReferencesWith resolves `${VAR}`, `${env:VAR}` and `${VAR:-fallback}` against `overrides` first,
// followed by the host process environment (H12). `overrides` is the server's own env, which also holds templates
// (a synced `"GITHUB_TOKEN": "${GITHUB_TOKEN}"`): only plain values count as an override — a template never stands in
// for a value, or the reference would resolve to itself (R2).
func expandMCPVarReferencesWith(val string, overrides map[string]string) string {
	if !strings.Contains(val, "${") {
		return val
	}
	return mcpEnvRefPattern.ReplaceAllStringFunc(val, func(match string) string {
		sub := mcpEnvRefPattern.FindStringSubmatch(match)
		if len(sub) < 2 {
			return match
		}
		if v, ok := overrides[sub[1]]; ok && v != "" && !strings.Contains(v, "${") {
			return v
		}
		if v, ok := os.LookupEnv(sub[1]); ok && v != "" {
			return v
		}
		if len(sub) >= 3 {
			return sub[2]
		}
		return ""
	})
}

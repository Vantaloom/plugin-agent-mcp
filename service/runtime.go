package service

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"sync"
	"time"

	mcpv1 "vantaloom.dev/proto/gen/vantaloom/plugins/agent_mcp/v1"
)

const (
	startTimeout = 45 * time.Second
	// A server that failed to start is not retried by tool listing within this window (calls still retry).
	failedStartBackoff = 2 * time.Minute
	// Session-level server processes nobody used for this long are stopped (started again when needed).
	sessionIdleStop = 30 * time.Minute
)

// instanceKey names one server process: system servers have one, session servers one per conversation.
type instanceKey struct {
	scope  mcpv1.McpScope
	convID string
	name   string
}

// instance is the runtime of one configured server.
type instance struct {
	key     instanceKey
	cfgHash string

	mu       sync.Mutex
	conn     rpcConn
	tools    []mcpTool
	err      string
	failedAt time.Time
	lastUsed time.Time
	starting chan struct{} // non-nil while a start is in flight
}

// runtime owns every server process of the plugin.
type runtime struct {
	mu        sync.Mutex
	instances map[instanceKey]*instance
	workDir   string // where stdio servers start (the user's home)
	now       func() time.Time
}

func newRuntime() *runtime {
	home, err := os.UserHomeDir()
	if err != nil {
		home = ""
	}
	return &runtime{instances: map[instanceKey]*instance{}, workDir: home, now: time.Now}
}

// instanceFor returns the instance of a server, replacing it (and stopping its process) when the config changed.
func (r *runtime) instanceFor(key instanceKey, cfg serverConfig) *instance {
	r.mu.Lock()
	defer r.mu.Unlock()
	h := cfg.hash()
	if inst := r.instances[key]; inst != nil {
		if inst.cfgHash == h {
			return inst
		}
		go inst.stop()
	}
	inst := &instance{key: key, cfgHash: h}
	r.instances[key] = inst
	return inst
}

func (r *runtime) existing(key instanceKey) *instance {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.instances[key]
}

// remove stops and forgets a server's process (uninstalled or disabled).
func (r *runtime) remove(key instanceKey) {
	r.mu.Lock()
	inst := r.instances[key]
	delete(r.instances, key)
	r.mu.Unlock()
	if inst != nil {
		inst.stop()
	}
}

// ensure starts the server if it is not running and returns its tools. retryFailed = false keeps a recently failed
// start failed (tool listing at turn start must not wait on a broken server every time).
func (r *runtime) ensure(ctx context.Context, inst *instance, cfg serverConfig, retryFailed bool) ([]mcpTool, error) {
	for {
		inst.mu.Lock()
		if inst.conn != nil {
			select {
			case <-inst.conn.done():
				// It ran and then died: restart now (the back-off is for servers that fail to start).
				inst.err = inst.conn.exitReason()
				inst.failedAt = time.Time{}
				inst.conn = nil
				inst.tools = nil
			default:
				inst.lastUsed = r.now()
				tools := inst.tools
				inst.mu.Unlock()
				return tools, nil
			}
		}
		if !retryFailed && inst.err != "" && r.now().Sub(inst.failedAt) < failedStartBackoff {
			err := errors.New(inst.err)
			inst.mu.Unlock()
			return nil, err
		}
		if wait := inst.starting; wait != nil {
			inst.mu.Unlock()
			select {
			case <-wait:
				retryFailed = false // the start we waited for is the retry
				continue
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		inst.starting = make(chan struct{})
		inst.mu.Unlock()

		conn, tools, err := r.start(ctx, inst, cfg)

		inst.mu.Lock()
		close(inst.starting)
		inst.starting = nil
		if err != nil {
			inst.err = err.Error()
			inst.failedAt = r.now()
			inst.mu.Unlock()
			return nil, err
		}
		inst.conn, inst.tools, inst.err = conn, tools, ""
		inst.lastUsed = r.now()
		inst.mu.Unlock()
		return tools, nil
	}
}

func (r *runtime) start(ctx context.Context, inst *instance, cfg serverConfig) (rpcConn, []mcpTool, error) {
	sctx, cancel := context.WithTimeout(ctx, startTimeout)
	defer cancel()
	onNotify := func(method string, _ json.RawMessage) {
		if method == "notifications/tools/list_changed" {
			go inst.refreshTools()
		}
	}
	var conn rpcConn
	switch cfg.Transport {
	case "stdio":
		c, err := startStdio(cfg, r.workDir, onNotify)
		if err != nil {
			return nil, nil, err
		}
		conn = c
	default:
		conn = newHTTPConn(cfg, onNotify)
	}
	if err := initialize(sctx, conn); err != nil {
		conn.close()
		return nil, nil, withExitReason(err, conn)
	}
	tools, err := listTools(sctx, conn)
	if err != nil {
		conn.close()
		return nil, nil, withExitReason(err, conn)
	}
	return conn, tools, nil
}

func withExitReason(err error, conn rpcConn) error {
	select {
	case <-conn.done():
		if reason := conn.exitReason(); reason != "" {
			return errors.New(reason)
		}
	default:
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return errors.New("MCP 服务启动超时（" + startTimeout.String() + "）")
	}
	return err
}

// refreshTools re-lists the tools after the server said they changed; the new list reaches each conversation at its
// next user message.
func (i *instance) refreshTools() {
	i.mu.Lock()
	conn := i.conn
	i.mu.Unlock()
	if conn == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	tools, err := listTools(ctx, conn)
	if err != nil {
		return
	}
	i.mu.Lock()
	if i.conn == conn {
		i.tools = tools
	}
	i.mu.Unlock()
}

func (i *instance) stop() {
	i.mu.Lock()
	conn := i.conn
	i.conn = nil
	i.tools = nil
	i.mu.Unlock()
	if conn != nil {
		conn.close()
	}
}

// status is what the settings pages show for one server.
func (i *instance) status() (mcpv1.McpServerState, string, []mcpTool) {
	if i == nil {
		return mcpv1.McpServerState_MCP_SERVER_STATE_IDLE, "", nil
	}
	i.mu.Lock()
	defer i.mu.Unlock()
	if i.conn != nil {
		select {
		case <-i.conn.done():
			return mcpv1.McpServerState_MCP_SERVER_STATE_FAILED, i.conn.exitReason(), nil
		default:
			return mcpv1.McpServerState_MCP_SERVER_STATE_RUNNING, "", i.tools
		}
	}
	if i.err != "" {
		return mcpv1.McpServerState_MCP_SERVER_STATE_FAILED, i.err, nil
	}
	return mcpv1.McpServerState_MCP_SERVER_STATE_IDLE, "", nil
}

// stopIdleSessionServers stops session-level processes nobody used for sessionIdleStop.
func (r *runtime) stopIdleSessionServers() {
	r.mu.Lock()
	var idle []*instance
	for k, inst := range r.instances {
		if k.scope != mcpv1.McpScope_MCP_SCOPE_SESSION {
			continue
		}
		inst.mu.Lock()
		running := inst.conn != nil
		last := inst.lastUsed
		inst.mu.Unlock()
		if running && r.now().Sub(last) > sessionIdleStop {
			idle = append(idle, inst)
			delete(r.instances, k)
		}
	}
	r.mu.Unlock()
	for _, inst := range idle {
		inst.stop()
	}
}

func (r *runtime) closeAll() {
	r.mu.Lock()
	all := make([]*instance, 0, len(r.instances))
	for _, inst := range r.instances {
		all = append(all, inst)
	}
	r.instances = map[instanceKey]*instance{}
	r.mu.Unlock()
	for _, inst := range all {
		inst.stop()
	}
}

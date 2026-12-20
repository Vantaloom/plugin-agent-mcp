package service

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"vantaloom.dev/sdk/go/proc"
)

type tailBuffer struct {
	mu  sync.Mutex
	buf []byte
}

func (t *tailBuffer) Write(p []byte) (int, error) {
	t.mu.Lock()
	t.buf = append(t.buf, p...)
	if len(t.buf) > stderrTailBytes {
		t.buf = t.buf[len(t.buf)-stderrTailBytes:]
	}
	t.mu.Unlock()
	return len(p), nil
}

func (t *tailBuffer) String() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return strings.TrimSpace(string(t.buf))
}

type stdioConn struct {
	mp       *proc.ManagedProcess
	cancel   context.CancelFunc
	stdin    *io.PipeWriter
	writeMu  sync.Mutex
	seq      atomic.Int64
	pendMu   sync.Mutex
	pending  map[int64]chan rpcReply
	onNotify func(method string, params json.RawMessage)
	stderr   *tailBuffer
	doneCh   chan struct{}
	reason   atomic.Value // string
}

// startStdio launches the server through sdk/go/proc (tree-kill job object, no console window).
func startStdio(cfg serverConfig, dir string, onNotify func(string, json.RawMessage)) (*stdioConn, error) {
	bin, ok := proc.ResolveExecutable(cfg.Command)
	if !ok {
		return nil, fmt.Errorf("找不到命令 %q", cfg.Command)
	}
	env := os.Environ()
	for k, v := range cfg.Env {
		env = append(env, k+"="+expandMCPVarReferencesWith(v, cfg.Env))
	}
	inR, inW := io.Pipe()
	outR, outW := io.Pipe()
	ctx, cancel := context.WithCancel(context.Background())
	c := &stdioConn{
		cancel:   cancel,
		stdin:    inW,
		pending:  map[int64]chan rpcReply{},
		onNotify: onNotify,
		stderr:   &tailBuffer{},
		doneCh:   make(chan struct{}),
	}
	mp, err := proc.Start(ctx, proc.Spec{Path: bin, Args: cfg.Args, Dir: dir, Env: env, Stdin: inR, Stdout: outW, Stderr: c.stderr})
	if err != nil {
		cancel()
		_ = inW.Close()
		_ = outR.Close()
		return nil, fmt.Errorf("启动 %s：%w", cfg.Command, err)
	}
	c.mp = mp
	go c.readLoop(outR)
	go func() {
		werr := mp.Wait()
		_ = outW.Close()
		_ = inR.Close()
		reason := "MCP 服务进程退出了"
		if werr != nil {
			reason += "（" + werr.Error() + "）"
		}
		if tail := c.stderr.String(); tail != "" {
			reason += "：" + tail
		}
		c.reason.Store(reason)
		close(c.doneCh)
		c.failPending(errors.New(reason))
	}()
	return c, nil
}

func (c *stdioConn) readLoop(r io.Reader) {
	br := bufio.NewReaderSize(r, 64<<10)
	for {
		line, err := readLine(br)
		if len(bytes.TrimSpace(line)) > 0 {
			c.dispatch(line)
		}
		if err != nil {
			return
		}
	}
}

func readLine(br *bufio.Reader) ([]byte, error) {
	var out []byte
	for {
		chunk, isPrefix, err := br.ReadLine()
		out = append(out, chunk...)
		if len(out) > maxMessageBytes {
			return nil, errors.New("MCP message too large")
		}
		if err != nil || !isPrefix {
			return out, err
		}
	}
}

func (c *stdioConn) dispatch(line []byte) {
	var env rpcEnvelope
	if json.Unmarshal(line, &env) != nil {
		return
	}
	hasID := len(env.ID) > 0 && string(env.ID) != "null"
	switch {
	case env.Method != "" && hasID:
		c.answerServerRequest(env)
	case env.Method != "":
		if c.onNotify != nil {
			c.onNotify(env.Method, env.Params)
		}
	case hasID:
		var id int64
		if json.Unmarshal(env.ID, &id) != nil {
			return
		}
		c.pendMu.Lock()
		ch := c.pending[id]
		delete(c.pending, id)
		c.pendMu.Unlock()
		if ch == nil {
			return
		}
		if env.Error != nil {
			ch <- rpcReply{err: env.Error}
		} else {
			ch <- rpcReply{result: env.Result}
		}
	}
}

func (c *stdioConn) answerServerRequest(env rpcEnvelope) {
	reply := rpcEnvelope{JSONRPC: "2.0", ID: env.ID}
	switch env.Method {
	case "ping":
		reply.Result = json.RawMessage(`{}`)
	case "roots/list":
		reply.Result = json.RawMessage(`{"roots":[]}`)
	default:
		reply.Error = &rpcError{Code: -32601, Message: "method not supported by Vantaloom: " + env.Method}
	}
	_ = c.write(reply)
}

func (c *stdioConn) write(v any) error {
	raw, err := json.Marshal(v)
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	_, err = c.stdin.Write(raw)
	return err
}

func (c *stdioConn) call(ctx context.Context, method string, params any) (json.RawMessage, error) {
	id := c.seq.Add(1)
	ch := make(chan rpcReply, 1)
	c.pendMu.Lock()
	c.pending[id] = ch
	c.pendMu.Unlock()
	rawParams, err := json.Marshal(params)
	if err != nil {
		return nil, err
	}
	if err := c.write(rpcEnvelope{JSONRPC: "2.0", ID: json.RawMessage(fmt.Sprint(id)), Method: method, Params: rawParams}); err != nil {
		c.pendMu.Lock()
		delete(c.pending, id)
		c.pendMu.Unlock()
		select {
		case <-c.doneCh:
			return nil, errors.New(c.exitReason())
		default:
		}
		return nil, err
	}
	select {
	case r := <-ch:
		return r.result, r.err
	case <-c.doneCh:
		return nil, errors.New(c.exitReason())
	case <-ctx.Done():
		c.pendMu.Lock()
		delete(c.pending, id)
		c.pendMu.Unlock()
		_ = c.notify("notifications/cancelled", map[string]any{"requestId": id, "reason": "cancelled by the client"})
		return nil, ctx.Err()
	}
}

func (c *stdioConn) notify(method string, params any) error {
	rawParams, err := json.Marshal(params)
	if err != nil {
		return err
	}
	return c.write(rpcEnvelope{JSONRPC: "2.0", Method: method, Params: rawParams})
}

func (c *stdioConn) failPending(err error) {
	c.pendMu.Lock()
	defer c.pendMu.Unlock()
	for id, ch := range c.pending {
		ch <- rpcReply{err: err}
		delete(c.pending, id)
	}
}

func (c *stdioConn) done() <-chan struct{} { return c.doneCh }

func (c *stdioConn) exitReason() string {
	if v, ok := c.reason.Load().(string); ok {
		return v
	}
	return "MCP 服务进程退出了"
}

func (c *stdioConn) close() {
	_ = c.stdin.Close()
	if c.mp != nil {
		_ = c.mp.GracefulStop(2 * time.Second)
	}
	c.cancel()
}

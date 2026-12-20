// Package service implements builtin.agent-mcp: MCP servers Vantaloom installs for every agent, system-level
// (<data>/agent-mcp/servers.json, one shared process) and session-level (the conversation folder's
// capabilities/mcp-servers.json, one process per conversation); the tools a conversation can see (acp-host folds
// them into the Vantaloom MCP mount); and installs an agent asks for (install.go).
package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	mcpv1 "vantaloom.dev/proto/gen/vantaloom/plugins/agent_mcp/v1"
)

const sessionServersFile = "mcp-servers.json"

var serverNamePattern = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,31}$`)

var (
	errBadName        = errors.New("MCP 服务名只能用小写字母、数字和 -，1–32 个字")
	errNeedConv       = errors.New("会话级 MCP 服务要给会话 id")
	errBadScope       = errors.New("范围只能是系统级或会话级")
	errExists         = errors.New("同一范围里已经有同名的 MCP 服务")
	errNotFound       = errors.New("没有这个 MCP 服务")
	errBadTransport   = errors.New("要么给启动命令（stdio），要么给 http(s) 地址，二选一")
	errReadOnlySynced = errors.New("外部智能体配置文件里的 MCP 服务为原地只读同步，不能在这里删除（可关闭右侧启用开关，或在原配置删除）")
)

// serverConfig is one server as stored on disk or synthesized from a synced external ACP adapter config (H12).
type serverConfig struct {
	Name              string            `json:"name"`
	OriginName        string            `json:"-"`
	Source            string            `json:"-"` // "vantaloom" | "claude-code" | "codex" | "antigravity"
	Sources           []string          `json:"-"`
	SourcePath        string            `json:"-"`
	ReadOnly          bool              `json:"-"`
	Unsupported       string            `json:"-"` // e.g. "unsupported_sse"
	MissingEnvKeys    []string          `json:"-"`
	MissingHeaderKeys []string          `json:"-"`
	Transport         string            `json:"transport"` // "stdio" | "http"
	Command           string            `json:"command,omitempty"`
	Args              []string          `json:"args,omitempty"`
	Env               map[string]string `json:"env,omitempty"`
	URL               string            `json:"url,omitempty"`
	Headers           map[string]string `json:"headers,omitempty"`
	Enabled           bool              `json:"enabled"`
	AddedAt           int64             `json:"addedAtUnixMs,omitempty"`
}

func (c serverConfig) needsSecrets() bool {
	return len(c.MissingEnvKeys) > 0 || len(c.MissingHeaderKeys) > 0
}

type serversFile struct {
	Servers []serverConfig `json:"servers"`
}

// hash identifies a server's launch parameters: a changed config means a new process.
func (c serverConfig) hash() string {
	clone := c
	clone.Enabled = false
	clone.AddedAt = 0
	raw, _ := json.Marshal(clone)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:8])
}

func configFromProto(p *mcpv1.McpServerConfig) (serverConfig, error) {
	if p == nil {
		return serverConfig{}, errBadTransport
	}
	c := serverConfig{
		Name:    strings.TrimSpace(p.GetName()),
		Command: strings.TrimSpace(p.GetCommand()),
		URL:     strings.TrimSpace(p.GetUrl()),
		Enabled: true,
		AddedAt: time.Now().UnixMilli(),
	}
	for _, a := range p.GetArgs() {
		c.Args = append(c.Args, a)
	}
	if len(p.GetEnv()) > 0 {
		c.Env = maps.Clone(p.GetEnv())
	}
	if len(p.GetHeaders()) > 0 {
		c.Headers = maps.Clone(p.GetHeaders())
	}
	switch p.GetTransport() {
	case mcpv1.McpTransport_MCP_TRANSPORT_STDIO:
		c.Transport = "stdio"
	case mcpv1.McpTransport_MCP_TRANSPORT_HTTP:
		c.Transport = "http"
	case mcpv1.McpTransport_MCP_TRANSPORT_UNSPECIFIED:
		if c.Command != "" {
			c.Transport = "stdio"
		} else {
			c.Transport = "http"
		}
	}
	return c, c.validate()
}

func (c serverConfig) validate() error {
	if !serverNamePattern.MatchString(c.Name) {
		return errBadName
	}
	switch c.Transport {
	case "stdio":
		if c.Command == "" || c.URL != "" || len(c.Headers) > 0 {
			return errBadTransport
		}
	case "http":
		if c.Command != "" || len(c.Args) > 0 || len(c.Env) > 0 {
			return errBadTransport
		}
		u, err := url.Parse(c.URL)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return errBadTransport
		}
	default:
		return errBadTransport
	}
	for k := range c.Env {
		if strings.TrimSpace(k) == "" || strings.ContainsAny(k, "=\x00") {
			return fmt.Errorf("环境变量名 %q 不合法", k)
		}
	}
	return nil
}

func (c serverConfig) toProto(scope mcpv1.McpScope) *mcpv1.McpServer {
	src := c.Source
	if src == "" {
		src = "vantaloom"
	}
	srcs := c.Sources
	if len(srcs) == 0 {
		srcs = []string{src}
	}
	orig := c.OriginName
	if orig == "" {
		orig = c.Name
	}
	out := &mcpv1.McpServer{
		Scope:             scope,
		Name:              c.Name,
		OriginName:        orig,
		Source:            src,
		Sources:           slices.Clone(srcs),
		SourcePath:        c.SourcePath,
		ReadOnly:          c.ReadOnly,
		MissingEnvKeys:    slices.Clone(c.MissingEnvKeys),
		MissingHeaderKeys: slices.Clone(c.MissingHeaderKeys),
		Command:           c.Command,
		Args:              slices.Clone(c.Args),
		Url:               c.URL,
		Enabled:           c.Enabled,
	}
	if c.Transport == "http" {
		out.Transport = mcpv1.McpTransport_MCP_TRANSPORT_HTTP
	} else {
		out.Transport = mcpv1.McpTransport_MCP_TRANSPORT_STDIO
	}
	envKeys := maps.Keys(c.Env)
	allEnv := map[string]bool{}
	for k := range envKeys {
		allEnv[k] = true
	}
	for _, k := range c.MissingEnvKeys {
		allEnv[k] = true
	}
	out.EnvKeys = slices.Sorted(maps.Keys(allEnv))

	allHdr := map[string]bool{}
	for k := range c.Headers {
		allHdr[k] = true
	}
	for _, k := range c.MissingHeaderKeys {
		allHdr[k] = true
	}
	out.HeaderKeys = slices.Sorted(maps.Keys(allHdr))
	return out
}

// scopeFile is where one scope keeps its servers.
type scopeFile struct {
	scope  mcpv1.McpScope
	convID string // empty for system
	path   string
}

func (s *Service) fileFor(ctx context.Context, scope mcpv1.McpScope, convID string) (scopeFile, error) {
	switch scope {
	case mcpv1.McpScope_MCP_SCOPE_SYSTEM:
		return scopeFile{scope: scope, path: s.systemFile}, nil
	case mcpv1.McpScope_MCP_SCOPE_SESSION:
		if strings.TrimSpace(convID) == "" {
			return scopeFile{}, errNeedConv
		}
		if s.sessions == nil {
			return scopeFile{}, errors.New("session-files is unavailable")
		}
		capDir, err := s.sessions.CapabilitiesDir(ctx, convID)
		if err != nil {
			return scopeFile{}, err
		}
		return scopeFile{scope: scope, convID: convID, path: filepath.Join(capDir, sessionServersFile)}, nil
	default:
		return scopeFile{}, errBadScope
	}
}

func readServers(path string) ([]serverConfig, error) {
	raw, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var f serversFile
	if err := json.Unmarshal(raw, &f); err != nil {
		return nil, fmt.Errorf("read %s: %w", path, err)
	}
	slices.SortFunc(f.Servers, func(a, b serverConfig) int { return strings.Compare(a.Name, b.Name) })
	return f.Servers, nil
}

func writeServers(path string, servers []serverConfig) error {
	raw, err := json.MarshalIndent(serversFile{Servers: servers}, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	tmp := fmt.Sprintf("%s.%d.tmp", path, time.Now().UnixNano())
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return nil
}

func findServer(servers []serverConfig, name string) (serverConfig, int) {
	for i, c := range servers {
		if c.Name == name {
			return c, i
		}
	}
	return serverConfig{}, -1
}

// visibleServer is a server a conversation can use, with the scope it comes from.
type visibleServer struct {
	scope  mcpv1.McpScope
	convID string
	cfg    serverConfig
}

// visibleServers is what a conversation sees: its enabled session servers, then the enabled, ready-to-run system
// servers whose name no enabled session server takes. Servers still missing refilled secrets or using unsupported legacy
// SSE transport are omitted until resolved.
func (s *Service) visibleServers(ctx context.Context, convID, excludeSource string) ([]visibleServer, error) {
	sys, err := s.listSystemServers(ctx, excludeSource)
	if err != nil {
		return nil, err
	}
	var sess []serverConfig
	if strings.TrimSpace(convID) != "" {
		f, err := s.fileFor(ctx, mcpv1.McpScope_MCP_SCOPE_SESSION, convID)
		if err != nil {
			return nil, err
		}
		if sess, err = readServers(f.path); err != nil {
			return nil, err
		}
	}
	taken := map[string]bool{}
	var out []visibleServer
	for _, c := range sess {
		if c.Enabled {
			taken[c.Name] = true
			out = append(out, visibleServer{scope: mcpv1.McpScope_MCP_SCOPE_SESSION, convID: convID, cfg: c})
		}
	}
	for _, c := range sys {
		if c.Enabled && !c.needsSecrets() && c.Unsupported == "" && !taken[c.Name] {
			out = append(out, visibleServer{scope: mcpv1.McpScope_MCP_SCOPE_SYSTEM, cfg: c})
		}
	}
	slices.SortFunc(out, func(a, b visibleServer) int { return strings.Compare(a.cfg.Name, b.cfg.Name) })
	return out, nil
}

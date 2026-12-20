package service

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"connectrpc.com/connect"

	"vantaloom.dev/proto/gen/vantaloom/harness/v1/harnessv1connect"
	mcpv1 "vantaloom.dev/proto/gen/vantaloom/plugins/agent_mcp/v1"
	"vantaloom.dev/proto/gen/vantaloom/plugins/agent_mcp/v1/agent_mcpv1connect"
	"vantaloom.dev/sdk/go/config"
)

// maxExposedName is the longest tool name agents accept (Claude, OpenAI function names).
const maxExposedName = 64

// Service is the AgentMcpService handler.
type Service struct {
	agent_mcpv1connect.UnimplementedAgentMcpServiceHandler

	systemFile string
	syncedFile string
	sessions   SessionDirs
	harness    harnessv1connect.HarnessServiceClient
	external   ExternalSourceClient
	vault      config.Vault
	rt         *runtime

	cfgMu sync.Mutex // serializes local disk writes (never held across external RPCs)
}

func NewService(dataDir string, sessions SessionDirs, harness harnessv1connect.HarnessServiceClient) (*Service, error) {
	return NewServiceWithExternal(dataDir, sessions, harness, nil)
}

func NewServiceWithExternal(dataDir string, sessions SessionDirs, harness harnessv1connect.HarnessServiceClient, external ExternalSourceClient) (*Service, error) {
	return NewServiceWithVault(dataDir, sessions, harness, external, nil)
}

func NewServiceWithVault(
	dataDir string,
	sessions SessionDirs,
	harness harnessv1connect.HarnessServiceClient,
	external ExternalSourceClient,
	vault config.Vault,
) (*Service, error) {
	root := filepath.Join(dataDir, "agent-mcp")
	if err := os.MkdirAll(root, 0o700); err != nil {
		return nil, err
	}
	if vault == nil {
		v, err := config.OpenAESVault(filepath.Join(root, "vault"))
		if err != nil {
			return nil, err
		}
		vault = v
	}
	return &Service{
		systemFile: filepath.Join(root, "servers.json"),
		syncedFile: filepath.Join(root, "synced-overlays.json"),
		sessions:   sessions,
		harness:    harness,
		external:   external,
		vault:      vault,
		rt:         newRuntime(),
	}, nil
}

// RunJanitor stops idle session-level server processes until ctx ends.
func (s *Service) RunJanitor(ctx context.Context) {
	t := time.NewTicker(5 * time.Minute)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			s.rt.stopIdleSessionServers()
		}
	}
}

func (s *Service) Close() {
	s.rt.closeAll()
}

func mcpErr(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, errBadName), errors.Is(err, errNeedConv), errors.Is(err, errBadScope), errors.Is(err, errBadTransport):
		return connect.NewError(connect.CodeInvalidArgument, err)
	case errors.Is(err, errExists):
		return connect.NewError(connect.CodeAlreadyExists, err)
	case errors.Is(err, errReadOnlySynced):
		return connect.NewError(connect.CodeFailedPrecondition, err)
	case errors.Is(err, errNotFound):
		return connect.NewError(connect.CodeNotFound, err)
	default:
		var ce *connect.Error
		if errors.As(err, &ce) {
			return err
		}
		return connect.NewError(connect.CodeInternal, err)
	}
}

func keyOf(f scopeFile, name string) instanceKey {
	return instanceKey{scope: f.scope, convID: f.convID, name: name}
}

// exposedName is the tool's name in the Vantaloom MCP mount: <server>__<tool>.
func exposedName(server, tool string) string {
	var b strings.Builder
	b.WriteString(server)
	b.WriteString("__")
	for _, r := range tool {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' || r == '-' {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	if b.Len() > maxExposedName {
		return ""
	}
	return b.String()
}

func (s *Service) serverStatus(f scopeFile, c serverConfig) *mcpv1.McpServer {
	out := c.toProto(f.scope)
	if !c.Enabled {
		out.State = mcpv1.McpServerState_MCP_SERVER_STATE_DISABLED
		return out
	}
	if c.Unsupported != "" {
		out.State = mcpv1.McpServerState_MCP_SERVER_STATE_FAILED
		out.Error = c.Unsupported
		return out
	}
	if c.needsSecrets() {
		out.State = mcpv1.McpServerState_MCP_SERVER_STATE_NEEDS_SECRETS
		return out
	}
	inst := s.rt.existing(keyOf(f, c.Name))
	if inst != nil && inst.cfgHash != c.hash() {
		inst = nil
	}
	state, errText, tools := inst.status()
	out.State, out.Error = state, errText
	for _, t := range tools {
		out.Tools = append(out.Tools, &mcpv1.McpToolInfo{
			Name: t.Name, ExposedName: exposedName(c.Name, t.Name), Description: t.Description, ReadOnly: t.readOnly(),
		})
	}
	return out
}

func (s *Service) ListMcpServers(ctx context.Context, req *connect.Request[mcpv1.ListMcpServersRequest]) (*connect.Response[mcpv1.ListMcpServersResponse], error) {
	sysFile := scopeFile{scope: mcpv1.McpScope_MCP_SCOPE_SYSTEM, path: s.systemFile}
	sys, err := s.listSystemServers(ctx, "")
	if err != nil {
		return nil, mcpErr(err)
	}
	res := &mcpv1.ListMcpServersResponse{}
	for _, c := range sys {
		res.System = append(res.System, s.serverStatus(sysFile, c))
	}
	if convID := strings.TrimSpace(req.Msg.GetConversationId()); convID != "" {
		f, err := s.fileFor(ctx, mcpv1.McpScope_MCP_SCOPE_SESSION, convID)
		if err != nil {
			return nil, mcpErr(err)
		}
		sess, err := readServers(f.path)
		if err != nil {
			return nil, mcpErr(err)
		}
		hiding := map[string]bool{}
		for _, c := range sess {
			res.Session = append(res.Session, s.serverStatus(f, c))
			if c.Enabled {
				hiding[c.Name] = true
			}
		}
		for _, srv := range res.System {
			srv.Shadowed = hiding[srv.GetName()]
		}
	}
	return connect.NewResponse(res), nil
}

// install tries the server first (start + tools/list) and saves it only when that works.
func (s *Service) install(ctx context.Context, f scopeFile, cfg serverConfig) (*mcpv1.McpServer, error) {
	s.cfgMu.Lock()
	existing, err := readServers(f.path)
	s.cfgMu.Unlock()
	if err != nil {
		return nil, err
	}
	if _, i := findServer(existing, cfg.Name); i >= 0 {
		return nil, errExists
	}
	key := keyOf(f, cfg.Name)
	inst := s.rt.instanceFor(key, cfg)
	if _, err := s.rt.ensure(ctx, inst, cfg, true); err != nil {
		s.rt.remove(key)
		return nil, connect.NewError(connect.CodeFailedPrecondition, fmt.Errorf("MCP 服务 %s 起不来，没有安装：%w", cfg.Name, err))
	}
	s.cfgMu.Lock()
	defer s.cfgMu.Unlock()
	servers, err := readServers(f.path)
	if err != nil {
		s.rt.remove(key)
		return nil, err
	}
	if _, i := findServer(servers, cfg.Name); i >= 0 {
		s.rt.remove(key)
		return nil, errExists
	}
	if err := writeServers(f.path, append(servers, cfg)); err != nil {
		s.rt.remove(key)
		return nil, err
	}
	return s.serverStatus(f, cfg), nil
}

func (s *Service) AddMcpServer(ctx context.Context, req *connect.Request[mcpv1.AddMcpServerRequest]) (*connect.Response[mcpv1.AddMcpServerResponse], error) {
	cfg, err := configFromProto(req.Msg.GetConfig())
	if err != nil {
		return nil, mcpErr(err)
	}
	f, err := s.fileFor(ctx, req.Msg.GetScope(), req.Msg.GetConversationId())
	if err != nil {
		return nil, mcpErr(err)
	}
	srv, err := s.install(ctx, f, cfg)
	if err != nil {
		return nil, mcpErr(err)
	}
	return connect.NewResponse(&mcpv1.AddMcpServerResponse{Server: srv}), nil
}

func (s *Service) RemoveMcpServer(ctx context.Context, req *connect.Request[mcpv1.RemoveMcpServerRequest]) (*connect.Response[mcpv1.RemoveMcpServerResponse], error) {
	f, err := s.fileFor(ctx, req.Msg.GetScope(), req.Msg.GetConversationId())
	if err != nil {
		return nil, mcpErr(err)
	}
	name := strings.TrimSpace(req.Msg.GetName())
	var sysSnap []serverConfig
	if req.Msg.GetScope() == mcpv1.McpScope_MCP_SCOPE_SYSTEM {
		if sysSnap, err = s.listSystemServers(ctx, ""); err != nil {
			return nil, mcpErr(err)
		}
	}
	s.cfgMu.Lock()
	defer s.cfgMu.Unlock()
	servers, err := readServers(f.path)
	if err != nil {
		return nil, mcpErr(err)
	}
	_, i := findServer(servers, name)
	if i < 0 {
		if c, si := findServer(sysSnap, name); si >= 0 && c.ReadOnly {
			return nil, mcpErr(errReadOnlySynced)
		}
		return nil, mcpErr(errNotFound)
	}
	if err := writeServers(f.path, slices.Delete(servers, i, i+1)); err != nil {
		return nil, mcpErr(err)
	}
	s.rt.remove(keyOf(f, name))
	return connect.NewResponse(&mcpv1.RemoveMcpServerResponse{}), nil
}

func (s *Service) SetMcpServerEnabled(ctx context.Context, req *connect.Request[mcpv1.SetMcpServerEnabledRequest]) (*connect.Response[mcpv1.SetMcpServerEnabledResponse], error) {
	f, err := s.fileFor(ctx, req.Msg.GetScope(), req.Msg.GetConversationId())
	if err != nil {
		return nil, mcpErr(err)
	}
	name := strings.TrimSpace(req.Msg.GetName())
	var sysSnap []serverConfig
	var sysErr error
	if req.Msg.GetScope() == mcpv1.McpScope_MCP_SCOPE_SYSTEM {
		sysSnap, sysErr = s.listSystemServers(ctx, "")
	}

	s.cfgMu.Lock()
	servers, err := readServers(f.path)
	if err != nil {
		s.cfgMu.Unlock()
		return nil, mcpErr(err)
	}
	_, i := findServer(servers, name)
	if i < 0 {
		if req.Msg.GetScope() == mcpv1.McpScope_MCP_SCOPE_SYSTEM {
			if sysErr != nil {
				s.cfgMu.Unlock()
				return nil, mcpErr(sysErr)
			}
			c, si := findServer(sysSnap, name)
			if si >= 0 && c.ReadOnly {
				overlays, oErr := readSyncedOverlays(s.syncedFile)
				if oErr != nil {
					s.cfgMu.Unlock()
					return nil, mcpErr(oErr)
				}
				ov := overlays[name]
				v := req.Msg.GetEnabled()
				ov.Enabled = &v
				overlays[name] = ov
				wErr := writeSyncedOverlays(s.syncedFile, overlays)
				s.cfgMu.Unlock()
				if wErr != nil {
					return nil, mcpErr(wErr)
				}
				c.Enabled = v
				if !v {
					s.rt.remove(keyOf(f, name))
				}
				return connect.NewResponse(&mcpv1.SetMcpServerEnabledResponse{Server: s.serverStatus(f, c)}), nil
			}
		}
		s.cfgMu.Unlock()
		return nil, mcpErr(errNotFound)
	}
	servers[i].Enabled = req.Msg.GetEnabled()
	updated := servers[i]
	wErr := writeServers(f.path, servers)
	s.cfgMu.Unlock()
	if wErr != nil {
		return nil, mcpErr(wErr)
	}
	if !updated.Enabled {
		s.rt.remove(keyOf(f, name))
	}
	return connect.NewResponse(&mcpv1.SetMcpServerEnabledResponse{Server: s.serverStatus(f, updated)}), nil
}

// SetMcpServerSecrets stores user-supplied secret env/header values for a synced external MCP server inside Vantaloom's
// encrypted AES-256-GCM Vault (saving only `secret://...` refs in `synced-overlays.json`, never plaintext secrets),
// then attempts a test start when all missing secrets are filled and the server is enabled (H12).
func (s *Service) SetMcpServerSecrets(ctx context.Context, req *connect.Request[mcpv1.SetMcpServerSecretsRequest]) (*connect.Response[mcpv1.SetMcpServerSecretsResponse], error) {
	name := strings.TrimSpace(req.Msg.GetName())
	if name == "" {
		return nil, mcpErr(errBadName)
	}
	sysFile := scopeFile{scope: mcpv1.McpScope_MCP_SCOPE_SYSTEM, path: s.systemFile}

	// Query external synced server list OUTSIDE s.cfgMu so no 5s ConnectRPC ever runs under mutex!
	sys, err := s.listSystemServers(ctx, "")
	if err != nil {
		return nil, mcpErr(err)
	}
	cur, idx := findServer(sys, name)
	if idx < 0 || !cur.ReadOnly {
		return nil, mcpErr(errNotFound)
	}

	newEnvRefs := map[string]string{}
	var clearEnvKeys []string
	for k, v := range req.Msg.GetEnv() {
		k = strings.TrimSpace(k)
		if k == "" {
			continue
		}
		if strings.TrimSpace(v) == "" {
			clearEnvKeys = append(clearEnvKeys, k)
		} else {
			ref, pErr := s.putOverlaySecret(ctx, name, "env", k, v)
			if pErr != nil {
				return nil, mcpErr(pErr)
			}
			newEnvRefs[k] = ref
		}
	}

	newHeaderRefs := map[string]string{}
	var clearHeaderKeys []string
	for k, v := range req.Msg.GetHeaders() {
		k = strings.TrimSpace(k)
		if k == "" {
			continue
		}
		if strings.TrimSpace(v) == "" {
			clearHeaderKeys = append(clearHeaderKeys, k)
		} else {
			ref, pErr := s.putOverlaySecret(ctx, name, "header", k, v)
			if pErr != nil {
				return nil, mcpErr(pErr)
			}
			newHeaderRefs[k] = ref
		}
	}

	var staleRefs []string
	s.cfgMu.Lock()
	overlays, err := readSyncedOverlays(s.syncedFile)
	if err != nil {
		s.cfgMu.Unlock()
		return nil, mcpErr(err)
	}
	ov := overlays[name]
	if ov.EnvRefs == nil {
		ov.EnvRefs = map[string]string{}
	}
	if ov.HeaderRefs == nil {
		ov.HeaderRefs = map[string]string{}
	}
	for _, k := range clearEnvKeys {
		if oldRef := ov.EnvRefs[k]; oldRef != "" {
			staleRefs = append(staleRefs, oldRef)
		}
		delete(ov.EnvRefs, k)
	}
	for k, ref := range newEnvRefs {
		ov.EnvRefs[k] = ref
	}
	for _, k := range clearHeaderKeys {
		if oldRef := ov.HeaderRefs[k]; oldRef != "" {
			staleRefs = append(staleRefs, oldRef)
		}
		delete(ov.HeaderRefs, k)
	}
	for k, ref := range newHeaderRefs {
		ov.HeaderRefs[k] = ref
	}
	overlays[name] = ov
	wErr := writeSyncedOverlays(s.syncedFile, overlays)
	s.cfgMu.Unlock()
	if wErr != nil {
		return nil, mcpErr(wErr)
	}
	for _, ref := range staleRefs {
		s.deleteOverlaySecret(ctx, ref)
	}

	updatedList, err := s.listSystemServers(ctx, "")
	if err != nil {
		return nil, mcpErr(err)
	}
	updated, uIdx := findServer(updatedList, name)
	if uIdx < 0 {
		return nil, mcpErr(errNotFound)
	}
	s.rt.remove(keyOf(sysFile, name))
	if updated.Enabled && !updated.needsSecrets() && updated.Unsupported == "" {
		key := keyOf(sysFile, name)
		_, _ = s.rt.ensure(ctx, s.rt.instanceFor(key, updated), updated, true)
	}
	return connect.NewResponse(&mcpv1.SetMcpServerSecretsResponse{Server: s.serverStatus(sysFile, updated)}), nil
}

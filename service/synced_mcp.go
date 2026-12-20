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
	"os"
	"slices"
	"strings"
	"time"

	"connectrpc.com/connect"

	commonv1 "vantaloom.dev/proto/gen/vantaloom/common/v1"
	acphostv1 "vantaloom.dev/proto/gen/vantaloom/plugins/acp_host/v1"
	"vantaloom.dev/proto/gen/vantaloom/plugins/acp_host/v1/acp_hostv1connect"
	"vantaloom.dev/sdk/go/acp/adapterkit"
	"vantaloom.dev/sdk/go/config"
	"vantaloom.dev/sdk/go/plugin"
)

// ExternalSourceClient is the subset of AcpHostService used to read adapters' registered user-level MCP configs.
type ExternalSourceClient interface {
	ListAgentContextSources(context.Context, *connect.Request[acphostv1.ListAgentContextSourcesRequest]) (*connect.Response[acphostv1.ListAgentContextSourcesResponse], error)
}

var _ ExternalSourceClient = (acp_hostv1connect.AcpHostServiceClient)(nil)

const mcpVaultScope = "agent-mcp"

// syncedOverlaysFile persists Vantaloom-local enable/disable overrides and encrypted Vault secret references (`secret://...`)
// for synced external MCP servers (`0600`). External config files are NEVER modified and secret values are NEVER stored in plaintext.
type syncedServerOverlay struct {
	Enabled    *bool             `json:"enabled,omitempty"`
	EnvRefs    map[string]string `json:"envRefs,omitempty"`
	HeaderRefs map[string]string `json:"headerRefs,omitempty"`
}

type syncedOverlaysFile struct {
	Servers map[string]syncedServerOverlay `json:"servers"`
}

func readSyncedOverlays(path string) (map[string]syncedServerOverlay, error) {
	raw, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return map[string]syncedServerOverlay{}, nil
	}
	if err != nil {
		return nil, err
	}
	var f syncedOverlaysFile
	if err := json.Unmarshal(raw, &f); err != nil {
		return nil, fmt.Errorf("read %s: %w", path, err)
	}
	if f.Servers == nil {
		f.Servers = map[string]syncedServerOverlay{}
	}
	return f.Servers, nil
}

func writeSyncedOverlays(path string, overlays map[string]syncedServerOverlay) error {
	raw, err := json.MarshalIndent(syncedOverlaysFile{Servers: overlays}, "", "  ")
	if err != nil {
		return err
	}
	return adapterkit.WritePrivateFile(path, raw)
}

func syncedSecretVaultKey(serverName, kind, key string) string {
	sum := sha256.Sum256([]byte(serverName + "\x00" + kind + "\x00" + key))
	return "synced-" + hex.EncodeToString(sum[:12])
}

func (s *Service) putOverlaySecret(ctx context.Context, serverName, kind, key, plaintext string) (string, error) {
	if s.vault == nil {
		return "", errors.New("agent-mcp secret vault is not initialized")
	}
	vKey := syncedSecretVaultKey(serverName, kind, key)
	ref, err := s.vault.PutSecret(ctx, mcpVaultScope, vKey, []byte(plaintext))
	if err != nil {
		return "", err
	}
	return string(ref), nil
}

func (s *Service) deleteOverlaySecret(ctx context.Context, refStr string) {
	if s.vault == nil || strings.TrimSpace(refStr) == "" {
		return
	}
	_ = s.vault.DeleteSecret(ctx, config.SecretRef(strings.TrimSpace(refStr)))
}

// resolveOverlayMap reads the values the user filled in from the Vault. A value that cannot be read is an error, not
// a key that looks unfilled (R3).
func (s *Service) resolveOverlayMap(ctx context.Context, refs map[string]string) (map[string]string, error) {
	out := map[string]string{}
	for k, refStr := range refs {
		if strings.TrimSpace(refStr) == "" {
			continue
		}
		if s.vault == nil {
			return nil, errors.New("agent-mcp secret vault is not initialized")
		}
		plain, err := s.vault.ResolveSecret(ctx, config.SecretRef(refStr))
		if err != nil {
			return nil, fmt.Errorf("read the filled-in value of %s from the vault: %w", k, err)
		}
		if strings.TrimSpace(string(plain)) != "" {
			out[k] = string(plain)
		}
	}
	return out, nil
}

func externalMcpIdentityKey(originName string, d *acphostv1.AgentContextMcpDecl) string {
	var parts []string
	parts = append(parts, originName, d.GetTransport(), d.GetCommand(), d.GetUrl())
	parts = append(parts, d.GetArgs()...)
	for _, k := range slices.Sorted(maps.Keys(d.GetSafeEnv())) {
		parts = append(parts, "e:"+k+"="+d.GetSafeEnv()[k])
	}
	for _, k := range d.GetSecretEnvKeys() {
		parts = append(parts, "se:"+k)
	}
	for _, k := range slices.Sorted(maps.Keys(d.GetSafeHeaders())) {
		parts = append(parts, "h:"+k+"="+d.GetSafeHeaders()[k])
	}
	for _, k := range d.GetSecretHeaderKeys() {
		parts = append(parts, "sh:"+k)
	}
	var b strings.Builder
	for _, p := range parts {
		fmt.Fprintf(&b, "%d:%s;", len(p), p)
	}
	return b.String()
}

type externalMcpCandidate struct {
	baseSlug      string
	assignedName  string
	originName    string
	sourcePath    string
	primarySource string
	sources       []string
	decl          *acphostv1.AgentContextMcpDecl
}

// collectMissingTemplateEnvVars scans `${VAR}` / `${env:VAR}` templates (without non-empty `:-fallback`)
// in `values` and reports variables absent from both the host process environment and `suppliedEnv` (P1-03).
func collectMissingTemplateEnvVars(values map[string]string, suppliedEnv map[string]string) []string {
	if len(values) == 0 {
		return nil
	}
	var missing []string
	for _, rawVal := range values {
		if !strings.Contains(rawVal, "${") {
			continue
		}
		for _, sub := range mcpEnvRefPattern.FindAllStringSubmatch(rawVal, -1) {
			if len(sub) < 2 {
				continue
			}
			varName := strings.TrimSpace(sub[1])
			hasFallback := len(sub) >= 3 && sub[2] != ""
			if varName == "" || hasFallback {
				continue
			}
			if strings.TrimSpace(suppliedEnv[varName]) != "" {
				continue
			}
			if hostVal, ok := os.LookupEnv(varName); ok && strings.TrimSpace(hostVal) != "" {
				continue
			}
			if !slices.Contains(missing, varName) {
				missing = append(missing, varName)
			}
		}
	}
	slices.Sort(missing)
	return missing
}

// listSystemServers merges Vantaloom's own system servers (`servers.json`) with user-level MCP servers registered by
// synced ACP adapters (`acp-host.ListAgentContextSources`, H12).
//   - acp-host switched off: nothing to sync from, Vantaloom's own servers only. Any other failure is an error (no
//     silent drop of the synced servers); one adapter failing is reported on its own row by acp-host (R3).
//   - Deterministic naming (P0-02): names are disambiguated across the FULL synced set BEFORE `excludeSource` filtering
//     so `<name>` / `<name>--<source>` and overlay/secret bindings never mutate when an official track excludes its own source.
func (s *Service) listSystemServers(ctx context.Context, excludeSource string) ([]serverConfig, error) {
	own, err := readServers(s.systemFile)
	if err != nil {
		return nil, err
	}
	slugCounts := map[string]int{}
	taken := map[string]bool{}
	for i := range own {
		own[i].Source = "vantaloom"
		own[i].Sources = []string{"vantaloom"}
		own[i].OriginName = own[i].Name
		slugCounts[own[i].Name]++
		taken[own[i].Name] = true
	}
	if s.external == nil {
		return own, nil
	}

	lCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	res, err := s.external.ListAgentContextSources(lCtx, connect.NewRequest(&acphostv1.ListAgentContextSourcesRequest{
		Meta: &commonv1.CommandMeta{TargetNodeId: "local"},
	}))
	cancel()
	if err != nil {
		if plugin.IsCapabilityUnavailable(err) {
			return own, nil
		}
		return nil, fmt.Errorf("list the agents' user-level MCP servers: %w", err)
	}

	var extOrder []string
	byIdent := map[string]*externalMcpCandidate{}
	for _, agent := range res.Msg.GetAgents() {
		if !agent.GetSyncEnabled() {
			continue
		}
		rtID := strings.TrimSpace(agent.GetRuntimeId())
		if rtID == "" || rtID == "vantaloom" {
			continue
		}
		for _, src := range agent.GetSources() {
			if src.GetKind() != "mcp" || src.GetMcp() == nil {
				continue
			}
			origin := strings.TrimSpace(src.GetName())
			if origin == "" || origin == "vantaloom" {
				continue
			}
			slug := adapterkit.SlugifyExternalName(origin)
			if slug == "" {
				continue
			}
			idKey := externalMcpIdentityKey(slug, src.GetMcp())
			if existing, ok := byIdent[idKey]; ok {
				if !slices.Contains(existing.sources, rtID) {
					existing.sources = append(existing.sources, rtID)
				}
				continue
			}
			byIdent[idKey] = &externalMcpCandidate{
				baseSlug:      slug,
				originName:    origin,
				sourcePath:    src.GetPath(),
				primarySource: rtID,
				sources:       []string{rtID},
				decl:          src.GetMcp(),
			}
			extOrder = append(extOrder, idKey)
			slugCounts[slug]++
		}
	}
	if len(extOrder) == 0 {
		return own, nil
	}

	// Step 1: Deterministic disambiguation across the FULL synced set BEFORE `excludeSource` filtering!
	for _, idKey := range extOrder {
		cand := byIdent[idKey]
		name := adapterkit.DisambiguatedExternalName(
			cand.baseSlug,
			cand.primarySource,
			slugCounts[cand.baseSlug] > 1,
			func(n string) bool { return taken[n] },
		)
		for taken[name] {
			name = adapterkit.DisambiguatedExternalName(name, "2", true, func(n string) bool { return taken[n] })
		}
		taken[name] = true
		cand.assignedName = name
	}

	overlays, err := readSyncedOverlays(s.syncedFile)
	if err != nil {
		return nil, err
	}

	// Step 2: Filter by `excludeSource` only when projecting the final view.
	excl := strings.TrimSpace(excludeSource)
	out := slices.Clone(own)
	for _, idKey := range extOrder {
		cand := byIdent[idKey]
		if excl != "" && slices.Contains(cand.sources, excl) {
			continue
		}
		name := cand.assignedName
		ov := overlays[name]
		enabled := !cand.decl.GetDisabledInSource()
		if ov.Enabled != nil {
			enabled = *ov.Enabled
		}

		ovEnv, err := s.resolveOverlayMap(ctx, ov.EnvRefs)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", name, err)
		}
		ovHdrs, err := s.resolveOverlayMap(ctx, ov.HeaderRefs)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", name, err)
		}

		env := maps.Clone(cand.decl.GetSafeEnv())
		if env == nil {
			env = map[string]string{}
		}
		// Merge any user-supplied env values (covering both SecretEnvKeys and ${VAR} template refills).
		for k, v := range ovEnv {
			if strings.TrimSpace(v) != "" {
				env[k] = v
			}
		}

		var missingEnv []string
		for _, k := range cand.decl.GetSecretEnvKeys() {
			if val := strings.TrimSpace(ovEnv[k]); val != "" {
				env[k] = val
			} else {
				missingEnv = append(missingEnv, k)
			}
		}

		hdrs := maps.Clone(cand.decl.GetSafeHeaders())
		if hdrs == nil {
			hdrs = map[string]string{}
		}
		var missingHdrs []string
		for _, k := range cand.decl.GetSecretHeaderKeys() {
			if val := strings.TrimSpace(ovHdrs[k]); val != "" {
				hdrs[k] = val
			} else {
				missingHdrs = append(missingHdrs, k)
			}
		}

		// Check `${VAR}` references in SafeEnv & SafeHeaders against host env + refilled `ovEnv` (P1-03).
		for _, tv := range collectMissingTemplateEnvVars(cand.decl.GetSafeEnv(), ovEnv) {
			if !slices.Contains(missingEnv, tv) {
				missingEnv = append(missingEnv, tv)
			}
		}
		for _, tv := range collectMissingTemplateEnvVars(cand.decl.GetSafeHeaders(), ovEnv) {
			if !slices.Contains(missingEnv, tv) {
				missingEnv = append(missingEnv, tv)
			}
		}

		transport := "stdio"
		unsupported := ""
		switch cand.decl.GetTransport() {
		case "http":
			transport = "http"
		case "unsupported_sse":
			transport = "http"
			unsupported = "暂不支持旧版 SSE 传输（仅支持 stdio 与 Streamable HTTP）"
		}

		out = append(out, serverConfig{
			Name:              name,
			OriginName:        cand.originName,
			Source:            cand.primarySource,
			Sources:           slices.Clone(cand.sources),
			SourcePath:        cand.sourcePath,
			ReadOnly:          true,
			Unsupported:       unsupported,
			MissingEnvKeys:    missingEnv,
			MissingHeaderKeys: missingHdrs,
			Transport:         transport,
			Command:           cand.decl.GetCommand(),
			Args:              slices.Clone(cand.decl.GetArgs()),
			Env:               env,
			URL:               cand.decl.GetUrl(),
			Headers:           hdrs,
			Enabled:           enabled,
		})
	}
	slices.SortFunc(out, func(a, b serverConfig) int { return strings.Compare(a.Name, b.Name) })
	return out, nil
}

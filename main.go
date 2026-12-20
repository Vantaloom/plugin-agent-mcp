// Binary `vantaloom-plugin-agent-mcp` implements `AgentMcpService` (`builtin.agent-mcp`).
package main

import (
	"net/http"
	"path/filepath"

	"vantaloom.dev/plugins/agent-mcp/service"
	"vantaloom.dev/proto/gen/vantaloom/harness/v1/harnessv1connect"
	"vantaloom.dev/proto/gen/vantaloom/plugins/acp_host/v1/acp_hostv1connect"
	"vantaloom.dev/proto/gen/vantaloom/plugins/agent_mcp/v1/agent_mcpv1connect"
	"vantaloom.dev/proto/gen/vantaloom/plugins/session_files/v1/session_filesv1connect"
	"vantaloom.dev/proto/gen/vantaloom/resources/v1/resourcesv1connect"
	"vantaloom.dev/sdk/go/config"
	"vantaloom.dev/sdk/go/plugin"
	"vantaloom.dev/sdk/go/transport"
)

func main() {
	plugin.Run("builtin.agent-mcp", func(env plugin.RuntimeEnv, scope *plugin.Scope, mux *http.ServeMux) error {
		var sessions service.SessionDirs
		var gate harnessv1connect.HarnessServiceClient
		var extSources acp_hostv1connect.AcpHostServiceClient
		var vlt config.Vault
		if env.KernelURL != "" {
			sessions = service.SessionFilesDirs{
				Client: session_filesv1connect.NewSessionFilesServiceClient(env.CapabilityClient("session.files"), env.KernelURL),
			}
			gate = harnessv1connect.NewHarnessServiceClient(env.CapabilityClient("harness"), env.KernelURL)
			extSources = acp_hostv1connect.NewAcpHostServiceClient(env.CapabilityClient("acp-host"), env.KernelURL)
			vlt = config.NewRemoteVault(env.VaultClient(), nil)
		} else {
			localVlt, vErr := config.OpenAESVault(filepath.Join(env.DataDir, "agent-mcp", "vault"))
			if vErr != nil {
				return vErr
			}
			vlt = localVlt
		}
		svc, err := service.NewServiceWithVault(env.DataDir, sessions, gate, extSources, vlt)
		if err != nil {
			return err
		}
		scope.OnDispose(svc.Close)
		scope.Go("agent-mcp.janitor", svc.RunJanitor)
		opts := transport.DefaultHandlerOptions()
		path, h := agent_mcpv1connect.NewAgentMcpServiceHandler(svc, opts...)
		mux.Handle(path, h)
		cpath, ch := harnessv1connect.NewHarnessCapabilityServiceHandler(service.Capability{Service: svc}, opts...)
		mux.Handle(cpath, ch)
		// Process ownership (L72): the stdio MCP servers for the task manager, reached through
		// `resources.processes.agent-mcp`.
		opath, oh := resourcesv1connect.NewProcessOwnerServiceHandler(service.NewProcessOwner(svc), opts...)
		mux.Handle(opath, oh)
		return nil
	})
}

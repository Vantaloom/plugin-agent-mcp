package service

import (
	"context"
	"errors"
	"fmt"
	"sort"

	"connectrpc.com/connect"

	mcpv1 "vantaloom.dev/proto/gen/vantaloom/plugins/agent_mcp/v1"
	resourcesv1 "vantaloom.dev/proto/gen/vantaloom/resources/v1"
	"vantaloom.dev/proto/gen/vantaloom/resources/v1/resourcesv1connect"
)

// ProcessOwner is the `resources.processes.agent-mcp` provider (L72 task manager): every stdio MCP server process
// this plugin runs is one of Vantaloom's own process groups (a server serves Vantaloom's tool calls, not one agent's
// process tree). They are not ended from the task manager: the plugin starts them again on the next tool call.
type ProcessOwner struct {
	resourcesv1connect.UnimplementedProcessOwnerServiceHandler
	s *Service
}

func NewProcessOwner(s *Service) *ProcessOwner { return &ProcessOwner{s: s} }

func (o *ProcessOwner) ListOwnedProcesses(context.Context, *connect.Request[resourcesv1.ListOwnedProcessesRequest]) (*connect.Response[resourcesv1.ListOwnedProcessesResponse], error) {
	out := &resourcesv1.ListOwnedProcessesResponse{}
	o.s.rt.mu.Lock()
	instances := make([]*instance, 0, len(o.s.rt.instances))
	for _, inst := range o.s.rt.instances {
		instances = append(instances, inst)
	}
	o.s.rt.mu.Unlock()
	for _, inst := range instances {
		inst.mu.Lock()
		conn, _ := inst.conn.(*stdioConn)
		inst.mu.Unlock()
		if conn == nil || conn.mp == nil {
			continue
		}
		select {
		case <-conn.done():
			continue
		default:
		}
		members, err := conn.mp.MemberPIDs()
		if err != nil {
			out.Problems = append(out.Problems, fmt.Sprintf("MCP server %s: list its processes: %v", inst.key.name, err))
		}
		g := &resourcesv1.OwnedProcessGroup{
			Id:      mcpGroupID(inst.key),
			Kind:    resourcesv1.ProcessGroupKind_PROCESS_GROUP_KIND_MCP_SERVER,
			Label:   inst.key.name,
			RootPid: int32(conn.mp.PID()),
		}
		for _, pid := range members {
			g.MemberPids = append(g.MemberPids, int32(pid))
		}
		out.Groups = append(out.Groups, g)
	}
	sort.Slice(out.Groups, func(i, j int) bool { return out.Groups[i].GetId() < out.Groups[j].GetId() })
	return connect.NewResponse(out), nil
}

func mcpGroupID(k instanceKey) string {
	if k.scope == mcpv1.McpScope_MCP_SCOPE_SESSION && k.convID != "" {
		return "mcp:" + k.convID + "/" + k.name
	}
	return "mcp:" + k.name
}

func (o *ProcessOwner) EndOwnedProcessGroup(context.Context, *connect.Request[resourcesv1.EndOwnedProcessGroupRequest]) (*connect.Response[resourcesv1.EndOwnedProcessGroupResponse], error) {
	return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New("MCP servers are started again on the next tool call; they are not ended from here"))
}

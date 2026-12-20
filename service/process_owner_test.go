package service

import (
	"context"
	"testing"

	"connectrpc.com/connect"

	resourcesv1 "vantaloom.dev/proto/gen/vantaloom/resources/v1"
)

// L72: a running stdio MCP server is one of Vantaloom's own process groups (its pid, the server's name); it is not
// ended from the task manager.
func TestProcessOwnerListsRunningStdioServers(t *testing.T) {
	s, _ := newTestService(t)
	add(t, s, sysScope, "", fakeServer(t, "files", "read_file"))
	owner := NewProcessOwner(s)
	res, err := owner.ListOwnedProcesses(context.Background(), connect.NewRequest(&resourcesv1.ListOwnedProcessesRequest{}))
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Msg.GetGroups()) != 1 {
		t.Fatalf("groups: %+v", res.Msg.GetGroups())
	}
	g := res.Msg.GetGroups()[0]
	if g.GetKind() != resourcesv1.ProcessGroupKind_PROCESS_GROUP_KIND_MCP_SERVER || g.GetLabel() != "files" || g.GetRootPid() <= 0 ||
		g.GetConversationId() != "" || g.GetId() != "mcp:files" {
		t.Fatalf("group: %+v", g)
	}
	if _, err := owner.EndOwnedProcessGroup(context.Background(), connect.NewRequest(&resourcesv1.EndOwnedProcessGroupRequest{GroupId: g.GetId()})); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("end: %v", err)
	}
}

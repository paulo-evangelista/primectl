package catalog

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/paulo-evangelista/primectl/internal/daemon"
)

func rootSummary(sessionID, activeID, name string) daemon.SessionSummary {
	return daemon.SessionSummary{
		ID:              "row-" + sessionID,
		SessionID:       sessionID,
		ActiveSessionID: activeID,
		SessionName:     name,
		RuntimeKind:     "top-level",
		Activity:        "working",
		CWD:             "/work/" + sessionID,
	}
}

func TestCatalogBuildsNestedHierarchyByStableIDs(t *testing.T) {
	catalog := New()
	catalog.ApplySessions([]daemon.SessionSummary{rootSummary("root-session", "root-active", "duplicate")})
	catalog.ApplySnapshot(daemon.Snapshot{
		ActiveSessionID: "root-active",
		Summary:         rootSummary("root-session", "root-active", "duplicate"),
		Children: []daemon.ChildSnapshot{
			{ID: "child-a", Label: "duplicate", Status: daemon.ChildRunning, SessionDir: "/a"},
			{ID: "child-b", ParentID: "child-a", Label: "duplicate", Status: daemon.ChildQueued, SessionDir: "/b"},
		},
	})

	descendants := catalog.Descendants(SessionNodeID("root-session"))
	if len(descendants) != 2 {
		t.Fatalf("got %d descendants: %#v", len(descendants), descendants)
	}
	if descendants[0].ID != ChildNodeID("child-a") || descendants[0].Depth != 1 {
		t.Fatalf("unexpected first child: %#v", descendants[0])
	}
	if descendants[1].ID != ChildNodeID("child-b") || descendants[1].ParentID != ChildNodeID("child-a") || descendants[1].Depth != 2 {
		t.Fatalf("unexpected nested child: %#v", descendants[1])
	}
	if descendants[0].Label != descendants[1].Label {
		t.Fatal("duplicate names should not be rewritten to establish identity")
	}
}

func TestCatalogPreservesSpawnOrderAcrossQueuedRunningAndRapidCompletion(t *testing.T) {
	catalog := New()
	catalog.ApplySessions([]daemon.SessionSummary{rootSummary("root", "root-active", "root")})
	catalog.ApplyChildUpdate("root-active", daemon.ChildSnapshot{
		ID: "queued", Label: "queued", Status: daemon.ChildQueued, SessionDir: "/tmp",
	})
	queued, _ := catalog.Get(ChildNodeID("queued"))

	catalog.ApplyChildUpdate("root-active", daemon.ChildSnapshot{
		ID: "queued", Label: "queued", Status: daemon.ChildRunning, ActiveSessionID: "child-active", SessionDir: "/tmp",
	})
	running, _ := catalog.Get(ChildNodeID("queued"))
	if running.Status != StatusRunning || running.ActiveSessionID != "child-active" || running.SpawnOrder != queued.SpawnOrder {
		t.Fatalf("queued publication was not updated in place: before=%#v after=%#v", queued, running)
	}

	catalog.ApplyChildUpdate("root-active", daemon.ChildSnapshot{
		ID: "fast", Label: "fast", Status: daemon.ChildDone, SessionDir: "/tmp",
	})
	fast, found := catalog.Get(ChildNodeID("fast"))
	if !found || fast.Status != StatusDone || fast.ActiveSessionID != "" {
		t.Fatalf("rapid completion without direct attachment was lost: %#v", fast)
	}
}

func TestDirectChildSnapshotDoesNotOverwriteRootMetadata(t *testing.T) {
	catalog := New()
	root := rootSummary("root-session", "root-active", "root-name")
	catalog.ApplySessions([]daemon.SessionSummary{root})
	catalog.ApplySnapshot(daemon.Snapshot{
		ActiveSessionID: "root-active",
		Summary:         root,
		Children: []daemon.ChildSnapshot{{
			ID: "child", ActiveSessionID: "child-active", Label: "task label", Status: daemon.ChildRunning, SessionDir: "/child",
		}},
	})
	catalog.ApplySnapshot(daemon.Snapshot{
		ActiveSessionID: "child-active",
		Summary: daemon.SessionSummary{
			ID: "child-row", SessionID: "child-session", ActiveSessionID: "child-active",
			SessionName: "child-session-name", RuntimeKind: "subagent", RLMDepth: 1,
			RLMChildID: "child", ParentSessionID: "root-session", Activity: "working", CWD: "/child",
		},
	})

	rootNode, _ := catalog.Get(SessionNodeID("root-session"))
	childNode, _ := catalog.Get(ChildNodeID("child"))
	if rootNode.SessionID != "root-session" || rootNode.Name != "root-name" {
		t.Fatalf("child snapshot overwrote root: %#v", rootNode)
	}
	if childNode.SessionID != "child-session" || childNode.Label != "task label" || childNode.RootID != rootNode.ID {
		t.Fatalf("child snapshot did not merge by stable child id: %#v", childNode)
	}
}

func TestCatalogAddsNewRootsAndMarksMissingRootDisconnected(t *testing.T) {
	catalog := New()
	catalog.ApplySessions([]daemon.SessionSummary{rootSummary("one", "active-one", "one")})
	catalog.ApplySessions([]daemon.SessionSummary{rootSummary("two", "active-two", "two")})

	roots := catalog.Roots()
	if len(roots) != 2 || roots[0].ID != SessionNodeID("one") || roots[1].ID != SessionNodeID("two") {
		t.Fatalf("root ordering changed: %#v", roots)
	}
	if roots[0].Status != StatusDisconnected || roots[1].Status != StatusRunning {
		t.Fatalf("unexpected root states: %#v", roots)
	}
}

func TestCatalogRootGlobalStatusAndTextFiltering(t *testing.T) {
	catalog := New()
	catalog.ApplySessions([]daemon.SessionSummary{
		rootSummary("one", "active-one", "alpha"),
		rootSummary("two", "active-two", "beta"),
	})
	catalog.ApplyChildUpdate("active-one", daemon.ChildSnapshot{ID: "a", Label: "needle", Status: daemon.ChildRunning, SessionDir: "/a"})
	catalog.ApplyChildUpdate("active-two", daemon.ChildSnapshot{ID: "b", Label: "needle", Status: daemon.ChildError, SessionDir: "/b"})

	rootOnly := catalog.Select(Scope{
		RootID:   SessionNodeID("one"),
		Statuses: map[Status]bool{StatusRunning: true},
		Query:    "needle",
	}, false)
	if len(rootOnly) != 1 || rootOnly[0].ID != ChildNodeID("a") {
		t.Fatalf("unexpected root filter: %#v", rootOnly)
	}

	globalFailures := catalog.Select(Scope{Statuses: map[Status]bool{StatusError: true}}, false)
	if len(globalFailures) != 1 || globalFailures[0].ID != ChildNodeID("b") {
		t.Fatalf("unexpected global filter: %#v", globalFailures)
	}
}

func TestCatalogKeepsStableOrderingForOneHundredChildren(t *testing.T) {
	catalog := New()
	root := rootSummary("root", "active", "root")
	catalog.ApplySessions([]daemon.SessionSummary{root})
	children := make([]daemon.ChildSnapshot, 100)
	for index := range children {
		children[index] = daemon.ChildSnapshot{
			ID: fmt.Sprintf("child-%03d", index), Label: fmt.Sprintf("task %03d", index),
			Status: daemon.ChildRunning, SessionDir: "/tmp",
		}
	}
	catalog.ApplySnapshot(daemon.Snapshot{ActiveSessionID: "active", Summary: root, Children: children})
	before := catalog.Descendants(SessionNodeID("root"))
	if len(before) != 100 {
		t.Fatalf("children = %d", len(before))
	}
	for left, right := 0, len(children)-1; left < right; left, right = left+1, right-1 {
		children[left], children[right] = children[right], children[left]
	}
	catalog.ApplySnapshot(daemon.Snapshot{ActiveSessionID: "active", Summary: root, Children: children})
	after := catalog.Descendants(SessionNodeID("root"))
	for index := range before {
		if before[index].ID != after[index].ID || before[index].SpawnOrder != after[index].SpawnOrder {
			t.Fatalf("ordering changed at %d: before=%#v after=%#v", index, before[index], after[index])
		}
	}
}

func TestMarkDisconnectedRetainsTerminalOutcomes(t *testing.T) {
	catalog := New()
	catalog.ApplySessions([]daemon.SessionSummary{rootSummary("root", "active", "root")})
	catalog.ApplyChildUpdate("active", daemon.ChildSnapshot{ID: "running", Status: daemon.ChildRunning, SessionDir: "/a"})
	catalog.ApplyChildUpdate("active", daemon.ChildSnapshot{ID: "failed", Status: daemon.ChildError, SessionDir: "/b"})
	catalog.MarkDisconnected()

	running, _ := catalog.Get(ChildNodeID("running"))
	failed, _ := catalog.Get(ChildNodeID("failed"))
	if running.Status != StatusDisconnected || failed.Status != StatusError {
		t.Fatalf("unexpected disconnected states: running=%s failed=%s", running.Status, failed.Status)
	}
}

func TestTranscriptSanitizesAndCollapsesContent(t *testing.T) {
	message := json.RawMessage(`{
		"role":"assistant",
		"content":[
			{"type":"thinking","thinking":"secret"},
			{"type":"thinking","thinking":"more secret"},
			{"type":"text","text":"hello \u001b[31mred\u001b[0m"},
			{"type":"toolCall","name":"bash","arguments":{"command":"do not retain"}},
			{"type":"image","mimeType":"image/png","data":"payload"},
			{"type":"audio"}
		]
	}`)
	tool := json.RawMessage(`{"role":"toolResult","toolName":"bash","isError":false,"content":[{"type":"text","text":"verbose secret output"}]}`)
	var transcript Transcript
	transcript.AppendMessages([]json.RawMessage{message, tool})
	text := transcript.Text()

	for _, expected := range []string{
		"[reasoning collapsed]",
		"hello red",
		"[tool: bash]",
		"[image: image/png]",
		"[unsupported content: audio]",
		"[tool result: bash, collapsed]",
	} {
		if !strings.Contains(text, expected) {
			t.Errorf("transcript missing %q:\n%s", expected, text)
		}
	}
	for _, forbidden := range []string{"secret", "do not retain", "verbose secret output", "\x1b"} {
		if strings.Contains(text, forbidden) {
			t.Errorf("transcript retained %q:\n%s", forbidden, text)
		}
	}
	if strings.Count(text, "[reasoning collapsed]") != 1 {
		t.Fatalf("adjacent reasoning blocks should collapse once:\n%s", text)
	}
}

func TestTranscriptEnforcesLineAndByteCaps(t *testing.T) {
	var transcript Transcript
	for index := 0; index < MaxTranscriptLines+25; index++ {
		transcript.Append("line")
	}
	if transcript.Len() != MaxTranscriptLines {
		t.Fatalf("line cap: got %d", transcript.Len())
	}
	transcript.Append(strings.Repeat("é", MaxTranscriptBytes))
	if transcript.Bytes() > MaxTranscriptBytes || transcript.Len() != 1 {
		t.Fatalf("byte cap not enforced: lines=%d bytes=%d", transcript.Len(), transcript.Bytes())
	}
	if !json.Valid([]byte(`"` + transcript.Text() + `"`)) {
		t.Fatal("byte truncation split a UTF-8 rune")
	}

	var streamed Transcript
	for index := 0; index < MaxTranscriptLines+25; index++ {
		streamed.AppendDelta("line\n")
	}
	streamed.AppendDelta(strings.Repeat("é", MaxTranscriptBytes))
	if streamed.Bytes() > MaxTranscriptBytes || streamed.Len() > MaxTranscriptLines {
		t.Fatalf("streamed byte/line caps not enforced: lines=%d bytes=%d", streamed.Len(), streamed.Bytes())
	}
	if !utf8.ValidString(streamed.Text()) {
		t.Fatal("streamed byte truncation split a UTF-8 rune")
	}
}

func TestSanitizeRemovesOSCAndTerminalOverwriteControls(t *testing.T) {
	got := Sanitize("safe\x1b]8;;https://evil.example\x07link\x1b]8;;\x1b\\\rnext\x00")
	if got != "safelink\nnext" {
		t.Fatalf("sanitize = %q", got)
	}
}

func TestSnapshotRetainsOnlyDirectChildTranscript(t *testing.T) {
	catalog := New()
	root := rootSummary("root", "root-active", "root")
	catalog.ApplySessions([]daemon.SessionSummary{root})
	catalog.ApplySnapshot(daemon.Snapshot{
		ActiveSessionID: "root-active", Summary: root,
		Messages: []json.RawMessage{json.RawMessage(`{"role":"assistant","content":[{"type":"text","text":"root secret"}]}`)},
		Children: []daemon.ChildSnapshot{{ID: "child", ActiveSessionID: "child-active", Status: daemon.ChildRunning}},
	})
	if got := catalog.Transcript(SessionNodeID("root")); len(got) != 0 {
		t.Fatalf("root watcher transcript retained: %#v", got)
	}
	child := daemon.SessionSummary{ID: "child-active", SessionID: "child-session", ActiveSessionID: "child-active", RuntimeKind: "subagent", RLMChildID: "child"}
	catalog.ApplySnapshot(daemon.Snapshot{ActiveSessionID: "child-active", Summary: child, Messages: []json.RawMessage{json.RawMessage(`{"role":"assistant","content":[{"type":"text","text":"visible child"}]}`)}})
	if got := strings.Join(catalog.Transcript(ChildNodeID("child")), "\n"); got != "visible child" {
		t.Fatalf("child transcript = %q", got)
	}
}

func TestLivePrimeAssistantAndToolEventsUpdateChildTranscript(t *testing.T) {
	catalog := New()
	root := rootSummary("root", "root-active", "root")
	catalog.ApplySessions([]daemon.SessionSummary{root})
	catalog.ApplySnapshot(daemon.Snapshot{ActiveSessionID: "root-active", Summary: root, Children: []daemon.ChildSnapshot{{ID: "child", ActiveSessionID: "child-active", Status: daemon.ChildRunning}}})
	// These are Prime 0.7.2 session-event payloads: message_update text deltas,
	// a completed tool call, and the daemon's compact tool execution events.
	for _, raw := range []string{
		`{"type":"message_update","message":{"role":"assistant","content":[{"type":"text","text":"hello"}]},"assistantMessageEvent":{"type":"text_delta","delta":"hello "}}`,
		`{"type":"message_update","message":{"role":"assistant","content":[{"type":"thinking","thinking":"do not show"}]},"assistantMessageEvent":{"type":"thinking_delta","delta":"secret"}}`,
		`{"type":"message_update","message":{"role":"assistant","content":[]},"assistantMessageEvent":{"type":"toolcall_end","toolCall":{"name":"bash"}}}`,
		`{"type":"tool_execution_start","toolName":"bash","args":{"command":"private"}}`,
		`{"type":"tool_execution_end","toolName":"bash","isError":false,"result":"verbose private output"}`,
	} {
		catalog.ApplyLiveSessionEvent("child-active", json.RawMessage(raw))
	}
	// message_end has a full message but must not duplicate already streamed text.
	catalog.ApplyLiveSessionEvent("child-active", json.RawMessage(`{"type":"message_end","message":{"role":"assistant","content":[{"type":"text","text":"hello world"}]}}`))
	got := strings.Join(catalog.Transcript(ChildNodeID("child")), "\n")
	for _, want := range []string{"hello ", "[tool: bash]", "[tool result: bash, collapsed]"} {
		if !strings.Contains(got, want) {
			t.Fatalf("missing %q in %q", want, got)
		}
	}
	for _, forbidden := range []string{"secret", "private", "hello world"} {
		if strings.Contains(got, forbidden) {
			t.Fatalf("retained forbidden/duplicate %q in %q", forbidden, got)
		}
	}
}

func TestLivePrimeTextDeltasAggregateAcrossChunksAndNewlines(t *testing.T) {
	catalog := New()
	root := rootSummary("root", "root-active", "root")
	catalog.ApplySessions([]daemon.SessionSummary{root})
	catalog.ApplySnapshot(daemon.Snapshot{ActiveSessionID: "root-active", Summary: root, Children: []daemon.ChildSnapshot{{ID: "child", ActiveSessionID: "child-active", Status: daemon.ChildRunning}}})

	// Captured Prime 0.7.2 message_update shape. Transport chunk boundaries
	// are arbitrary and must not become terminal transcript line boundaries.
	for _, raw := range []string{
		`{"type":"message_update","message":{"role":"assistant","content":[]},"assistantMessageEvent":{"type":"text_delta","delta":"LIVE"}}`,
		`{"type":"message_update","message":{"role":"assistant","content":[]},"assistantMessageEvent":{"type":"text_delta","delta":"-TRANS"}}`,
		`{"type":"message_update","message":{"role":"assistant","content":[]},"assistantMessageEvent":{"type":"text_delta","delta":"CRIPT"}}`,
		`{"type":"message_update","message":{"role":"assistant","content":[]},"assistantMessageEvent":{"type":"text_delta","delta":"-OK\nnext \u001b[31mline"}}`,
		`{"type":"message_update","message":{"role":"assistant","content":[]},"assistantMessageEvent":{"type":"text_delta","delta":" continued"}}`,
	} {
		catalog.ApplyLiveSessionEvent("child-active", json.RawMessage(raw))
	}

	got := catalog.Transcript(ChildNodeID("child"))
	if want := []string{"LIVE-TRANSCRIPT-OK", "next line continued"}; !sameStrings(got, want) {
		t.Fatalf("aggregated transcript = %#v, want %#v", got, want)
	}
}

func TestSnapshotAndReplayToolEventsDeduplicateByToolCallID(t *testing.T) {
	catalog := New()
	root := rootSummary("root", "root-active", "root")
	catalog.ApplySessions([]daemon.SessionSummary{root})
	catalog.ApplySnapshot(daemon.Snapshot{ActiveSessionID: "root-active", Summary: root, Children: []daemon.ChildSnapshot{{ID: "child", ActiveSessionID: "child-active", Status: daemon.ChildRunning}}})
	child := daemon.SessionSummary{ID: "child-active", SessionID: "child-session", ActiveSessionID: "child-active", RuntimeKind: "subagent", RLMChildID: "child"}
	messages := []json.RawMessage{
		json.RawMessage(`{"role":"assistant","content":[{"type":"toolCall","id":"call-ipython-1","name":"ipython"}]}`),
		json.RawMessage(`{"role":"toolResult","toolCallId":"call-ipython-1","toolName":"ipython","isError":false}`),
	}
	// A snapshot can be replayed after reconnect before the daemon replays its
	// tool lifecycle events. All describe the same stable Prime toolCallId.
	catalog.ApplySnapshot(daemon.Snapshot{ActiveSessionID: "child-active", Summary: child, Messages: messages})
	catalog.ApplySnapshot(daemon.Snapshot{ActiveSessionID: "child-active", Summary: child, Messages: messages})
	for _, raw := range []string{
		`{"type":"message_update","message":{"role":"assistant","content":[]},"assistantMessageEvent":{"type":"toolcall_end","toolCall":{"id":"call-ipython-1","name":"ipython"}}}`,
		`{"type":"tool_execution_start","toolCallId":"call-ipython-1","toolName":"ipython"}`,
		`{"type":"tool_execution_end","toolCallId":"call-ipython-1","toolName":"ipython","isError":false}`,
		// Same tool name, but a different call must remain visible.
		`{"type":"tool_execution_start","toolCallId":"call-ipython-2","toolName":"ipython"}`,
		`{"type":"tool_execution_end","toolCallId":"call-ipython-2","toolName":"ipython","isError":false}`,
	} {
		catalog.ApplyLiveSessionEvent("child-active", json.RawMessage(raw))
	}

	got := strings.Join(catalog.Transcript(ChildNodeID("child")), "\n")
	if count := strings.Count(got, "[tool: ipython]"); count != 2 {
		t.Fatalf("tool calls = %d, transcript:\n%s", count, got)
	}
	if count := strings.Count(got, "[tool result: ipython, collapsed]"); count != 2 {
		t.Fatalf("tool results = %d, transcript:\n%s", count, got)
	}
}

func sameStrings(left, right []string) bool {
	if len(left) != len(right) {
		return false
	}
	for index := range left {
		if left[index] != right[index] {
			return false
		}
	}
	return true
}

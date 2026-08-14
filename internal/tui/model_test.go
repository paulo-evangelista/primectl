package tui

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/paulo-evangelista/primectl/internal/app"
	"github.com/paulo-evangelista/primectl/internal/catalog"
	"github.com/paulo-evangelista/primectl/internal/daemon"
)

func testModel(t *testing.T, children ...daemon.ChildSnapshot) Model {
	t.Helper()
	c := catalog.New()
	root := daemon.SessionSummary{ID: "root-active", SessionID: "root", ActiveSessionID: "root-active", SessionName: "root", RuntimeKind: "interactive", RLMDepth: 0, Activity: "working"}
	c.ApplySessions([]daemon.SessionSummary{root})
	c.ApplySnapshot(daemon.Snapshot{ActiveSessionID: "root-active", Summary: root, Children: children})
	m := New(&app.Runtime{Catalog: c})
	m.width, m.height = 80, 22
	m.StartMonitor(catalog.SessionNodeID("root"))
	m.now = time.Date(2026, 8, 14, 12, 0, 0, 0, time.UTC)
	return m
}

func TestSuccessCountdownAndRetainedFailures(t *testing.T) {
	m := testModel(t, daemon.ChildSnapshot{ID: "done", Label: "finished", Status: daemon.ChildDone}, daemon.ChildSnapshot{ID: "failed", Label: "failed", Status: daemon.ChildError, Error: "boom"})
	m.observeFinished(m.now)
	if got := m.monitorView(); !strings.Contains(got, "agent finished, closing in 15s…") || !strings.Contains(got, "[error]") {
		t.Fatalf("initial monitor missing countdown/failure:\n%s", got)
	}
	m.now = m.now.Add(15 * time.Second)
	m.pruneFinished(m.now)
	if got := m.monitorView(); strings.Contains(got, "finished") || !strings.Contains(got, "failed") {
		t.Fatalf("success should disappear while failure remains:\n%s", got)
	}
}

func TestGridPaginationFocusAndTinyTerminal(t *testing.T) {
	children := make([]daemon.ChildSnapshot, 9)
	for i := range children {
		children[i] = daemon.ChildSnapshot{ID: string(rune('a' + i)), Label: "worker", Status: daemon.ChildRunning}
	}
	m := testModel(t, children...)
	if got := m.pageCount(len(m.panes())); got != 3 {
		t.Fatalf("pages = %d, want 3", got)
	}
	panes := m.panes()
	m.focusID = panes[8].ID
	m.dismissed[panes[8].ID] = true
	m.focusAfterRemoval(panes, 8)
	if got := m.focusIndex(m.panes()); got != 7 {
		t.Fatalf("focus = %d, want 7", got)
	}
	m.width, m.height = 39, 9
	want, err := os.ReadFile("testdata/tiny_terminal.golden")
	if err != nil {
		t.Fatal(err)
	}
	golden := strings.TrimSuffix(string(want), "\n")
	if got := m.View().Content; got != golden {
		t.Fatalf("tiny terminal golden mismatch:\nwant %q\ngot  %q", golden, got)
	}
}

func TestUnicodeAndANSIAreSafeInRoster(t *testing.T) {
	m := testModel(t, daemon.ChildSnapshot{ID: "one", Label: "界\x1b[31mred", Recap: "👍🏽 build", Status: daemon.ChildRunning})
	m.screen = rosterScreen
	m.width, m.height = 40, 12
	got := m.rosterView()
	if strings.Contains(catalog.Sanitize(got), "\x1b[") || !strings.Contains(got, "界red") {
		t.Fatalf("unsafe roster output: %q", got)
	}
}

func TestStableOrderUsesRootDepthAndSpawn(t *testing.T) {
	nodes := []catalog.Node{{ID: "three", RootID: "b", Depth: 1, SpawnOrder: 1}, {ID: "two", RootID: "a", Depth: 2, SpawnOrder: 1}, {ID: "one", RootID: "a", Depth: 1, SpawnOrder: 2}}
	got := StableOrder(nodes)
	if got[0].ID != "one" || got[1].ID != "two" || got[2].ID != "three" {
		t.Fatalf("unstable order: %#v", got)
	}
}

func TestMonitorGridComposesPaneRowsAndKeepsFocusVisible(t *testing.T) {
	children := make([]daemon.ChildSnapshot, 9)
	for i := range children {
		children[i] = daemon.ChildSnapshot{ID: string(rune('a' + i)), Label: "worker", Status: daemon.ChildRunning}
	}
	m := testModel(t, children...)
	view := catalog.Sanitize(m.monitorView())
	first := strings.Split(view, "\n")[1]
	if strings.Count(first, "╭") != 2 {
		t.Fatalf("want two horizontally joined panes, got %q", first)
	}
	for range 4 {
		next, _ := m.monitorKey("tab")
		m = next.(Model)
	}
	if m.page != 1 || m.focusIndex(m.panes()) != 4 {
		t.Fatalf("tab did not keep focus/page visible: page=%d focus=%d", m.page, m.focusIndex(m.panes()))
	}
	next, _ := m.monitorKey("]")
	m = next.(Model)
	if m.page != 2 || m.focusIndex(m.panes()) != 8 {
		t.Fatalf("next page focus: page=%d focus=%d", m.page, m.focusIndex(m.panes()))
	}
	next, _ = m.monitorKey("[")
	m = next.(Model)
	if m.page != 1 || m.focusIndex(m.panes()) != 4 {
		t.Fatalf("previous page focus: page=%d focus=%d", m.page, m.focusIndex(m.panes()))
	}
	m.width = 120
	resized := catalog.Sanitize(m.monitorView())
	if got := strings.Count(strings.Split(resized, "\n")[1], "╭"); got != 3 {
		t.Fatalf("resize should produce three columns, got %d:\n%s", got, resized)
	}
}

func TestDismissalMigratesFocusAndTranscriptStartsAtRecentTail(t *testing.T) {
	m := testModel(t,
		daemon.ChildSnapshot{ID: "failed", ActiveSessionID: "failed-active", Label: "failed", Status: daemon.ChildError},
		daemon.ChildSnapshot{ID: "running", ActiveSessionID: "running-active", Label: "running", Status: daemon.ChildRunning},
	)
	// Attach a direct child transcript: watcher/root messages remain discarded.
	child := daemon.SessionSummary{ID: "running-active", SessionID: "running-session", ActiveSessionID: "running-active", RuntimeKind: "subagent", RLMChildID: "running", Activity: "working"}
	blocks := make([]map[string]string, 7)
	for i := range blocks {
		blocks[i] = map[string]string{"type": "text", "text": fmt.Sprintf("line-%d", i+1)}
	}
	raw, _ := json.Marshal(map[string]any{"role": "assistant", "content": blocks})
	m.runtime.Catalog.ApplySnapshot(daemon.Snapshot{ActiveSessionID: "running-active", Summary: child, Messages: []json.RawMessage{raw}})
	m.height = 11
	panes := m.panes()
	m.focusID = panes[0].ID
	next, _ := m.monitorKey("x")
	m = next.(Model)
	if got := m.focusIndex(m.panes()); got != 0 || m.panes()[got].ID != catalog.ChildNodeID("running") {
		t.Fatalf("dismissal focus migration failed: %#v", m.panes())
	}
	view := catalog.Sanitize(m.monitorView())
	if strings.Contains(view, "line-1") || !strings.Contains(view, "line-7") {
		t.Fatalf("expected recent transcript tail:\n%s", view)
	}
	for range 2 {
		next, _ = m.monitorKey("up")
		m = next.(Model)
	}
	view = catalog.Sanitize(m.monitorView())
	if !strings.Contains(view, "line-1") || strings.Contains(view, "line-7") {
		t.Fatalf("scroll did not reveal older transcript:\n%s", view)
	}
}

func TestQueuedHandoffErrorPersistsOnModel(t *testing.T) {
	m := testModel(t, daemon.ChildSnapshot{ID: "queued", Label: "queued", Status: daemon.ChildQueued})
	m.screen = rosterScreen
	m.selected = 1
	next, _ := m.keypress("enter")
	m = next.(Model)
	if !strings.Contains(m.lastErr, "queued") {
		t.Fatalf("queued handoff error was lost: %q", m.lastErr)
	}
}

func TestHandoffCompletionRestoresPreviousMonitorScope(t *testing.T) {
	m := testModel(t, daemon.ChildSnapshot{ID: "worker", Label: "worker", Status: daemon.ChildRunning})
	scope := m.monitorScope
	next, _ := m.Update(handoffDone{err: errors.New("fake prime exit 7")})
	m = next.(Model)
	if !m.Monitoring() || m.monitorScope != scope || !strings.Contains(m.lastErr, "reconnect after Prime UI") {
		t.Fatalf("handoff did not retain monitor scope: monitor=%v scope=%q err=%q", m.Monitoring(), m.monitorScope, m.lastErr)
	}
}

package app

import (
	"context"
	"errors"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/paulo-evangelista/primectl/internal/catalog"
	"github.com/paulo-evangelista/primectl/internal/daemon"
	"github.com/paulo-evangelista/primectl/internal/prime"
)

func TestRealUIHandoffForwardsExplicitSocket(t *testing.T) {
	r := &Runtime{Endpoint: prime.Endpoint{PrimeBin: "/tmp/fake-prime", Socket: "/tmp/selected.sock"}, options: Options{Socket: "/tmp/selected.sock"}}
	if got, want := r.AttachArgs("active-42"), []string{"attach", "active-42", "--daemon-socket", "/tmp/selected.sock"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("args = %#v, want %#v", got, want)
	}
	cmd := r.HandoffCommand("active-42", nil)
	if cmd.Path != "/tmp/fake-prime" || !reflect.DeepEqual(cmd.Args, append([]string{"/tmp/fake-prime"}, r.AttachArgs("active-42")...)) {
		t.Fatalf("handoff command = path %q args %#v", cmd.Path, cmd.Args)
	}
}

func TestRepeatedCatalogAndSnapshotsAttachEachIntentOnce(t *testing.T) {
	c := catalog.New()
	root := daemon.SessionSummary{ID: "root-active", SessionID: "root", ActiveSessionID: "root-active", RuntimeKind: "interactive", RLMDepth: 0, Activity: "working"}
	var calls atomic.Int32
	r := &Runtime{Catalog: c, watchAll: true, attached: map[string]bool{}, attachErr: map[string]error{}, updates: make(chan daemon.Update, 32), attachFn: func(context.Context, string) error { calls.Add(1); return nil }}
	snapshot := daemon.Snapshot{ActiveSessionID: "root-active", Summary: root, Children: []daemon.ChildSnapshot{{ID: "child", ActiveSessionID: "child-active", Status: daemon.ChildRunning}}}
	for range 50 {
		r.apply(daemon.Update{Kind: daemon.UpdateCatalog, Catalog: []daemon.SessionSummary{root}})
		r.apply(daemon.Update{Kind: daemon.UpdateSnapshot, Snapshot: &snapshot})
	}
	deadline := time.Now().Add(time.Second)
	for calls.Load() != 2 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("attach calls=%d, want root and child once despite repeated updates", got)
	}
}

func TestAttachFailureIsSurfacedWithoutDisconnectingCatalog(t *testing.T) {
	c := catalog.New()
	root := daemon.SessionSummary{ID: "root-active", SessionID: "root", ActiveSessionID: "root-active", RuntimeKind: "interactive", RLMDepth: 0, Activity: "working"}
	c.ApplySessions([]daemon.SessionSummary{root})
	r := &Runtime{Catalog: c, attached: map[string]bool{}, attachErr: map[string]error{}, updates: make(chan daemon.Update, 1), attachFn: func(context.Context, string) error { return errors.New("telemetry-disabled mismatch") }}
	r.Attach("root-active")
	select {
	case update := <-r.Updates():
		if update.Kind != daemon.UpdateAttachmentError || update.ActiveSessionID != "root-active" {
			t.Fatalf("update=%#v", update)
		}
	case <-time.After(time.Second):
		t.Fatal("missing attachment error update")
	}
	if err := r.AttachmentError("root-active"); err == nil || err.Error() != "telemetry-disabled mismatch" {
		t.Fatalf("attachment error=%v", err)
	}
	node, _ := c.Get(catalog.SessionNodeID("root"))
	if node.Status != catalog.StatusRunning {
		t.Fatalf("scoped attach failure disconnected node: %s", node.Status)
	}
}

func TestDuplicateDaemonUpdatesDoNotInvalidateTheView(t *testing.T) {
	c := catalog.New()
	r := &Runtime{Catalog: c, updates: make(chan daemon.Update, 1), uiInterval: 5 * time.Millisecond}
	root := daemon.SessionSummary{ID: "root-active", SessionID: "root", ActiveSessionID: "root-active", RuntimeKind: "interactive", RLMDepth: 0, Activity: "working"}
	r.process(daemon.Update{Kind: daemon.UpdateCatalog, Catalog: []daemon.SessionSummary{root}})
	time.Sleep(20 * time.Millisecond)
	<-r.Updates()
	for range 10000 {
		r.process(daemon.Update{Kind: daemon.UpdateCatalog, Catalog: []daemon.SessionSummary{root}})
	}
	time.Sleep(20 * time.Millisecond)
	select {
	case update := <-r.Updates():
		t.Fatalf("duplicate update reached UI: %#v", update)
	default:
	}
	inbound, frames := r.UIUpdateStats()
	if inbound != 1 || frames != 1 {
		t.Fatalf("unbounded UI invalidations: inbound=%d frames=%d", inbound, frames)
	}
}

func TestPublishCoalescesLiveChangesToFrameRate(t *testing.T) {
	r := &Runtime{updates: make(chan daemon.Update, 1), uiInterval: 5 * time.Millisecond}
	for range 10000 {
		r.publish(daemon.Update{Kind: daemon.UpdateEvent})
	}
	time.Sleep(20 * time.Millisecond)
	if _, frames := r.UIUpdateStats(); frames != 1 {
		t.Fatalf("frames=%d, want 1 for burst", frames)
	}
}

func TestRootWatchScopeExcludesUnrelatedRoots(t *testing.T) {
	c := catalog.New()
	r1 := daemon.SessionSummary{ID: "r1a", SessionID: "r1", ActiveSessionID: "r1a", RuntimeKind: "interactive", RLMDepth: 0, Activity: "working"}
	r2 := daemon.SessionSummary{ID: "r2a", SessionID: "r2", ActiveSessionID: "r2a", RuntimeKind: "interactive", RLMDepth: 0, Activity: "working"}
	c.ApplySessions([]daemon.SessionSummary{r1, r2})
	c.ApplySnapshot(daemon.Snapshot{ActiveSessionID: "r1a", Summary: r1, Children: []daemon.ChildSnapshot{{ID: "c1", ActiveSessionID: "c1a", Status: daemon.ChildRunning}}})
	c.ApplySnapshot(daemon.Snapshot{ActiveSessionID: "r2a", Summary: r2, Children: []daemon.ChildSnapshot{{ID: "c2", ActiveSessionID: "c2a", Status: daemon.ChildRunning}}})
	r := &Runtime{Catalog: c, attached: map[string]bool{}}
	r.SetWatchScope(catalog.SessionNodeID("r1"))
	if got, want := r.watchTargets(), []string{"r1a", "c1a"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("root targets=%#v want=%#v", got, want)
	}
	r.SetWatchAll()
	if got := r.watchTargets(); !reflect.DeepEqual(got, []string{"r1a", "r2a", "c1a", "c2a"}) {
		t.Fatalf("global targets=%#v", got)
	}
}

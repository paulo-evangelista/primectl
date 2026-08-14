// Package app wires the read-only daemon adapter to the terminal surfaces.
package app

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"sync"
	"time"

	"github.com/paulo-evangelista/primectl/internal/catalog"
	"github.com/paulo-evangelista/primectl/internal/daemon"
	"github.com/paulo-evangelista/primectl/internal/prime"
)

// Options are the global CLI options. They intentionally only influence
// discovery and read-only daemon attachment.
type Options struct {
	PrimeBin string
	Socket   string
	DebugLog io.Writer
	// WatchAll controls initial watcher scope. Root-scoped attach-all starts
	// with this false, lists once, then narrows before attaching anything.
	WatchAll bool
}

// Runtime owns one daemon connection. All writes to Prime are restricted by
// daemon.Client to list, attach, and detach.
type Runtime struct {
	Endpoint prime.Endpoint
	Catalog  *catalog.Catalog

	options    Options
	mu         sync.Mutex
	client     *daemon.Client
	cancel     context.CancelFunc
	updates    chan daemon.Update
	watchAll   bool
	watchRoot  catalog.NodeID
	attached   map[string]bool
	attachErr  map[string]error
	uiPending  bool
	uiLatest   daemon.Update
	uiInterval time.Duration
	uiInbound  uint64
	uiFrames   uint64
	// attachFn is a narrow test seam. Production always uses client.Attach.
	attachFn func(context.Context, string) error
}

func Open(ctx context.Context, options Options) (*Runtime, error) {
	endpoint, err := prime.Resolve(ctx, prime.Options{PrimeBin: options.PrimeBin, Socket: options.Socket})
	if err != nil {
		return nil, err
	}
	r := &Runtime{Endpoint: endpoint, Catalog: catalog.New(), options: options, updates: make(chan daemon.Update, 1), watchAll: options.WatchAll, attached: make(map[string]bool), attachErr: make(map[string]error), uiInterval: time.Second / 30}
	if err := r.Start(ctx); err != nil {
		return nil, err
	}
	return r, nil
}

func (r *Runtime) Updates() <-chan daemon.Update { return r.updates }

// SetWatchScope limits attachments to one root. It is safe to call after the
// initial list, before any root watcher has been attached.
func (r *Runtime) SetWatchScope(root catalog.NodeID) { r.setWatchScope(false, root) }

// SetWatchAll maintains watcher attachments for every resident root.
func (r *Runtime) SetWatchAll() { r.setWatchScope(true, "") }

func (r *Runtime) setWatchScope(all bool, root catalog.NodeID) {
	r.mu.Lock()
	changed := r.watchAll != all || r.watchRoot != root
	r.watchAll, r.watchRoot = all, root
	client := r.client
	if changed {
		r.attached = make(map[string]bool)
		r.attachErr = make(map[string]error)
	}
	r.mu.Unlock()
	if changed && client != nil {
		// A scope change must release unrelated watcher attachments before the
		// new scope is attached. The daemon reconnect path then restores only
		// this new attachment set.
		go func() { client.DetachAll(context.Background()); r.syncWatchers() }()
		return
	}
	r.syncWatchers()
}

// Start creates a fresh client. It is also used after returning from the real
// Prime UI because Client.Close deliberately makes a client non-reusable.
func (r *Runtime) Start(ctx context.Context) error {
	r.mu.Lock()
	if r.client != nil {
		r.mu.Unlock()
		return nil
	}
	client, err := daemon.NewClient(daemon.Options{SocketPath: r.Endpoint.Socket})
	if err != nil {
		r.mu.Unlock()
		return err
	}
	if err := client.Connect(ctx); err != nil {
		_ = client.Close()
		r.mu.Unlock()
		return err
	}
	runCtx, cancel := context.WithCancel(context.Background())
	r.client, r.cancel = client, cancel
	r.mu.Unlock()

	// Load the first roster synchronously. This makes --root diagnostics and
	// direct transitions deterministic instead of depending on the first poll.
	if sessions, err := client.List(ctx); err != nil {
		_ = r.Close()
		return err
	} else {
		update := daemon.Update{Kind: daemon.UpdateCatalog, Catalog: sessions}
		r.process(update)
	}
	go r.forward(runCtx, client)
	go func() {
		if err := client.Run(runCtx); err != nil && !errors.Is(err, context.Canceled) {
			r.logf("daemon run: %v", err)
		}
	}()
	return nil
}

func (r *Runtime) forward(ctx context.Context, client *daemon.Client) {
	for {
		select {
		case <-ctx.Done():
			return
		case update, ok := <-client.Updates():
			if !ok {
				return
			}
			r.process(update)
		}
	}
}

// publish coalesces daemon notifications to a bounded render cadence. apply
// has already merged every update into Catalog before this runs, so a rendered
// frame always observes the newest assistant/tool text even when many deltas
// arrive between frames.
func (r *Runtime) publish(update daemon.Update) {
	r.mu.Lock()
	r.uiInbound++
	r.uiLatest = update
	if r.uiPending {
		r.mu.Unlock()
		return
	}
	r.uiPending = true
	delay := r.uiInterval
	if delay <= 0 {
		delay = time.Second / 30
	}
	r.mu.Unlock()
	go func() {
		time.Sleep(delay)
		r.mu.Lock()
		latest := r.uiLatest
		r.uiPending = false
		r.uiFrames++
		r.mu.Unlock()
		// A full one-slot channel means the UI is about to render an earlier
		// notification. It reads Catalog live, so dropping this wakeup cannot
		// drop visible state and prevents a shutdown redraw storm.
		select {
		case r.updates <- latest:
		default:
		}
	}()
}

// UIUpdateStats is an opt-in debug/acceptance inspection surface. It reports
// daemon updates merged into Catalog and the bounded UI wakeups emitted.
func (r *Runtime) UIUpdateStats() (inbound, frames uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.uiInbound, r.uiFrames
}

func (r *Runtime) process(update daemon.Update) {
	if r.apply(update) {
		r.publish(update)
	}
}

func (r *Runtime) apply(update daemon.Update) bool {
	before := r.Catalog.RenderVersion()
	switch update.Kind {
	case daemon.UpdateCatalog:
		r.Catalog.ApplySessions(update.Catalog)
		r.syncWatchers()
	case daemon.UpdateSnapshot:
		if update.Snapshot != nil {
			r.Catalog.ApplySnapshot(*update.Snapshot)
			r.syncWatchers()
		}
	case daemon.UpdateEvent:
		if update.Event != nil {
			r.Catalog.ApplyEvent(*update.Event)
			r.syncWatchers()
		}
	case daemon.UpdateConnection:
		if update.Connection == daemon.ConnectionDisconnected || update.Connection == daemon.ConnectionReconnecting || update.Connection == daemon.ConnectionFailed {
			r.Catalog.MarkDisconnected()
		}
	}
	return update.Kind == daemon.UpdateConnection || before != r.Catalog.RenderVersion()
}

func (r *Runtime) syncWatchers() {
	for _, active := range r.watchTargets() {
		r.Attach(active)
	}
}

func (r *Runtime) watchTargets() []string {
	r.mu.Lock()
	all, rootID := r.watchAll, r.watchRoot
	r.mu.Unlock()
	if !all && rootID == "" {
		return nil
	}
	seen := make(map[string]bool)
	result := make([]string, 0)
	add := func(active string) {
		if active != "" && !seen[active] {
			seen[active] = true
			result = append(result, active)
		}
	}
	if all {
		for _, root := range r.Catalog.Roots() {
			add(root.ActiveSessionID)
		}
	} else if root, ok := r.Catalog.Get(rootID); ok {
		add(root.ActiveSessionID)
	}
	statuses := map[catalog.Status]bool{catalog.StatusQueued: true, catalog.StatusRunning: true}
	for _, node := range r.Catalog.Select(catalog.Scope{RootID: rootID, Statuses: statuses}, false) {
		if !node.IsRoot {
			add(node.ActiveSessionID)
		}
	}
	return result
}

// Attach is deliberately asynchronous: a slow snapshot cannot freeze the TUI.
func (r *Runtime) Attach(activeSessionID string) {
	if activeSessionID == "" {
		return
	}
	r.mu.Lock()
	client := r.client
	attach := r.attachFn
	if r.attached[activeSessionID] {
		r.mu.Unlock()
		return
	}
	r.attached[activeSessionID] = true
	delete(r.attachErr, activeSessionID)
	r.mu.Unlock()
	if client == nil && attach == nil {
		return
	}
	go func() {
		var err error
		if attach != nil {
			err = attach(context.Background(), activeSessionID)
		} else {
			_, err = client.Attach(context.Background(), activeSessionID)
		}
		if err != nil {
			r.noteAttachFailure(activeSessionID, err)
		}
	}()
}

// AttachmentError reports a scoped read-only attach failure without changing
// daemon connectivity. The session can still be listed and other panes live.
func (r *Runtime) AttachmentError(activeSessionID string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.attachErr[activeSessionID]
}

func (r *Runtime) LastAttachmentError() (string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for active, err := range r.attachErr {
		return active, err
	}
	return "", nil
}

func (r *Runtime) noteAttachFailure(active string, err error) {
	r.mu.Lock()
	if r.attachErr == nil {
		r.attachErr = make(map[string]error)
	}
	r.attachErr[active] = err
	r.mu.Unlock()
	r.logf("attach %s: %v", active, err)
	update := daemon.Update{Kind: daemon.UpdateAttachmentError, ActiveSessionID: active, Err: err}
	select {
	case r.updates <- update:
	default:
	}
}

func (r *Runtime) Close() error {
	r.mu.Lock()
	cancel, client := r.cancel, r.client
	r.cancel, r.client = nil, nil
	r.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if client != nil {
		ctx, stop := context.WithTimeout(context.Background(), time.Second)
		client.DetachAll(ctx)
		stop()
		return client.Close()
	}
	return nil
}

// AttachArgs returns the exact Prime 0.7.2 real-UI command. Prime's public
// attach command accepts its daemon selector after the agent positional, under
// the global --daemon-socket spelling (not primectl's --socket spelling).
// Keeping it after the session ID lets Prime's public-command parser recognize
// `attach` before parseArgs consumes the global option.
func (r *Runtime) AttachArgs(activeSessionID string) []string {
	args := []string{"attach", activeSessionID}
	if r.options.Socket != "" {
		args = append(args, "--daemon-socket", r.Endpoint.Socket)
	}
	return args
}

// Handoff closes the socket before the interactive Prime process takes over,
// then restores a fresh read-only connection after it exits.
func (r *Runtime) HandoffCommand(activeSessionID string, after func(error)) *exec.Cmd {
	_ = r.Close()
	cmd := exec.Command(r.Endpoint.PrimeBin, r.AttachArgs(activeSessionID)...)
	cmd.Stdin, cmd.Stdout, cmd.Stderr = os.Stdin, os.Stdout, os.Stderr
	return cmd
}

func (r *Runtime) Restore() error { return r.Start(context.Background()) }

func (r *Runtime) logf(format string, args ...any) {
	if r.options.DebugLog != nil {
		_, _ = fmt.Fprintf(r.options.DebugLog, format+"\n", args...)
	}
}

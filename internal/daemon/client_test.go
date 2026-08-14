package daemon

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

type receivedCommand struct {
	Type     string          `json:"type"`
	ID       string          `json:"id"`
	Protocol ProtocolInfo    `json:"protocol"`
	ClientID string          `json:"clientId"`
	Command  json.RawMessage `json:"command"`
}

type fakeConnection struct {
	net.Conn
	reader *bufio.Reader
}

func newFakeConnection(conn net.Conn) *fakeConnection {
	return &fakeConnection{Conn: conn, reader: bufio.NewReader(conn)}
}

func (c *fakeConnection) readCommand() (receivedCommand, error) {
	line, err := c.reader.ReadBytes('\n')
	if err != nil {
		return receivedCommand{}, err
	}
	var command receivedCommand
	if err := json.Unmarshal(line, &command); err != nil {
		return receivedCommand{}, err
	}
	return command, nil
}

func writeObject(conn net.Conn, value any, fragments ...int) error {
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	data = append(data, '\n')
	start := 0
	for _, size := range fragments {
		if start >= len(data) {
			break
		}
		end := start + size
		if end > len(data) {
			end = len(data)
		}
		if _, err := conn.Write(data[start:end]); err != nil {
			return err
		}
		start = end
	}
	if start < len(data) {
		_, err = conn.Write(data[start:])
	}
	return err
}

func compatibleHello() map[string]any {
	return map[string]any{
		"type":           "daemon_hello",
		"socketPath":     "/tmp/fake.sock",
		"protocol":       map[string]any{"name": ProtocolName, "version": ProtocolVersion},
		"schemaId":       PinnedSchemaID,
		"schemaRevision": MinimumSchema,
		"appVersion":     "0.7.2",
		"clientId":       "server-client",
		"serverCapabilities": []string{
			"attach_snapshot", "event_sequence", "slim_attach", "chunked_snapshot", "future_capability",
		},
		"futureHelloField": map[string]any{"accepted": true},
	}
}

func successResponse(command receivedCommand, name string, data any) map[string]any {
	return map[string]any{
		"type": "response", "id": command.ID, "command": name, "success": true, "data": data,
		"futureResponseField": true,
	}
}

func startUnixDaemon(t *testing.T, handler func(*fakeConnection) error) string {
	t.Helper()
	directory, err := os.MkdirTemp("", "primectl-daemon-test-")
	if err != nil {
		t.Fatal(err)
	}
	socket := filepath.Join(directory, "daemon.sock")
	listener, err := net.Listen("unix", socket)
	if err != nil {
		_ = os.RemoveAll(directory)
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			done <- err
			return
		}
		defer conn.Close()
		done <- handler(newFakeConnection(conn))
	}()
	t.Cleanup(func() {
		_ = listener.Close()
		select {
		case err := <-done:
			if err != nil && !errors.Is(err, net.ErrClosed) {
				t.Errorf("fake daemon: %v", err)
			}
		case <-time.After(time.Second):
			t.Error("fake daemon did not stop")
		}
		_ = os.RemoveAll(directory)
	})
	return socket
}

func TestClientAcceptsFragmentedHandshakeAndCorrelatesResponses(t *testing.T) {
	socket := startUnixDaemon(t, func(conn *fakeConnection) error {
		if err := writeObject(conn, compatibleHello(), 1, 2, 3, 5); err != nil {
			return err
		}
		first, err := conn.readCommand()
		if err != nil {
			return err
		}
		second, err := conn.readCommand()
		if err != nil {
			return err
		}
		if err := writeObject(conn, successResponse(second, "list", map[string]any{"marker": second.ID}), 4, 1); err != nil {
			return err
		}
		return writeObject(conn, successResponse(first, "list", map[string]any{"marker": first.ID}), 2, 2)
	})
	client, err := NewClient(Options{SocketPath: socket})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if err := client.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}

	type result struct {
		id   string
		data json.RawMessage
		err  error
	}
	results := make(chan result, 2)
	for _, id := range []string{"correlation-a", "correlation-b"} {
		id := id
		go func() {
			data, err := client.request(context.Background(), "list", listCommand{ID: id, Type: "list"}, id)
			results <- result{id: id, data: data, err: err}
		}()
	}
	for range 2 {
		result := <-results
		if result.err != nil {
			t.Fatal(result.err)
		}
		var data struct {
			Marker string `json:"marker"`
		}
		if err := json.Unmarshal(result.data, &data); err != nil || data.Marker != result.id {
			t.Fatalf("response %q was miscorrelated: %s (%v)", result.id, result.data, err)
		}
	}
}

func TestClientRejectsIncompatibleHandshake(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(map[string]any)
		want   string
	}{
		{"protocol", func(hello map[string]any) { hello["protocol"] = map[string]any{"name": ProtocolName, "version": 8} }, "version 8"},
		{"schema", func(hello map[string]any) { hello["schemaRevision"] = 15 }, "schema revision 15"},
		{"capability", func(hello map[string]any) { hello["serverCapabilities"] = []string{"attach_snapshot"} }, "missing required capabilities"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			hello := compatibleHello()
			test.mutate(hello)
			socket := startUnixDaemon(t, func(conn *fakeConnection) error {
				return writeObject(conn, hello)
			})
			client, err := NewClient(Options{SocketPath: socket})
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			err = client.Connect(context.Background())
			if err == nil || !strings.Contains(err.Error(), test.want) || !strings.Contains(err.Error(), "primectl v0.1 requires") {
				t.Fatalf("Connect error = %v", err)
			}
		})
	}
}

func TestAttachAssemblesOutOfOrderSnapshotChunks(t *testing.T) {
	socket := startUnixDaemon(t, func(conn *fakeConnection) error {
		if err := writeObject(conn, compatibleHello()); err != nil {
			return err
		}
		command, err := conn.readCommand()
		if err != nil {
			return err
		}
		var attach attachCommand
		if err := json.Unmarshal(command.Command, &attach); err != nil {
			return err
		}
		if command.Type != "command" || command.Protocol.Version != ProtocolVersion || attach.Type != "attach" || attach.ActiveSessionID != "active-root" {
			return fmt.Errorf("unexpected attach envelope: %#v / %#v", command, attach)
		}
		if attach.SupportsExtension || !attach.TelemetryDisabled || strings.Join(attach.Capabilities, ",") != strings.Join(RequiredCapabilities, ",") {
			return fmt.Errorf("unexpected read-only attach metadata: %#v", attach)
		}

		base := map[string]any{
			"activeSessionId":   "active-root",
			"summary":           map[string]any{"id": "row-root", "sessionId": "stable-root", "activeSessionId": "active-root", "future": true},
			"state":             map[string]any{"sessionId": "stable-root"},
			"lastEventSequence": 0,
			"children":          []any{},
			"futureSnapshot":    true,
		}
		if err := writeObject(conn, map[string]any{
			"type": "session_snapshot_begin", "activeSessionId": "active-root", "snapshotId": "snap-1",
			"snapshot": base, "messageCount": 2, "targetChunkBytes": 1024, "purpose": "attach",
		}); err != nil {
			return err
		}
		if err := writeObject(conn, map[string]any{
			"type": "session_snapshot_chunk", "activeSessionId": "active-root", "snapshotId": "snap-1", "index": 1,
			"messages": []any{map[string]any{"role": "assistant", "content": []any{map[string]any{"type": "text", "text": "second"}}}},
		}); err != nil {
			return err
		}
		if err := writeObject(conn, map[string]any{
			"type": "session_snapshot_chunk", "activeSessionId": "active-root", "snapshotId": "snap-1", "index": 0,
			"messages": []any{map[string]any{"role": "assistant", "content": []any{map[string]any{"type": "text", "text": "first"}}}},
		}); err != nil {
			return err
		}
		if err := writeObject(conn, map[string]any{
			"type": "session_snapshot_end", "activeSessionId": "active-root", "snapshotId": "snap-1",
			"chunkCount": 2, "lastEventSequence": 9, "lastEventCursor": map[string]any{"generation": "g1", "sequence": 9},
		}); err != nil {
			return err
		}
		return writeObject(conn, successResponse(command, "attach", map[string]any{
			"protocol": map[string]any{"name": ProtocolName, "version": ProtocolVersion}, "activeSessionId": "active-root",
			"snapshot": base, "replay": map[string]any{"status": "complete", "toSequence": 9}, "lastEventSequence": 9,
			"snapshotStream": map[string]any{"id": "snap-1", "messageCount": 2, "targetChunkBytes": 1024},
			"client":         map[string]any{"id": "client", "capabilities": RequiredCapabilities},
		}))
	})
	client, err := NewClient(Options{SocketPath: socket})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if err := client.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	snapshot, err := client.Attach(context.Background(), "active-root")
	if err != nil {
		t.Fatal(err)
	}
	if len(snapshot.Messages) != 2 || !strings.Contains(string(snapshot.Messages[0]), "first") || !strings.Contains(string(snapshot.Messages[1]), "second") {
		t.Fatalf("snapshot chunks were not ordered: %s", snapshot.Messages)
	}
	if snapshot.LastCursor == nil || snapshot.LastCursor.Generation != "g1" || snapshot.LastCursor.Sequence != 9 {
		t.Fatalf("snapshot cursor = %#v", snapshot.LastCursor)
	}
}

func TestClientDeduplicatesGenerationAndSequenceCursors(t *testing.T) {
	sendEvents := make(chan struct{})
	socket := startUnixDaemon(t, func(conn *fakeConnection) error {
		if err := writeObject(conn, compatibleHello()); err != nil {
			return err
		}
		command, err := conn.readCommand()
		if err != nil {
			return err
		}
		base := map[string]any{
			"activeSessionId": "active", "summary": map[string]any{"id": "row", "sessionId": "stable", "activeSessionId": "active"},
			"state": map[string]any{}, "messages": []any{}, "lastEventSequence": 5,
			"lastEventCursor": map[string]any{"generation": "g1", "sequence": 5},
		}
		if err := writeObject(conn, successResponse(command, "attach", map[string]any{
			"protocol": map[string]any{"name": ProtocolName, "version": ProtocolVersion}, "activeSessionId": "active",
			"snapshot": base, "replay": map[string]any{"status": "complete", "toSequence": 5}, "lastEventSequence": 5,
			"lastEventCursor": map[string]any{"generation": "g1", "sequence": 5},
			"client":          map[string]any{"id": "client", "capabilities": RequiredCapabilities},
		})); err != nil {
			return err
		}
		<-sendEvents
		for _, cursor := range []EventCursor{{"g1", 5}, {"g1", 6}, {"g2", 1}, {"g1", 7}} {
			if err := writeObject(conn, map[string]any{
				"type": "session_event", "activeSessionId": "active",
				"event": map[string]any{"type": "rlm_child_update", "child": map[string]any{"id": fmt.Sprintf("child-%d", cursor.Sequence), "label": "child", "status": "running", "sessionDir": "/tmp"}},
				"meta":  map[string]any{"cursor": cursor, "sequence": cursor.Sequence, "future": true},
			}); err != nil {
				return err
			}
		}
		return nil
	})
	client, err := NewClient(Options{SocketPath: socket})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if err := client.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Attach(context.Background(), "active"); err != nil {
		t.Fatal(err)
	}
	<-client.Updates() // attach snapshot
	close(sendEvents)

	var cursors []EventCursor
	deadline := time.After(time.Second)
	for len(cursors) < 2 {
		select {
		case update := <-client.Updates():
			if update.Kind == UpdateEvent && update.Event.Cursor != nil {
				cursors = append(cursors, *update.Event.Cursor)
			}
		case <-deadline:
			t.Fatalf("received cursors %#v", cursors)
		}
	}
	if cursors[0] != (EventCursor{"g1", 6}) || cursors[1] != (EventCursor{"g2", 1}) {
		t.Fatalf("dedup cursors = %#v", cursors)
	}
	select {
	case extra := <-client.Updates():
		if extra.Kind == UpdateEvent {
			t.Fatalf("stale cursor was delivered: %#v", extra.Event.Cursor)
		}
	case <-time.After(25 * time.Millisecond):
	}
}

type queuedDialer struct {
	mu       sync.Mutex
	clients  []net.Conn
	attempts int
	fail     error
}

func (d *queuedDialer) DialContext(context.Context, string, string) (net.Conn, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.attempts++
	if d.fail != nil {
		return nil, d.fail
	}
	if len(d.clients) == 0 {
		return nil, errors.New("no scripted connection")
	}
	conn := d.clients[0]
	d.clients = d.clients[1:]
	return conn, nil
}

type reconnectClock struct {
	mu          sync.Mutex
	now         time.Time
	blockAtOrUp time.Duration
}

func (c *reconnectClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *reconnectClock) Sleep(ctx context.Context, duration time.Duration) error {
	if c.blockAtOrUp > 0 && duration >= c.blockAtOrUp {
		<-ctx.Done()
		return ctx.Err()
	}
	c.mu.Lock()
	c.now = c.now.Add(duration)
	c.mu.Unlock()
	return nil
}

func TestRunRelistsReattachesAndReplaysAfterDaemonReplacement(t *testing.T) {
	firstClient, firstServer := net.Pipe()
	secondClient, secondServer := net.Pipe()
	dialer := &queuedDialer{clients: []net.Conn{firstClient, secondClient}}
	clock := &reconnectClock{now: time.Unix(0, 0), blockAtOrUp: time.Hour}
	recovered := make(chan error, 1)

	go func() {
		conn := newFakeConnection(firstServer)
		defer conn.Close()
		if err := writeObject(conn, compatibleHello()); err != nil {
			recovered <- err
			return
		}
		attach, err := conn.readCommand()
		if err != nil {
			recovered <- err
			return
		}
		base := map[string]any{
			"activeSessionId": "active-old", "summary": map[string]any{"id": "row", "sessionId": "stable-root", "activeSessionId": "active-old"},
			"state": map[string]any{}, "messages": []any{}, "lastEventSequence": 5,
			"lastEventCursor": map[string]any{"generation": "generation-old", "sequence": 5},
		}
		if err := writeObject(conn, successResponse(attach, "attach", map[string]any{
			"protocol": map[string]any{"name": ProtocolName, "version": ProtocolVersion}, "activeSessionId": "active-old",
			"snapshot": base, "replay": map[string]any{"status": "complete", "toSequence": 5}, "lastEventSequence": 5,
			"lastEventCursor": map[string]any{"generation": "generation-old", "sequence": 5},
			"client":          map[string]any{"id": "client", "capabilities": RequiredCapabilities},
		})); err != nil {
			recovered <- err
			return
		}
		list, err := conn.readCommand()
		if err != nil {
			recovered <- err
			return
		}
		if err := writeObject(conn, successResponse(list, "list", map[string]any{"sessions": []any{
			map[string]any{"id": "row", "sessionId": "stable-root", "activeSessionId": "active-old"},
		}})); err != nil {
			recovered <- err
			return
		}
	}()

	go func() {
		conn := newFakeConnection(secondServer)
		defer conn.Close()
		if err := writeObject(conn, compatibleHello()); err != nil {
			recovered <- err
			return
		}
		list, err := conn.readCommand()
		if err != nil {
			recovered <- err
			return
		}
		if err := writeObject(conn, successResponse(list, "list", map[string]any{"sessions": []any{
			map[string]any{"id": "row-new", "sessionId": "stable-root", "activeSessionId": "active-new"},
		}})); err != nil {
			recovered <- err
			return
		}
		attachWire, err := conn.readCommand()
		if err != nil {
			recovered <- err
			return
		}
		var attach attachCommand
		if err := json.Unmarshal(attachWire.Command, &attach); err != nil {
			recovered <- err
			return
		}
		if attach.ActiveSessionID != "active-new" || attach.ResumeCursor == nil || attach.ResumeCursor.ActiveSessionID != "active-new" || attach.ResumeCursor.Generation != "generation-old" || attach.ResumeCursor.Sequence != 5 {
			recovered <- fmt.Errorf("unexpected replay attach: %#v", attach)
			return
		}
		base := map[string]any{
			"activeSessionId": "active-new", "summary": map[string]any{"id": "row-new", "sessionId": "stable-root", "activeSessionId": "active-new"},
			"state": map[string]any{}, "messages": []any{}, "lastEventSequence": 1,
			"lastEventCursor": map[string]any{"generation": "generation-new", "sequence": 1},
		}
		if err := writeObject(conn, successResponse(attachWire, "attach", map[string]any{
			"protocol": map[string]any{"name": ProtocolName, "version": ProtocolVersion}, "activeSessionId": "active-new",
			"snapshot": base, "replay": map[string]any{"status": "unavailable", "toSequence": 1, "reason": "event_generation_changed"},
			"lastEventSequence": 1, "lastEventCursor": map[string]any{"generation": "generation-new", "sequence": 1},
			"client": map[string]any{"id": "client", "capabilities": RequiredCapabilities},
		})); err != nil {
			recovered <- err
			return
		}
		recovered <- nil
		_, _ = conn.reader.ReadByte()
	}()

	client, err := NewClient(Options{
		SocketPath:       "/scripted/daemon.sock",
		Dialer:           dialer,
		Clock:            clock,
		PollInterval:     time.Hour,
		ReconnectEvery:   time.Second,
		ReconnectTimeout: 120 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if err := client.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Attach(context.Background(), "active-old"); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- client.Run(ctx) }()
	select {
	case err := <-recovered:
		if err != nil {
			t.Fatal(err)
		}
		cancel()
	case <-time.After(2 * time.Second):
		cancel()
		t.Fatal("client did not recover and reattach")
	}
	if err := <-runDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("Run returned %v", err)
	}
}

func TestReconnectTimeoutUsesInjectedClock(t *testing.T) {
	dialer := &queuedDialer{fail: errors.New("daemon absent")}
	clock := &reconnectClock{now: time.Unix(0, 0)}
	client, err := NewClient(Options{
		SocketPath:       "/missing/daemon.sock",
		Dialer:           dialer,
		Clock:            clock,
		ReconnectEvery:   time.Second,
		ReconnectTimeout: 3 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	err = client.reconnect(context.Background(), errors.New("replaced"))
	var reconnectError *ReconnectError
	if !errors.As(err, &reconnectError) || reconnectError.Timeout != 3*time.Second || !strings.Contains(err.Error(), "daemon absent") {
		t.Fatalf("reconnect error = %v", err)
	}
	if dialer.attempts != 3 {
		t.Fatalf("dial attempts = %d, want 3", dialer.attempts)
	}
}

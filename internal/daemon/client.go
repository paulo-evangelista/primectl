package daemon

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var ErrClientClosed = errors.New("Prime Agent daemon client is closed")

type Dialer interface {
	DialContext(context.Context, string, string) (net.Conn, error)
}

type Options struct {
	SocketPath       string
	Dialer           Dialer
	Clock            Clock
	ClientID         string
	HandshakeTimeout time.Duration
	RequestTimeout   time.Duration
	PollInterval     time.Duration
	ReconnectEvery   time.Duration
	ReconnectTimeout time.Duration
	MaxLineBytes     int
	UpdateBuffer     int
}

type Client struct {
	options Options
	dialer  Dialer
	clock   Clock

	connectMu sync.Mutex
	mu        sync.RWMutex
	transport *transport
	hello     *Hello
	closed    bool
	nextGen   uint64

	writeMu sync.Mutex
	nextID  atomic.Uint64

	pendingMu sync.Mutex
	pending   map[string]pendingRequest

	assemblyMu sync.Mutex
	assemblies map[string]*snapshotAssembly

	attachmentMu sync.Mutex
	attachments  map[string]*attachment
	trackers     map[string]*cursorTracker

	disconnected chan disconnectNotice
	updateInput  chan Update
	updates      chan Update
	stopUpdates  chan struct{}
	stopOnce     sync.Once
}

type transport struct {
	conn       net.Conn
	generation uint64
	hello      chan helloResult
	suppress   atomic.Bool
}

type helloResult struct {
	hello Hello
	err   error
}

type disconnectNotice struct {
	generation uint64
	err        error
}

type pendingRequest struct {
	generation uint64
	response   chan response
}

type attachment struct {
	ActiveSessionID string
	StableSessionID string
	connectedGen    uint64
}

type cursorTracker struct {
	Cursor       *EventCursor
	LastSequence int64
	HasSequence  bool
	Retired      []string
}

type snapshotAssembly struct {
	begin     *snapshotBegin
	chunks    map[int][]json.RawMessage
	done      chan snapshotResult
	completed *snapshotResult
}

type snapshotResult struct {
	snapshot Snapshot
	err      error
}

type snapshotBegin struct {
	Type            string   `json:"type"`
	ActiveSessionID string   `json:"activeSessionId"`
	SnapshotID      string   `json:"snapshotId"`
	Snapshot        Snapshot `json:"snapshot"`
	MessageCount    int      `json:"messageCount"`
	Purpose         string   `json:"purpose,omitempty"`
}

type snapshotChunk struct {
	Type            string            `json:"type"`
	ActiveSessionID string            `json:"activeSessionId"`
	SnapshotID      string            `json:"snapshotId"`
	Index           int               `json:"index"`
	Messages        []json.RawMessage `json:"messages"`
}

type snapshotEnd struct {
	Type              string       `json:"type"`
	ActiveSessionID   string       `json:"activeSessionId"`
	SnapshotID        string       `json:"snapshotId"`
	ChunkCount        int          `json:"chunkCount"`
	LastEventSequence int64        `json:"lastEventSequence"`
	LastEventCursor   *EventCursor `json:"lastEventCursor,omitempty"`
}

type snapshotFailed struct {
	Type       string `json:"type"`
	SnapshotID string `json:"snapshotId"`
	Error      string `json:"error"`
}

type CompatibilityError struct {
	Reason string
}

func (e *CompatibilityError) Error() string {
	return "incompatible Prime Agent daemon: " + e.Reason +
		"; primectl v0.1 requires Prime Agent daemon protocol 7, schema revision 16 or newer, " +
		"with attach_snapshot, event_sequence, slim_attach, and chunked_snapshot capabilities"
}

type CommandError struct {
	Command string
	Message string
}

func (e *CommandError) Error() string {
	return fmt.Sprintf("Prime Agent daemon %s failed: %s", e.Command, e.Message)
}

type ReconnectError struct {
	Timeout time.Duration
	Last    error
}

func (e *ReconnectError) Error() string {
	return fmt.Sprintf("Prime Agent daemon remained unavailable for %s; last error: %v", e.Timeout, e.Last)
}

func NewClient(options Options) (*Client, error) {
	if strings.TrimSpace(options.SocketPath) == "" {
		return nil, errors.New("daemon socket path is required")
	}
	if options.Dialer == nil {
		options.Dialer = &net.Dialer{}
	}
	if options.Clock == nil {
		options.Clock = realClock{}
	}
	if options.ClientID == "" {
		options.ClientID = fmt.Sprintf("primectl:%d", time.Now().UnixNano())
	}
	if options.HandshakeTimeout <= 0 {
		options.HandshakeTimeout = 3 * time.Second
	}
	if options.RequestTimeout <= 0 {
		options.RequestTimeout = 30 * time.Second
	}
	if options.PollInterval <= 0 {
		options.PollInterval = time.Second
	}
	if options.ReconnectEvery <= 0 {
		options.ReconnectEvery = time.Second
	}
	if options.ReconnectTimeout <= 0 {
		options.ReconnectTimeout = 120 * time.Second
	}
	if options.MaxLineBytes <= 0 {
		options.MaxLineBytes = DefaultMaxLineLen
	}
	if options.UpdateBuffer <= 0 {
		options.UpdateBuffer = 4096
	}

	client := &Client{
		options:      options,
		dialer:       options.Dialer,
		clock:        options.Clock,
		pending:      make(map[string]pendingRequest),
		assemblies:   make(map[string]*snapshotAssembly),
		attachments:  make(map[string]*attachment),
		trackers:     make(map[string]*cursorTracker),
		disconnected: make(chan disconnectNotice, 8),
		updateInput:  make(chan Update, 256),
		updates:      make(chan Update, options.UpdateBuffer),
		stopUpdates:  make(chan struct{}),
	}
	go client.dispatchUpdates()
	return client, nil
}

func (c *Client) Updates() <-chan Update { return c.updates }

func (c *Client) Hello() (Hello, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.hello == nil {
		return Hello{}, false
	}
	return *c.hello, true
}

func (c *Client) Connect(ctx context.Context) error {
	c.connectMu.Lock()
	defer c.connectMu.Unlock()

	c.mu.RLock()
	if c.closed {
		c.mu.RUnlock()
		return ErrClientClosed
	}
	if c.transport != nil {
		c.mu.RUnlock()
		return nil
	}
	c.mu.RUnlock()

	conn, err := c.dialer.DialContext(ctx, "unix", c.options.SocketPath)
	if err != nil {
		return fmt.Errorf("connect to Prime Agent daemon at %q: %w", c.options.SocketPath, err)
	}

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		_ = conn.Close()
		return ErrClientClosed
	}
	c.nextGen++
	t := &transport{conn: conn, generation: c.nextGen, hello: make(chan helloResult, 1)}
	c.transport = t
	c.hello = nil
	c.mu.Unlock()

	go c.readLoop(t)
	timer := time.NewTimer(c.options.HandshakeTimeout)
	defer timer.Stop()

	var result helloResult
	select {
	case <-ctx.Done():
		c.discardTransport(t)
		return ctx.Err()
	case <-timer.C:
		c.discardTransport(t)
		return fmt.Errorf("timed out after %s waiting for Prime Agent daemon handshake at %q", c.options.HandshakeTimeout, c.options.SocketPath)
	case result = <-t.hello:
	}
	if result.err != nil {
		c.discardTransport(t)
		return result.err
	}
	if err := validateHello(result.hello); err != nil {
		c.discardTransport(t)
		return err
	}

	c.mu.Lock()
	if c.transport == t {
		hello := result.hello
		c.hello = &hello
	}
	c.mu.Unlock()
	return nil
}

func validateHello(hello Hello) error {
	if hello.Type != "daemon_hello" {
		return &CompatibilityError{Reason: fmt.Sprintf("expected daemon_hello, received %q", hello.Type)}
	}
	if hello.Protocol.Name != ProtocolName || hello.Protocol.Version != ProtocolVersion {
		return &CompatibilityError{Reason: fmt.Sprintf("received protocol %q version %d", hello.Protocol.Name, hello.Protocol.Version)}
	}
	if hello.SchemaRevision < MinimumSchema {
		return &CompatibilityError{Reason: fmt.Sprintf("received schema revision %d (schemaId %q)", hello.SchemaRevision, hello.SchemaID)}
	}
	capabilities := make(map[string]struct{}, len(hello.ServerCapabilities))
	for _, capability := range hello.ServerCapabilities {
		capabilities[capability] = struct{}{}
	}
	var missing []string
	for _, capability := range RequiredCapabilities {
		if _, found := capabilities[capability]; !found {
			missing = append(missing, capability)
		}
	}
	if len(missing) > 0 {
		return &CompatibilityError{Reason: "missing required capabilities: " + strings.Join(missing, ", ")}
	}
	return nil
}

func (c *Client) List(ctx context.Context) ([]SessionSummary, error) {
	id := c.commandID()
	result, err := c.request(ctx, "list", listCommand{ID: id, Type: "list"}, id)
	if err != nil {
		return nil, err
	}
	var data struct {
		Sessions []SessionSummary `json:"sessions"`
	}
	if err := json.Unmarshal(result, &data); err != nil {
		return nil, fmt.Errorf("decode Prime Agent session catalog: %w", err)
	}
	for index, session := range data.Sessions {
		if session.ID == "" || session.SessionID == "" {
			return nil, fmt.Errorf("decode Prime Agent session catalog: session %d has no stable id/sessionId", index)
		}
	}
	return data.Sessions, nil
}

func (c *Client) Attach(ctx context.Context, activeSessionID string) (Snapshot, error) {
	if strings.TrimSpace(activeSessionID) == "" {
		return Snapshot{}, errors.New("active session id is required")
	}
	c.attachmentMu.Lock()
	entry := c.findAttachmentLocked(activeSessionID)
	if entry == nil {
		entry = &attachment{ActiveSessionID: activeSessionID}
		c.attachments[activeSessionID] = entry
	}
	c.attachmentMu.Unlock()

	snapshot, err := c.attachOnce(ctx, entry, activeSessionID)
	if err != nil {
		return Snapshot{}, err
	}
	c.emit(Update{Kind: UpdateSnapshot, Snapshot: &snapshot})
	return snapshot, nil
}

func (c *Client) attachOnce(ctx context.Context, entry *attachment, activeSessionID string) (Snapshot, error) {
	id := c.commandID()
	command := attachCommand{
		ID:                id,
		Type:              "attach",
		ActiveSessionID:   activeSessionID,
		SupportsExtension: false,
		ClientID:          c.options.ClientID,
		Capabilities:      append([]string(nil), RequiredCapabilities...),
		TelemetryDisabled: true,
	}
	if cursor := c.resumeCursor(entry.ActiveSessionID, activeSessionID); cursor != nil {
		command.ResumeCursor = cursor
	}
	data, err := c.request(ctx, "attach", command, id)
	if err != nil {
		return Snapshot{}, err
	}
	var result AttachResult
	if err := json.Unmarshal(data, &result); err != nil {
		return Snapshot{}, fmt.Errorf("decode attach response for %q: %w", activeSessionID, err)
	}
	if result.ActiveSessionID == "" {
		return Snapshot{}, fmt.Errorf("decode attach response for %q: missing activeSessionId", activeSessionID)
	}

	snapshot := result.Snapshot
	if result.SnapshotStream != nil {
		snapshot, err = c.waitForSnapshot(ctx, result.SnapshotStream.ID)
		if err != nil {
			return Snapshot{}, fmt.Errorf("assemble snapshot for %q: %w", activeSessionID, err)
		}
	}
	if snapshot.ActiveSessionID == "" {
		snapshot.ActiveSessionID = result.ActiveSessionID
	}
	c.observeSnapshotCursor(snapshot)
	if result.LastEventCursor != nil {
		c.observeCursor(result.ActiveSessionID, result.LastEventCursor, result.LastEventSequence)
	}

	c.mu.RLock()
	generation := uint64(0)
	if c.transport != nil {
		generation = c.transport.generation
	}
	c.mu.RUnlock()

	c.attachmentMu.Lock()
	oldActive := entry.ActiveSessionID
	entry.ActiveSessionID = result.ActiveSessionID
	entry.StableSessionID = snapshot.Summary.SessionID
	entry.connectedGen = generation
	if oldActive != result.ActiveSessionID {
		delete(c.attachments, oldActive)
		c.attachments[result.ActiveSessionID] = entry
		oldTracker := c.trackers[oldActive]
		newTracker := c.trackers[result.ActiveSessionID]
		if oldTracker != nil && newTracker == nil {
			delete(c.trackers, oldActive)
			c.trackers[result.ActiveSessionID] = oldTracker
		} else if oldTracker != nil && newTracker != nil {
			if oldTracker.Cursor != nil && (newTracker.Cursor == nil || oldTracker.Cursor.Generation != newTracker.Cursor.Generation) {
				newTracker.Retired = append(newTracker.Retired, oldTracker.Cursor.Generation)
			}
			delete(c.trackers, oldActive)
		}
	}
	c.attachmentMu.Unlock()
	return snapshot, nil
}

func (c *Client) Detach(ctx context.Context, activeSessionID string) error {
	c.attachmentMu.Lock()
	entry := c.findAttachmentLocked(activeSessionID)
	if entry != nil {
		delete(c.attachments, entry.ActiveSessionID)
		delete(c.trackers, entry.ActiveSessionID)
	}
	c.attachmentMu.Unlock()

	id := c.commandID()
	_, err := c.request(ctx, "detach", detachCommand{
		ID:              id,
		Type:            "detach",
		ActiveSessionID: activeSessionID,
	}, id)
	return err
}

// DetachAll releases all read-only watcher attachments before a terminal
// handoff. Closing a Unix socket also releases them server-side, but explicit
// detaches avoid making that cleanup dependent on daemon disconnect timing.
func (c *Client) DetachAll(ctx context.Context) {
	c.attachmentMu.Lock()
	ids := make([]string, 0, len(c.attachments))
	for active := range c.attachments {
		ids = append(ids, active)
	}
	c.attachmentMu.Unlock()
	sort.Strings(ids)
	for _, active := range ids {
		_ = c.Detach(ctx, active)
	}
}

// Run owns catalog polling and transport recovery until ctx is cancelled.
func (c *Client) Run(ctx context.Context) error {
	if err := c.Connect(ctx); err != nil {
		return err
	}
	c.emit(Update{Kind: UpdateConnection, Connection: ConnectionConnected})
	if err := c.refresh(ctx); err != nil {
		return err
	}

	poll := make(chan struct{}, 1)
	pollCtx, cancelPoll := context.WithCancel(ctx)
	defer cancelPoll()
	go func() {
		for {
			if err := c.clock.Sleep(pollCtx, c.options.PollInterval); err != nil {
				return
			}
			select {
			case poll <- struct{}{}:
			default:
			}
		}
	}()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-poll:
			if err := c.refresh(ctx); err != nil && !c.isConnected() {
				// The reader owns the reconnect trigger; avoid racing it here.
				continue
			}
		case notice := <-c.disconnected:
			if c.noticeIsStale(notice) {
				continue
			}
			c.emit(Update{Kind: UpdateConnection, Connection: ConnectionDisconnected, Err: notice.err})
			c.emit(Update{Kind: UpdateConnection, Connection: ConnectionReconnecting, Err: notice.err})
			if err := c.reconnect(ctx, notice.err); err != nil {
				c.emit(Update{Kind: UpdateConnection, Connection: ConnectionFailed, Err: err})
				return err
			}
			c.emit(Update{Kind: UpdateConnection, Connection: ConnectionConnected})
		}
	}
}

func (c *Client) reconnect(ctx context.Context, cause error) error {
	deadline := c.clock.Now().Add(c.options.ReconnectTimeout)
	last := cause
	for {
		if err := c.clock.Sleep(ctx, c.options.ReconnectEvery); err != nil {
			return err
		}
		if c.clock.Now().After(deadline) {
			break
		}
		if err := c.Connect(ctx); err != nil {
			last = err
			var compatibility *CompatibilityError
			if errors.As(err, &compatibility) {
				return err
			}
			continue
		}
		if err := c.refresh(ctx); err != nil {
			last = err
			c.dropCurrentTransport()
			continue
		}
		return nil
	}
	return &ReconnectError{Timeout: c.options.ReconnectTimeout, Last: last}
}

func (c *Client) refresh(ctx context.Context) error {
	sessions, err := c.List(ctx)
	if err != nil {
		return err
	}
	c.emit(Update{Kind: UpdateCatalog, Catalog: append([]SessionSummary(nil), sessions...)})
	c.restoreAttachments(ctx, sessions)
	return nil
}

func (c *Client) restoreAttachments(ctx context.Context, sessions []SessionSummary) {
	byActive := make(map[string]SessionSummary, len(sessions))
	byStable := make(map[string]SessionSummary, len(sessions))
	for _, session := range sessions {
		if session.ActiveSessionID != "" {
			byActive[session.ActiveSessionID] = session
			byStable[session.SessionID] = session
		}
	}

	c.mu.RLock()
	generation := uint64(0)
	if c.transport != nil {
		generation = c.transport.generation
	}
	c.mu.RUnlock()

	c.attachmentMu.Lock()
	entries := make([]*attachment, 0, len(c.attachments))
	for _, entry := range c.attachments {
		entries = append(entries, entry)
	}
	c.attachmentMu.Unlock()
	sort.Slice(entries, func(i, j int) bool { return entries[i].ActiveSessionID < entries[j].ActiveSessionID })

	for _, entry := range entries {
		if entry.connectedGen == generation {
			continue
		}
		target, found := byActive[entry.ActiveSessionID]
		if !found && entry.StableSessionID != "" {
			target, found = byStable[entry.StableSessionID]
		}
		if !found || target.ActiveSessionID == "" {
			continue
		}
		snapshot, err := c.attachOnce(ctx, entry, target.ActiveSessionID)
		if err != nil {
			continue
		}
		c.emit(Update{Kind: UpdateSnapshot, Snapshot: &snapshot})
	}
}

func (c *Client) request(ctx context.Context, commandName string, command any, id string) (json.RawMessage, error) {
	c.mu.RLock()
	if c.closed {
		c.mu.RUnlock()
		return nil, ErrClientClosed
	}
	t := c.transport
	c.mu.RUnlock()
	if t == nil {
		return nil, fmt.Errorf("cannot send daemon command %q: not connected to %q", commandName, c.options.SocketPath)
	}

	envelope := commandEnvelope{
		Type:     "command",
		ID:       id,
		Protocol: ProtocolInfo{Name: ProtocolName, Version: ProtocolVersion},
		ClientID: c.options.ClientID,
		Command:  command,
	}
	wire, err := json.Marshal(envelope)
	if err != nil {
		return nil, fmt.Errorf("encode daemon command %q: %w", commandName, err)
	}
	wire = append(wire, '\n')

	pending := pendingRequest{generation: t.generation, response: make(chan response, 1)}
	c.pendingMu.Lock()
	c.pending[id] = pending
	c.pendingMu.Unlock()

	c.writeMu.Lock()
	_, err = t.conn.Write(wire)
	c.writeMu.Unlock()
	if err != nil {
		c.deletePending(id)
		return nil, fmt.Errorf("write daemon command %q: %w", commandName, err)
	}

	timer := time.NewTimer(c.options.RequestTimeout)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		c.deletePending(id)
		return nil, ctx.Err()
	case <-timer.C:
		c.deletePending(id)
		return nil, fmt.Errorf("timed out after %s waiting for daemon %s response", c.options.RequestTimeout, commandName)
	case reply := <-pending.response:
		if !reply.Success {
			return nil, &CommandError{Command: commandName, Message: reply.Error}
		}
		return reply.Data, nil
	}
}

func (c *Client) readLoop(t *transport) {
	reader := bufio.NewReader(t.conn)
	for {
		line, err := readJSONLine(reader, c.options.MaxLineBytes)
		if len(line) > 0 {
			c.handleLine(t, line)
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				err = errors.New("Prime Agent daemon closed the socket")
			}
			c.loseTransport(t, err)
			return
		}
	}
}

func readJSONLine(reader *bufio.Reader, maximum int) ([]byte, error) {
	var line []byte
	for {
		fragment, prefix, err := reader.ReadLine()
		if len(fragment) > 0 {
			if len(line)+len(fragment) > maximum {
				return nil, fmt.Errorf("daemon JSONL line exceeds %d bytes", maximum)
			}
			line = append(line, fragment...)
		}
		if err != nil {
			return line, err
		}
		if !prefix {
			return bytes.TrimSpace(line), nil
		}
	}
}

func (c *Client) handleLine(t *transport, line []byte) {
	var header struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal(line, &header); err != nil {
		return
	}
	switch header.Type {
	case "daemon_hello":
		var hello Hello
		if err := json.Unmarshal(line, &hello); err != nil {
			select {
			case t.hello <- helloResult{err: fmt.Errorf("decode Prime Agent daemon handshake: %w", err)}:
			default:
			}
			return
		}
		select {
		case t.hello <- helloResult{hello: hello}:
		default:
		}
		return
	case "response":
		var reply response
		if json.Unmarshal(line, &reply) == nil && reply.ID != "" {
			c.pendingMu.Lock()
			pending, found := c.pending[reply.ID]
			if found {
				delete(c.pending, reply.ID)
			}
			c.pendingMu.Unlock()
			if found && pending.generation == t.generation {
				pending.response <- reply
			}
		}
		return
	case "event":
		var envelope struct {
			ActiveSessionID string          `json:"activeSessionId"`
			Sequence        *int64          `json:"sequence,omitempty"`
			Cursor          *EventCursor    `json:"cursor,omitempty"`
			Event           json.RawMessage `json:"event"`
		}
		if json.Unmarshal(line, &envelope) == nil {
			c.handleOutbound(envelope.Event, envelope.ActiveSessionID, envelope.Cursor, envelope.Sequence)
		}
		return
	default:
		c.handleOutbound(line, "", nil, nil)
	}
}

func (c *Client) handleOutbound(raw json.RawMessage, inheritedActive string, inheritedCursor *EventCursor, inheritedSequence *int64) {
	var header struct {
		Type            string `json:"type"`
		ActiveSessionID string `json:"activeSessionId"`
		Meta            *struct {
			Sequence *int64       `json:"sequence,omitempty"`
			Cursor   *EventCursor `json:"cursor,omitempty"`
		} `json:"meta,omitempty"`
	}
	if json.Unmarshal(raw, &header) != nil || header.Type == "" {
		return
	}
	if header.ActiveSessionID == "" {
		header.ActiveSessionID = inheritedActive
	}
	cursor := inheritedCursor
	sequence := inheritedSequence
	if header.Meta != nil {
		if header.Meta.Cursor != nil {
			cursor = header.Meta.Cursor
		}
		if header.Meta.Sequence != nil {
			sequence = header.Meta.Sequence
		}
	}

	switch header.Type {
	case "session_snapshot_begin":
		var begin snapshotBegin
		if json.Unmarshal(raw, &begin) == nil {
			assembly := c.getAssembly(begin.SnapshotID)
			c.assemblyMu.Lock()
			assembly.begin = &begin
			c.assemblyMu.Unlock()
		}
		return
	case "session_snapshot_chunk":
		var chunk snapshotChunk
		if json.Unmarshal(raw, &chunk) == nil {
			assembly := c.getAssembly(chunk.SnapshotID)
			c.assemblyMu.Lock()
			assembly.chunks[chunk.Index] = chunk.Messages
			c.assemblyMu.Unlock()
		}
		return
	case "session_snapshot_end":
		var end snapshotEnd
		if json.Unmarshal(raw, &end) == nil {
			c.completeAssembly(end)
		}
		return
	case "session_snapshot_failed":
		var failed snapshotFailed
		if json.Unmarshal(raw, &failed) == nil {
			c.failAssembly(failed.SnapshotID, errors.New(failed.Error))
		}
		return
	}

	if header.ActiveSessionID != "" && !c.acceptEvent(header.ActiveSessionID, cursor, sequence) {
		return
	}

	event := Event{
		Type:            header.Type,
		ActiveSessionID: header.ActiveSessionID,
		Cursor:          cloneCursor(cursor),
		Raw:             append(json.RawMessage(nil), raw...),
	}
	if header.Type == "session_event" {
		var outbound struct {
			Event json.RawMessage `json:"event"`
		}
		if json.Unmarshal(raw, &outbound) == nil {
			var sessionEvent SessionEvent
			if json.Unmarshal(outbound.Event, &sessionEvent) == nil {
				sessionEvent.Raw = append(json.RawMessage(nil), outbound.Event...)
				event.SessionEvent = &sessionEvent
			}
		}
	}
	if header.Type == "session_resynced" {
		var message struct {
			Snapshot Snapshot `json:"snapshot"`
		}
		if json.Unmarshal(raw, &message) == nil {
			c.observeSnapshotCursor(message.Snapshot)
			c.emit(Update{Kind: UpdateSnapshot, Snapshot: &message.Snapshot})
		}
	}
	c.emit(Update{Kind: UpdateEvent, Event: &event})
}

func (c *Client) getAssembly(id string) *snapshotAssembly {
	c.assemblyMu.Lock()
	defer c.assemblyMu.Unlock()
	if assembly := c.assemblies[id]; assembly != nil {
		return assembly
	}
	assembly := &snapshotAssembly{
		chunks: make(map[int][]json.RawMessage),
		done:   make(chan snapshotResult, 1),
	}
	c.assemblies[id] = assembly
	return assembly
}

func (c *Client) completeAssembly(end snapshotEnd) {
	c.assemblyMu.Lock()
	assembly := c.assemblies[end.SnapshotID]
	if assembly == nil {
		assembly = &snapshotAssembly{chunks: make(map[int][]json.RawMessage), done: make(chan snapshotResult, 1)}
		c.assemblies[end.SnapshotID] = assembly
	}
	begin := assembly.begin
	chunks := make(map[int][]json.RawMessage, len(assembly.chunks))
	for index, messages := range assembly.chunks {
		chunks[index] = messages
	}
	c.assemblyMu.Unlock()

	if begin == nil {
		c.resolveAssembly(end.SnapshotID, snapshotResult{err: fmt.Errorf("snapshot %s ended before it began", end.SnapshotID)})
		return
	}
	if len(chunks) != end.ChunkCount {
		c.resolveAssembly(end.SnapshotID, snapshotResult{err: fmt.Errorf("snapshot %s ended with %d of %d chunks", end.SnapshotID, len(chunks), end.ChunkCount)})
		return
	}
	messages := make([]json.RawMessage, 0, begin.MessageCount)
	for index := 0; index < end.ChunkCount; index++ {
		chunk, found := chunks[index]
		if !found {
			c.resolveAssembly(end.SnapshotID, snapshotResult{err: fmt.Errorf("snapshot %s is missing chunk %d", end.SnapshotID, index)})
			return
		}
		messages = append(messages, chunk...)
	}
	if len(messages) != begin.MessageCount {
		c.resolveAssembly(end.SnapshotID, snapshotResult{err: fmt.Errorf("snapshot %s contained %d of %d messages", end.SnapshotID, len(messages), begin.MessageCount)})
		return
	}
	snapshot := begin.Snapshot
	snapshot.Messages = messages
	snapshot.LastSequence = end.LastEventSequence
	snapshot.LastCursor = cloneCursor(end.LastEventCursor)
	if snapshot.ActiveSessionID == "" {
		snapshot.ActiveSessionID = begin.ActiveSessionID
	}
	c.observeSnapshotCursor(snapshot)
	c.resolveAssembly(end.SnapshotID, snapshotResult{snapshot: snapshot})
	if begin.Purpose == "replacement" || begin.Purpose == "resync" {
		c.emit(Update{Kind: UpdateSnapshot, Snapshot: &snapshot})
		c.assemblyMu.Lock()
		delete(c.assemblies, end.SnapshotID)
		c.assemblyMu.Unlock()
	}
}

func (c *Client) resolveAssembly(id string, result snapshotResult) {
	c.assemblyMu.Lock()
	assembly := c.assemblies[id]
	if assembly == nil {
		c.assemblyMu.Unlock()
		return
	}
	if assembly.completed != nil {
		c.assemblyMu.Unlock()
		return
	}
	completed := result
	assembly.completed = &completed
	c.assemblyMu.Unlock()
	select {
	case assembly.done <- result:
	default:
	}
}

func (c *Client) failAssembly(id string, err error) {
	assembly := c.getAssembly(id)
	c.resolveAssembly(id, snapshotResult{err: err})
	if assembly.begin != nil && (assembly.begin.Purpose == "replacement" || assembly.begin.Purpose == "resync") {
		c.assemblyMu.Lock()
		delete(c.assemblies, id)
		c.assemblyMu.Unlock()
	}
}

func (c *Client) waitForSnapshot(ctx context.Context, id string) (Snapshot, error) {
	assembly := c.getAssembly(id)
	c.assemblyMu.Lock()
	if assembly.completed != nil {
		result := *assembly.completed
		delete(c.assemblies, id)
		c.assemblyMu.Unlock()
		return result.snapshot, result.err
	}
	c.assemblyMu.Unlock()
	timer := time.NewTimer(c.options.RequestTimeout)
	defer timer.Stop()
	defer func() {
		c.assemblyMu.Lock()
		delete(c.assemblies, id)
		c.assemblyMu.Unlock()
	}()
	select {
	case <-ctx.Done():
		return Snapshot{}, ctx.Err()
	case <-timer.C:
		return Snapshot{}, fmt.Errorf("timed out after %s waiting for snapshot %s", c.options.RequestTimeout, id)
	case result := <-assembly.done:
		return result.snapshot, result.err
	}
}

func (c *Client) observeSnapshotCursor(snapshot Snapshot) {
	c.observeCursor(snapshot.ActiveSessionID, snapshot.LastCursor, snapshot.LastSequence)
}

func (c *Client) resumeCursor(oldActive, targetActive string) *ResumeCursor {
	c.attachmentMu.Lock()
	defer c.attachmentMu.Unlock()
	tracker := c.trackers[oldActive]
	if tracker == nil || tracker.Cursor == nil {
		return nil
	}
	return &ResumeCursor{
		ActiveSessionID: targetActive,
		Generation:      tracker.Cursor.Generation,
		Sequence:        tracker.Cursor.Sequence,
	}
}

func (c *Client) acceptEvent(active string, cursor *EventCursor, sequence *int64) bool {
	c.attachmentMu.Lock()
	defer c.attachmentMu.Unlock()
	tracker := c.trackerLocked(active)
	if cursor != nil {
		for _, retired := range tracker.Retired {
			if retired == cursor.Generation {
				return false
			}
		}
		if tracker.Cursor != nil && tracker.Cursor.Generation == cursor.Generation && cursor.Sequence <= tracker.Cursor.Sequence {
			return false
		}
		if tracker.Cursor != nil && tracker.Cursor.Generation != cursor.Generation {
			tracker.Retired = append(tracker.Retired, tracker.Cursor.Generation)
			if len(tracker.Retired) > 32 {
				tracker.Retired = append([]string(nil), tracker.Retired[len(tracker.Retired)-32:]...)
			}
		}
		tracker.Cursor = cloneCursor(cursor)
		tracker.LastSequence = cursor.Sequence
		tracker.HasSequence = true
		return true
	}
	if sequence == nil {
		return true
	}
	if tracker.HasSequence && *sequence <= tracker.LastSequence {
		return false
	}
	tracker.LastSequence = *sequence
	tracker.HasSequence = true
	if tracker.Cursor != nil && *sequence > tracker.Cursor.Sequence {
		tracker.Cursor.Sequence = *sequence
	}
	return true
}

func (c *Client) observeCursor(active string, cursor *EventCursor, sequence int64) {
	if active == "" {
		return
	}
	c.attachmentMu.Lock()
	defer c.attachmentMu.Unlock()
	tracker := c.trackerLocked(active)
	if cursor != nil {
		if tracker.Cursor != nil && tracker.Cursor.Generation != cursor.Generation {
			tracker.Retired = append(tracker.Retired, tracker.Cursor.Generation)
			if len(tracker.Retired) > 32 {
				tracker.Retired = append([]string(nil), tracker.Retired[len(tracker.Retired)-32:]...)
			}
		}
		if tracker.Cursor == nil || tracker.Cursor.Generation != cursor.Generation || cursor.Sequence > tracker.Cursor.Sequence {
			tracker.Cursor = cloneCursor(cursor)
		}
	}
	if !tracker.HasSequence || sequence > tracker.LastSequence {
		tracker.LastSequence = sequence
		tracker.HasSequence = true
	}
}

func (c *Client) trackerLocked(active string) *cursorTracker {
	tracker := c.trackers[active]
	if tracker == nil {
		tracker = &cursorTracker{}
		c.trackers[active] = tracker
	}
	return tracker
}

func (c *Client) findAttachmentLocked(id string) *attachment {
	if entry := c.attachments[id]; entry != nil {
		return entry
	}
	for _, entry := range c.attachments {
		if entry.StableSessionID == id || entry.ActiveSessionID == id {
			return entry
		}
	}
	return nil
}

func (c *Client) commandID() string {
	return fmt.Sprintf("primectl_%d", c.nextID.Add(1))
}

func (c *Client) deletePending(id string) {
	c.pendingMu.Lock()
	delete(c.pending, id)
	c.pendingMu.Unlock()
}

func (c *Client) failPending(generation uint64, err error) {
	c.pendingMu.Lock()
	defer c.pendingMu.Unlock()
	for id, pending := range c.pending {
		if pending.generation != generation {
			continue
		}
		delete(c.pending, id)
		pending.response <- response{Success: false, Error: err.Error()}
	}
}

func (c *Client) failAssemblies(err error) {
	c.assemblyMu.Lock()
	defer c.assemblyMu.Unlock()
	for id, assembly := range c.assemblies {
		if assembly.completed != nil {
			continue
		}
		result := snapshotResult{err: err}
		assembly.completed = &result
		select {
		case assembly.done <- result:
		default:
		}
		delete(c.assemblies, id)
	}
}

func (c *Client) loseTransport(t *transport, err error) {
	c.mu.Lock()
	if c.transport != t {
		c.mu.Unlock()
		return
	}
	c.transport = nil
	c.hello = nil
	closed := c.closed
	c.mu.Unlock()
	c.markAttachmentsDisconnected()
	c.failPending(t.generation, err)
	c.failAssemblies(err)
	if closed || t.suppress.Load() {
		return
	}
	select {
	case c.disconnected <- disconnectNotice{generation: t.generation, err: err}:
	default:
	}
}

func (c *Client) discardTransport(t *transport) {
	t.suppress.Store(true)
	c.mu.Lock()
	if c.transport == t {
		c.transport = nil
		c.hello = nil
	}
	c.mu.Unlock()
	_ = t.conn.Close()
	c.failPending(t.generation, errors.New("daemon transport discarded"))
}

func (c *Client) dropCurrentTransport() {
	c.mu.RLock()
	t := c.transport
	c.mu.RUnlock()
	if t != nil {
		c.discardTransport(t)
	}
}

func (c *Client) markAttachmentsDisconnected() {
	c.attachmentMu.Lock()
	defer c.attachmentMu.Unlock()
	for _, entry := range c.attachments {
		entry.connectedGen = 0
	}
}

func (c *Client) isConnected() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.transport != nil
}

func (c *Client) noticeIsStale(notice disconnectNotice) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.transport != nil && c.transport.generation > notice.generation
}

func (c *Client) emit(update Update) {
	c.mu.RLock()
	closed := c.closed
	c.mu.RUnlock()
	if closed {
		return
	}
	select {
	case <-c.stopUpdates:
	case c.updateInput <- update:
	}
}

func (c *Client) dispatchUpdates() {
	queue := make([]Update, 0, 256)
	for {
		var output chan Update
		var next Update
		if len(queue) > 0 {
			output = c.updates
			next = queue[0]
		}
		select {
		case <-c.stopUpdates:
			return
		case update := <-c.updateInput:
			queue = append(queue, update)
		case output <- next:
			queue[0] = Update{}
			queue = queue[1:]
		}
	}
}

func (c *Client) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	t := c.transport
	c.transport = nil
	c.hello = nil
	c.mu.Unlock()
	c.stopOnce.Do(func() { close(c.stopUpdates) })
	if t != nil {
		t.suppress.Store(true)
		c.failPending(t.generation, ErrClientClosed)
		c.failAssemblies(ErrClientClosed)
		return t.conn.Close()
	}
	return nil
}

func cloneCursor(cursor *EventCursor) *EventCursor {
	if cursor == nil {
		return nil
	}
	copy := *cursor
	return &copy
}

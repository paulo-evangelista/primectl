// Package daemon implements primectl's pinned, read-only Prime Agent daemon
// adapter. It deliberately exposes only list, attach, and detach commands.
package daemon

import "encoding/json"

const (
	ProtocolName      = "prime-agent.daemon"
	ProtocolVersion   = 7
	MinimumSchema     = 16
	PinnedSchemaID    = "protocol-7-schema-16-1bcb9e7f1a49"
	DefaultMaxLineLen = 16 << 20
)

var RequiredCapabilities = []string{
	"attach_snapshot",
	"event_sequence",
	"slim_attach",
	"chunked_snapshot",
}

type ProtocolInfo struct {
	Name    string `json:"name"`
	Version int    `json:"version"`
}

type Hello struct {
	Type                 string       `json:"type"`
	SocketPath           string       `json:"socketPath"`
	Protocol             ProtocolInfo `json:"protocol"`
	SchemaID             string       `json:"schemaId"`
	SchemaRevision       int          `json:"schemaRevision"`
	AppVersion           string       `json:"appVersion"`
	SupervisorGeneration string       `json:"supervisorGeneration"`
	ClientID             string       `json:"clientId"`
	ServerCapabilities   []string     `json:"serverCapabilities"`
}

type EventCursor struct {
	Generation string `json:"generation"`
	Sequence   int64  `json:"sequence"`
}

type ReplayInfo struct {
	Status       string       `json:"status"`
	FromSequence *int64       `json:"fromSequence,omitempty"`
	ToSequence   int64        `json:"toSequence"`
	FromCursor   *EventCursor `json:"fromCursor,omitempty"`
	ToCursor     *EventCursor `json:"toCursor,omitempty"`
	Reason       string       `json:"reason,omitempty"`
}

type Model struct {
	ID       string `json:"id"`
	Name     string `json:"name,omitempty"`
	Provider string `json:"provider,omitempty"`
}

type SessionSummary struct {
	ID                    string          `json:"id"`
	Lifecycle             string          `json:"lifecycle"`
	Activity              string          `json:"activity"`
	IsSessionActive       bool            `json:"isSessionActive"`
	RuntimeKind           string          `json:"runtimeKind,omitempty"`
	RLMDepth              int             `json:"rlmDepth,omitempty"`
	ActiveSessionID       string          `json:"activeSessionId,omitempty"`
	SessionID             string          `json:"sessionId"`
	SessionFile           string          `json:"sessionFile,omitempty"`
	SessionName           string          `json:"sessionName,omitempty"`
	CWD                   string          `json:"cwd"`
	Model                 *Model          `json:"model,omitempty"`
	ThinkingLevel         string          `json:"thinkingLevel,omitempty"`
	IsStreaming           bool            `json:"isStreaming"`
	IsCompacting          bool            `json:"isCompacting"`
	IsBashRunning         bool            `json:"isBashRunning,omitempty"`
	HasRunningRLMChildren bool            `json:"hasRunningRlmChildren,omitempty"`
	IsRunningTools        bool            `json:"isRunningTools,omitempty"`
	AttachedClients       int             `json:"attachedClients"`
	MessageCount          int             `json:"messageCount"`
	Created               string          `json:"created,omitempty"`
	Modified              string          `json:"modified,omitempty"`
	FirstMessage          string          `json:"firstMessage,omitempty"`
	ParentActiveSessionID string          `json:"parentActiveSessionId,omitempty"`
	ParentSessionID       string          `json:"parentSessionId,omitempty"`
	RLMChildID            string          `json:"rlmChildId,omitempty"`
	RLMParentNodeID       string          `json:"rlmParentNodeId,omitempty"`
	SpawnCode             string          `json:"spawnCode,omitempty"`
	Summary               string          `json:"summary,omitempty"`
	TaskState             json.RawMessage `json:"taskState,omitempty"`
	WorkerState           string          `json:"workerState,omitempty"`
}

type ChildStatus string

const (
	ChildQueued    ChildStatus = "queued"
	ChildRunning   ChildStatus = "running"
	ChildDone      ChildStatus = "done"
	ChildError     ChildStatus = "error"
	ChildCancelled ChildStatus = "cancelled"
)

type ChildActivity struct {
	Kind     string `json:"kind"`
	ToolName string `json:"toolName,omitempty"`
}

type ChildSnapshot struct {
	ID               string         `json:"id"`
	ParentID         string         `json:"parentId,omitempty"`
	ActiveSessionID  string         `json:"activeSessionId,omitempty"`
	SessionName      string         `json:"sessionName,omitempty"`
	Model            string         `json:"model,omitempty"`
	Label            string         `json:"label"`
	Status           ChildStatus    `json:"status"`
	DurationMS       int64          `json:"durationMs,omitempty"`
	AnswerPreview    string         `json:"answerPreview,omitempty"`
	RepliedSinceTask bool           `json:"repliedSinceTask,omitempty"`
	ToolUseCount     int            `json:"toolUseCount,omitempty"`
	TokenCount       int            `json:"tokenCount,omitempty"`
	Recap            string         `json:"recap,omitempty"`
	SessionDir       string         `json:"sessionDir"`
	Activity         *ChildActivity `json:"activity,omitempty"`
	Error            string         `json:"error,omitempty"`
}

type SnapshotParent struct {
	ActiveSessionID string `json:"activeSessionId,omitempty"`
	SessionID       string `json:"sessionId,omitempty"`
	NodeID          string `json:"nodeId,omitempty"`
	ChildID         string `json:"childId,omitempty"`
}

type Snapshot struct {
	ActiveSessionID string            `json:"activeSessionId"`
	Summary         SessionSummary    `json:"summary"`
	State           json.RawMessage   `json:"state"`
	Messages        []json.RawMessage `json:"messages"`
	LastSequence    int64             `json:"lastEventSequence"`
	LastCursor      *EventCursor      `json:"lastEventCursor,omitempty"`
	Parent          *SnapshotParent   `json:"parent,omitempty"`
	Children        []ChildSnapshot   `json:"children,omitempty"`
}

type SnapshotStream struct {
	ID               string `json:"id"`
	MessageCount     int    `json:"messageCount"`
	TargetChunkBytes int    `json:"targetChunkBytes"`
}

type AttachResult struct {
	Protocol          ProtocolInfo    `json:"protocol"`
	ActiveSessionID   string          `json:"activeSessionId"`
	Snapshot          Snapshot        `json:"snapshot"`
	Replay            ReplayInfo      `json:"replay"`
	LastEventSequence int64           `json:"lastEventSequence"`
	LastEventCursor   *EventCursor    `json:"lastEventCursor,omitempty"`
	SnapshotStream    *SnapshotStream `json:"snapshotStream,omitempty"`
	Client            struct {
		ID           string   `json:"id"`
		Capabilities []string `json:"capabilities"`
	} `json:"client"`
}

type SessionEvent struct {
	Type  string          `json:"type"`
	Child *ChildSnapshot  `json:"child,omitempty"`
	Raw   json.RawMessage `json:"-"`
}

type Event struct {
	Type            string
	ActiveSessionID string
	Cursor          *EventCursor
	SessionEvent    *SessionEvent
	Raw             json.RawMessage
}

type UpdateKind uint8

const (
	UpdateCatalog UpdateKind = iota + 1
	UpdateSnapshot
	UpdateEvent
	UpdateConnection
	UpdateAttachmentError
)

type ConnectionStatus string

const (
	ConnectionConnected    ConnectionStatus = "connected"
	ConnectionDisconnected ConnectionStatus = "disconnected"
	ConnectionReconnecting ConnectionStatus = "reconnecting"
	ConnectionFailed       ConnectionStatus = "failed"
)

// Update is the transport-to-application handoff used by later TUI work.
type Update struct {
	Kind            UpdateKind
	Catalog         []SessionSummary
	Snapshot        *Snapshot
	Event           *Event
	Connection      ConnectionStatus
	ActiveSessionID string
	Err             error
}

type response struct {
	ID      string          `json:"id"`
	Type    string          `json:"type"`
	Command string          `json:"command"`
	Success bool            `json:"success"`
	Data    json.RawMessage `json:"data,omitempty"`
	Error   string          `json:"error,omitempty"`
}

type commandEnvelope struct {
	Type     string       `json:"type"`
	ID       string       `json:"id"`
	Protocol ProtocolInfo `json:"protocol"`
	ClientID string       `json:"clientId"`
	Command  any          `json:"command"`
}

type listCommand struct {
	ID   string `json:"id"`
	Type string `json:"type"`
}

type attachCommand struct {
	ID                string        `json:"id"`
	Type              string        `json:"type"`
	ActiveSessionID   string        `json:"activeSessionId"`
	SupportsExtension bool          `json:"supportsExtensionUi"`
	ClientID          string        `json:"clientId"`
	Capabilities      []string      `json:"capabilities"`
	ResumeCursor      *ResumeCursor `json:"resumeCursor,omitempty"`
	TelemetryDisabled bool          `json:"telemetryDisabled,omitempty"`
}

type ResumeCursor struct {
	ActiveSessionID string `json:"activeSessionId,omitempty"`
	Generation      string `json:"generation"`
	Sequence        int64  `json:"sequence"`
}

type detachCommand struct {
	ID              string `json:"id"`
	Type            string `json:"type"`
	ActiveSessionID string `json:"activeSessionId,omitempty"`
}

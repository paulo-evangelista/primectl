// Package catalog maintains the stable, presentation-independent Prime agent
// hierarchy consumed by roster and attach-all screens.
package catalog

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"sync"

	"github.com/paulo-evangelista/primectl/internal/daemon"
)

type NodeID string

func SessionNodeID(sessionID string) NodeID { return NodeID("session:" + sessionID) }
func ChildNodeID(childID string) NodeID     { return NodeID("child:" + childID) }

type Status string

const (
	StatusQueued       Status = "queued"
	StatusRunning      Status = "running"
	StatusDone         Status = "done"
	StatusError        Status = "error"
	StatusCancelled    Status = "cancelled"
	StatusDisconnected Status = "disconnected"
)

type Node struct {
	ID              NodeID
	StableID        string
	RootID          NodeID
	ParentID        NodeID
	IsRoot          bool
	Depth           int
	SpawnOrder      uint64
	Status          Status
	ActiveSessionID string
	SessionID       string
	Name            string
	Label           string
	Recap           string
	Model           string
	WorkingDir      string
	DurationMS      int64
	TokenCount      int
	ToolUseCount    int
	Error           string
}

type Scope struct {
	// RootID limits results to one root and all of its descendants. Empty means
	// the global catalog.
	RootID NodeID
	// Statuses limits results to the selected states. Empty includes all states.
	Statuses map[Status]bool
	// Query performs a case-insensitive textual filter over stable metadata.
	Query string
}

type Catalog struct {
	mu sync.RWMutex

	nodes          map[NodeID]*Node
	activeToNode   map[string]NodeID
	sessionToNode  map[string]NodeID
	childToRoot    map[string]NodeID
	transcripts    map[NodeID]*Transcript
	streamed       map[NodeID]bool
	toolCalls      map[NodeID]map[string]bool
	toolResults    map[NodeID]map[string]bool
	nextSpawnOrder uint64
	renderVersion  uint64
}

func New() *Catalog {
	return &Catalog{
		nodes:         make(map[NodeID]*Node),
		activeToNode:  make(map[string]NodeID),
		sessionToNode: make(map[string]NodeID),
		childToRoot:   make(map[string]NodeID),
		transcripts:   make(map[NodeID]*Transcript),
		streamed:      make(map[NodeID]bool),
		toolCalls:     make(map[NodeID]map[string]bool),
		toolResults:   make(map[NodeID]map[string]bool),
	}
}

// ApplySessions merges one daemon list response. Roots absent from the new
// resident-session list become disconnected rather than disappearing.
func (c *Catalog) ApplySessions(sessions []daemon.SessionSummary) {
	c.mu.Lock()
	defer c.mu.Unlock()
	before := c.visibleNodesLocked()

	seenRoots := make(map[NodeID]bool)
	ordered := append([]daemon.SessionSummary(nil), sessions...)
	sort.SliceStable(ordered, func(i, j int) bool { return ordered[i].RLMDepth < ordered[j].RLMDepth })

	// Establish every root first so descendants can resolve parent/root links
	// regardless of wire ordering.
	for _, summary := range ordered {
		if !isRootSummary(summary) {
			continue
		}
		id := SessionNodeID(summary.SessionID)
		node := c.ensureNodeLocked(id, summary.SessionID, true)
		c.applySummaryLocked(node, summary)
		node.RootID = id
		node.ParentID = ""
		node.Depth = 0
		seenRoots[id] = true
	}

	for _, summary := range ordered {
		if isRootSummary(summary) {
			continue
		}
		c.applySubagentSummaryLocked(summary)
	}

	for id, node := range c.nodes {
		if node.IsRoot && !seenRoots[id] && (node.Status == StatusQueued || node.Status == StatusRunning) {
			node.Status = StatusDisconnected
		}
	}
	c.rebuildIndexesLocked()
	c.recomputeHierarchyLocked()
	c.bumpIfNodesChangedLocked(before)
}

// ApplySnapshot extracts child metadata and intentionally discards root watcher
// messages; root transcripts must never occupy per-child retention budgets.
func (c *Catalog) ApplySnapshot(snapshot daemon.Snapshot) {
	c.mu.Lock()
	defer c.mu.Unlock()
	before := c.visibleNodesLocked()

	root := c.rootForSnapshotLocked(snapshot)
	if root == "" {
		return
	}
	if snapshot.Summary.SessionID != "" {
		if isRootSummary(snapshot.Summary) {
			node := c.ensureNodeLocked(root, snapshot.Summary.SessionID, true)
			c.applySummaryLocked(node, snapshot.Summary)
			node.RootID = root
		} else {
			c.applySubagentSummaryLocked(snapshot.Summary)
		}
	}
	for _, child := range snapshot.Children {
		c.applyChildLocked(root, child)
	}
	c.rebuildIndexesLocked()
	c.recomputeHierarchyLocked()
	// Root watcher transcripts are deliberately discarded. Direct child
	// attachments retain only the rendered safe surface within Transcript's
	// strict line and byte caps.
	appended := false
	if nodeID := c.activeToNode[snapshot.ActiveSessionID]; nodeID != "" && !c.nodes[nodeID].IsRoot && len(snapshot.Messages) > 0 {
		transcript := c.transcripts[nodeID]
		if transcript == nil {
			transcript = &Transcript{}
			c.transcripts[nodeID] = transcript
		}
		appended = c.appendSnapshotMessagesLocked(nodeID, transcript, snapshot.Messages)
	}
	if appended {
		c.renderVersion++
	} else {
		c.bumpIfNodesChangedLocked(before)
	}
}

func (c *Catalog) ApplyEvent(event daemon.Event) {
	if event.SessionEvent != nil {
		if event.SessionEvent.Type == "rlm_child_update" && event.SessionEvent.Child != nil {
			c.ApplyChildUpdate(event.ActiveSessionID, *event.SessionEvent.Child)
			return
		}
		c.ApplyLiveSessionEvent(event.ActiveSessionID, event.SessionEvent.Raw)
		return
	}
	// Newer daemon streams can compact a message_update into a top-level
	// assistant_stream_delta. It carries the same assistantMessageEvent shape.
	if event.Type == "assistant_stream_delta" {
		c.ApplyLiveSessionEvent(event.ActiveSessionID, event.Raw)
	}
}

// ApplyLiveSessionEvent extracts only the visible, low-volume pieces of real
// Prime session events. Thinking and tool arguments/results are deliberately
// ignored; tool names and assistant text are retained as compact transcript
// lines for a directly attached child only.
func (c *Catalog) ApplyLiveSessionEvent(activeSessionID string, raw json.RawMessage) {
	if len(raw) == 0 || activeSessionID == "" {
		return
	}
	var event struct {
		Type                  string          `json:"type"`
		Message               json.RawMessage `json:"message"`
		AssistantMessageEvent struct {
			Type     string `json:"type"`
			Delta    string `json:"delta"`
			ToolCall struct {
				ID   string `json:"id"`
				Name string `json:"name"`
			} `json:"toolCall"`
		} `json:"assistantMessageEvent"`
		ToolCallID string `json:"toolCallId"`
		ToolName   string `json:"toolName"`
		IsError    bool   `json:"isError"`
	}
	if json.Unmarshal(raw, &event) != nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	nodeID := c.activeToNode[activeSessionID]
	node := c.nodes[nodeID]
	if node == nil || node.IsRoot {
		return
	}
	transcript := c.transcripts[nodeID]
	if transcript == nil {
		transcript = &Transcript{}
		c.transcripts[nodeID] = transcript
	}
	assistant := func() bool {
		var message struct {
			Role string `json:"role"`
		}
		return json.Unmarshal(event.Message, &message) == nil && message.Role == "assistant"
	}
	appended := false
	appendLine := func(line string) { transcript.Append(line); appended = true }
	switch event.Type {
	case "message_update", "assistant_stream_delta":
		if event.Type == "message_update" && !assistant() {
			return
		}
		switch event.AssistantMessageEvent.Type {
		case "text_delta":
			if event.AssistantMessageEvent.Delta != "" {
				transcript.AppendDelta(event.AssistantMessageEvent.Delta)
				appended = true
				c.streamed[nodeID] = true
			}
		case "toolcall_end":
			if name := event.AssistantMessageEvent.ToolCall.Name; name != "" {
				if c.keepToolLocked(nodeID, event.AssistantMessageEvent.ToolCall.ID) {
					appendLine("[tool: " + Sanitize(name) + "]")
				}
			}
		}
	case "message_end":
		if !assistant() {
			return
		}
		if c.streamed[nodeID] {
			delete(c.streamed, nodeID)
			return
		}
		for _, line := range renderMessage(event.Message,
			func(id, _ string) bool { return c.keepToolLocked(nodeID, id) },
			func(id, _ string) bool { return c.keepToolResultLocked(nodeID, id) },
		) {
			appendLine(line)
		}
	case "tool_execution_start":
		if event.ToolName != "" {
			if c.keepToolLocked(nodeID, event.ToolCallID) {
				appendLine("[tool: " + Sanitize(event.ToolName) + "]")
			}
		}
	case "tool_execution_end":
		if event.ToolName == "" {
			return
		}
		if !c.keepToolResultLocked(nodeID, event.ToolCallID) {
			break
		}
		if event.IsError {
			appendLine("[tool result: " + Sanitize(event.ToolName) + ", error]")
		} else {
			appendLine("[tool result: " + Sanitize(event.ToolName) + ", collapsed]")
		}
	}
	if appended {
		c.renderVersion++
	}
}

func (c *Catalog) appendSnapshotMessagesLocked(nodeID NodeID, transcript *Transcript, messages []json.RawMessage) bool {
	appended := false
	for _, message := range messages {
		for _, line := range renderMessage(message,
			func(id, _ string) bool { return c.keepToolLocked(nodeID, id) },
			func(id, _ string) bool { return c.keepToolResultLocked(nodeID, id) },
		) {
			transcript.Append(line)
			appended = true
		}
	}
	return appended
}

// keepToolLocked and keepToolResultLocked deduplicate only by Prime's stable
// toolCallId. Events without an ID remain visible: the same named tool may be
// invoked repeatedly and must not be hidden merely because its name matches.
func (c *Catalog) keepToolLocked(nodeID NodeID, toolCallID string) bool {
	return keepToolID(c.toolCalls, nodeID, toolCallID)
}

func (c *Catalog) keepToolResultLocked(nodeID NodeID, toolCallID string) bool {
	return keepToolID(c.toolResults, nodeID, toolCallID)
}

func keepToolID(values map[NodeID]map[string]bool, nodeID NodeID, toolCallID string) bool {
	toolCallID = strings.TrimSpace(toolCallID)
	if toolCallID == "" {
		return true
	}
	seen := values[nodeID]
	if seen == nil {
		seen = make(map[string]bool)
		values[nodeID] = seen
	}
	if seen[toolCallID] {
		return false
	}
	seen[toolCallID] = true
	return true
}

func (c *Catalog) ApplyChildUpdate(watcherActiveSessionID string, child daemon.ChildSnapshot) {
	c.mu.Lock()
	defer c.mu.Unlock()
	before := c.visibleNodesLocked()
	root := c.rootForWatcherLocked(watcherActiveSessionID)
	if root == "" && child.ParentID != "" {
		root = c.childToRoot[child.ParentID]
	}
	if root == "" {
		return
	}
	c.applyChildLocked(root, child)
	c.rebuildIndexesLocked()
	c.recomputeHierarchyLocked()
	c.bumpIfNodesChangedLocked(before)
}

// MarkDisconnected applies the local-only disconnected state while preserving
// terminal outcomes for completed children.
func (c *Catalog) MarkDisconnected() {
	c.mu.Lock()
	defer c.mu.Unlock()
	before := c.visibleNodesLocked()
	for _, node := range c.nodes {
		if node.Status == StatusQueued || node.Status == StatusRunning {
			node.Status = StatusDisconnected
		}
	}
	c.bumpIfNodesChangedLocked(before)
}

func (c *Catalog) Get(id NodeID) (Node, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	node := c.nodes[id]
	if node == nil {
		return Node{}, false
	}
	return *node, true
}

// Transcript returns a copy of the already-sanitized visible transcript. It
// never exposes raw daemon messages or lets callers retain catalog storage.
func (c *Catalog) Transcript(id NodeID) []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if transcript := c.transcripts[id]; transcript != nil {
		return transcript.Lines()
	}
	return nil
}

// RenderVersion changes only when TUI-visible metadata or transcript lines
// change. It lets the runtime discard high-rate identical daemon events while
// preserving every real assistant/tool delta.
func (c *Catalog) RenderVersion() uint64 { c.mu.RLock(); defer c.mu.RUnlock(); return c.renderVersion }

func (c *Catalog) visibleNodesLocked() string {
	ids := make([]string, 0, len(c.nodes))
	for id := range c.nodes {
		ids = append(ids, string(id))
	}
	sort.Strings(ids)
	var out strings.Builder
	for _, id := range ids {
		n := c.nodes[NodeID(id)]
		fmt.Fprintf(&out, "%q|%q|%q|%q|%t|%d|%d|%s|%q|%q|%q|%q|%q|%q|%q|%d|%d|%d|%q;", n.ID, n.RootID, n.ParentID, n.StableID, n.IsRoot, n.Depth, n.SpawnOrder, n.Status, n.ActiveSessionID, n.SessionID, n.Name, n.Label, n.Recap, n.Model, n.WorkingDir, n.DurationMS, n.TokenCount, n.ToolUseCount, n.Error)
	}
	return out.String()
}

func (c *Catalog) bumpIfNodesChangedLocked(before string) {
	if before != c.visibleNodesLocked() {
		c.renderVersion++
	}
}

func (c *Catalog) Roots() []Node {
	return c.Select(Scope{Statuses: nil, RootID: ""}, true)
}

func (c *Catalog) Descendants(root NodeID) []Node {
	items := c.Select(Scope{RootID: root}, false)
	result := items[:0]
	for _, item := range items {
		if !item.IsRoot {
			result = append(result, item)
		}
	}
	return result
}

// Select returns stable copies ordered by root spawn order, depth, and node
// spawn order. rootsOnly is used by the roster without maintaining a second
// ordering implementation.
func (c *Catalog) Select(scope Scope, rootsOnly bool) []Node {
	c.mu.RLock()
	defer c.mu.RUnlock()
	query := strings.ToLower(strings.TrimSpace(scope.Query))
	items := make([]Node, 0, len(c.nodes))
	for _, node := range c.nodes {
		if rootsOnly && !node.IsRoot {
			continue
		}
		if scope.RootID != "" && node.RootID != scope.RootID {
			continue
		}
		if len(scope.Statuses) > 0 && !scope.Statuses[node.Status] {
			continue
		}
		if query != "" && !matchesQuery(*node, query) {
			continue
		}
		items = append(items, *node)
	}
	sort.SliceStable(items, func(i, j int) bool {
		leftRoot := c.nodes[items[i].RootID]
		rightRoot := c.nodes[items[j].RootID]
		if leftRoot != nil && rightRoot != nil && leftRoot.SpawnOrder != rightRoot.SpawnOrder {
			return leftRoot.SpawnOrder < rightRoot.SpawnOrder
		}
		if items[i].Depth != items[j].Depth {
			return items[i].Depth < items[j].Depth
		}
		return items[i].SpawnOrder < items[j].SpawnOrder
	})
	return items
}

func (c *Catalog) ensureNodeLocked(id NodeID, stableID string, root bool) *Node {
	if node := c.nodes[id]; node != nil {
		return node
	}
	c.nextSpawnOrder++
	node := &Node{
		ID:         id,
		StableID:   stableID,
		IsRoot:     root,
		SpawnOrder: c.nextSpawnOrder,
		Status:     StatusDisconnected,
	}
	c.nodes[id] = node
	return node
}

func (c *Catalog) applySummaryLocked(node *Node, summary daemon.SessionSummary) {
	oldActive := node.ActiveSessionID
	node.SessionID = summary.SessionID
	node.ActiveSessionID = summary.ActiveSessionID
	node.Name = summary.SessionName
	node.Label = firstNonEmpty(summary.SessionName, summary.FirstMessage, summary.SessionID)
	node.Recap = summary.Summary
	node.WorkingDir = summary.CWD
	if summary.Model != nil {
		node.Model = summary.Model.ID
	}
	if summary.WorkerState == "failed" {
		node.Status = StatusError
	} else if summary.Activity == "working" || summary.IsStreaming || summary.IsCompacting || summary.IsBashRunning || summary.IsRunningTools {
		node.Status = StatusRunning
	} else {
		node.Status = StatusDone
	}
	if oldActive != "" && oldActive != node.ActiveSessionID {
		delete(c.activeToNode, oldActive)
	}
	if node.ActiveSessionID != "" {
		c.activeToNode[node.ActiveSessionID] = node.ID
	}
	if node.SessionID != "" {
		c.sessionToNode[node.SessionID] = node.ID
	}
}

func (c *Catalog) applySubagentSummaryLocked(summary daemon.SessionSummary) {
	stableID := summary.RLMChildID
	if stableID == "" {
		stableID = summary.SessionID
	}
	id := ChildNodeID(stableID)
	node := c.ensureNodeLocked(id, stableID, false)
	childLabel := node.Label
	c.applySummaryLocked(node, summary)
	if childLabel != "" {
		node.Label = childLabel
	}

	if summary.RLMChildID != "" {
		if root := c.childToRoot[summary.RLMChildID]; root != "" {
			node.RootID = root
		}
	}
	if parent := c.activeToNode[summary.ParentActiveSessionID]; parent != "" {
		node.ParentID = parent
		node.RootID = c.rootOfLocked(parent)
	} else if parent := c.sessionToNode[summary.ParentSessionID]; parent != "" {
		node.ParentID = parent
		node.RootID = c.rootOfLocked(parent)
	}
	if node.RootID == "" && node.ParentID != "" {
		node.RootID = c.rootOfLocked(node.ParentID)
	}
}

func (c *Catalog) applyChildLocked(root NodeID, child daemon.ChildSnapshot) {
	if child.ID == "" {
		return
	}
	id := ChildNodeID(child.ID)
	node := c.ensureNodeLocked(id, child.ID, false)
	node.RootID = root
	node.ParentID = root
	if child.ParentID != "" {
		node.ParentID = ChildNodeID(child.ParentID)
	}
	node.Status = statusFromChild(child.Status)
	node.ActiveSessionID = child.ActiveSessionID
	node.Name = child.SessionName
	node.Label = firstNonEmpty(child.Label, child.SessionName, child.ID)
	node.Recap = child.Recap
	node.Model = child.Model
	node.WorkingDir = child.SessionDir
	node.DurationMS = child.DurationMS
	node.TokenCount = child.TokenCount
	node.ToolUseCount = child.ToolUseCount
	node.Error = child.Error
	c.childToRoot[child.ID] = root
	if child.ActiveSessionID != "" {
		c.activeToNode[child.ActiveSessionID] = id
	}
}

func (c *Catalog) rootForSnapshotLocked(snapshot daemon.Snapshot) NodeID {
	if snapshot.Summary.SessionID != "" && isRootSummary(snapshot.Summary) {
		return SessionNodeID(snapshot.Summary.SessionID)
	}
	if node := c.activeToNode[snapshot.ActiveSessionID]; node != "" {
		return c.rootOfLocked(node)
	}
	if snapshot.Summary.SessionID != "" {
		if node := c.sessionToNode[snapshot.Summary.SessionID]; node != "" {
			return c.rootOfLocked(node)
		}
	}
	return ""
}

func (c *Catalog) rootForWatcherLocked(activeSessionID string) NodeID {
	if node := c.activeToNode[activeSessionID]; node != "" {
		return c.rootOfLocked(node)
	}
	return ""
}

func (c *Catalog) rootOfLocked(id NodeID) NodeID {
	node := c.nodes[id]
	if node == nil {
		return ""
	}
	if node.IsRoot {
		return node.ID
	}
	return node.RootID
}

func (c *Catalog) rebuildIndexesLocked() {
	c.activeToNode = make(map[string]NodeID, len(c.nodes))
	c.sessionToNode = make(map[string]NodeID, len(c.nodes))
	for _, node := range c.nodes {
		if node.ActiveSessionID != "" {
			c.activeToNode[node.ActiveSessionID] = node.ID
		}
		if node.SessionID != "" {
			c.sessionToNode[node.SessionID] = node.ID
		}
		if !node.IsRoot && node.StableID != "" && node.RootID != "" {
			c.childToRoot[node.StableID] = node.RootID
		}
	}
}

func (c *Catalog) recomputeHierarchyLocked() {
	for _, node := range c.nodes {
		if node.IsRoot {
			node.RootID = node.ID
			node.ParentID = ""
			node.Depth = 0
			continue
		}
		depth := 1
		seen := map[NodeID]bool{node.ID: true}
		parent := node.ParentID
		for parent != "" && parent != node.RootID {
			if seen[parent] {
				parent = node.RootID
				break
			}
			seen[parent] = true
			parentNode := c.nodes[parent]
			if parentNode == nil {
				break
			}
			depth++
			parent = parentNode.ParentID
		}
		node.Depth = depth
	}
}

func statusFromChild(status daemon.ChildStatus) Status {
	switch status {
	case daemon.ChildQueued:
		return StatusQueued
	case daemon.ChildRunning:
		return StatusRunning
	case daemon.ChildDone:
		return StatusDone
	case daemon.ChildError:
		return StatusError
	case daemon.ChildCancelled:
		return StatusCancelled
	default:
		return StatusDisconnected
	}
}

func isRootSummary(summary daemon.SessionSummary) bool {
	return summary.RuntimeKind != "subagent" && summary.RLMDepth == 0 && summary.RLMChildID == ""
}

func matchesQuery(node Node, query string) bool {
	values := []string{
		node.StableID,
		node.ActiveSessionID,
		node.SessionID,
		node.Name,
		node.Label,
		node.Recap,
		node.Model,
		node.WorkingDir,
	}
	for _, value := range values {
		if strings.Contains(strings.ToLower(value), query) {
			return true
		}
	}
	return false
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return value
		}
	}
	return ""
}

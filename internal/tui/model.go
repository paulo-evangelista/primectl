// Package tui contains primectl's keyboard-first Bubble Tea surfaces.
package tui

import (
	"fmt"
	"sort"
	"strings"
	"time"

	"charm.land/bubbles/v2/help"
	"charm.land/bubbles/v2/key"
	tea "charm.land/bubbletea/v2"
	"charm.land/lipgloss/v2"
	"charm.land/lipgloss/v2/compat"
	"github.com/charmbracelet/x/ansi"
	"github.com/paulo-evangelista/primectl/internal/app"
	"github.com/paulo-evangelista/primectl/internal/catalog"
	"github.com/paulo-evangelista/primectl/internal/daemon"
)

const successRetention = 15 * time.Second

type screen uint8

const (
	rosterScreen screen = iota
	monitorScreen
)

type tickMsg time.Time
type daemonMsg daemon.Update
type handoffDone struct{ err error }

type keys struct{ up, down, enter, monitor, selectedAll, all, filter, help, quit key.Binding }

func (k keys) ShortHelp() []key.Binding {
	return []key.Binding{k.enter, k.monitor, k.selectedAll, k.all, k.filter, k.quit}
}
func (k keys) FullHelp() [][]key.Binding {
	return [][]key.Binding{{k.up, k.down, k.enter, k.monitor}, {k.selectedAll, k.all, k.filter, k.help, k.quit}}
}

// Model uses IDs, not names, for selection and focus; identical agent labels
// are consequently never ambiguous after a user chooses a displayed row.
type Model struct {
	runtime             *app.Runtime
	screen              screen
	width, height       int
	selected            int
	filtering, showHelp bool
	filter              string
	collapsed           map[catalog.NodeID]bool
	monitorScope        catalog.NodeID
	singleAgent         catalog.NodeID
	focusID             catalog.NodeID
	page, scroll        int
	finished            map[catalog.NodeID]time.Time
	expired             map[catalog.NodeID]bool
	dismissed           map[catalog.NodeID]bool
	lastErr             string
	now                 time.Time
	help                help.Model
	keys                keys
}

func New(runtime *app.Runtime) Model {
	k := keys{
		up: key.NewBinding(key.WithKeys("up", "k"), key.WithHelp("↑/k", "up")), down: key.NewBinding(key.WithKeys("down", "j"), key.WithHelp("↓/j", "down")),
		enter: key.NewBinding(key.WithKeys("enter"), key.WithHelp("enter", "Prime UI")), monitor: key.NewBinding(key.WithKeys("v"), key.WithHelp("v", "monitor")),
		selectedAll: key.NewBinding(key.WithKeys("a"), key.WithHelp("a", "root grid")), all: key.NewBinding(key.WithKeys("A"), key.WithHelp("A", "all grid")),
		filter: key.NewBinding(key.WithKeys("/"), key.WithHelp("/", "filter")), help: key.NewBinding(key.WithKeys("?"), key.WithHelp("?", "help")), quit: key.NewBinding(key.WithKeys("q"), key.WithHelp("q", "quit")),
	}
	h := help.New()
	return Model{runtime: runtime, collapsed: map[catalog.NodeID]bool{}, dismissed: map[catalog.NodeID]bool{}, finished: map[catalog.NodeID]time.Time{}, expired: map[catalog.NodeID]bool{}, now: time.Now(), help: h, keys: k}
}

// StartMonitor opens the native monitor in a restored, stable root scope.
func (m *Model) StartMonitor(root catalog.NodeID) { m.openMonitor(root) }

// Monitoring and MonitorScope are intentionally small inspection seams used
// by CLI startup tests; all navigation remains private to the Bubble Tea model.
func (m Model) Monitoring() bool             { return m.screen == monitorScreen }
func (m Model) MonitorScope() catalog.NodeID { return m.monitorScope }

func (m Model) Init() tea.Cmd                    { return tea.Batch(waitUpdate(m.runtime.Updates()), tick()) }
func tick() tea.Cmd                              { return tea.Tick(time.Second, func(t time.Time) tea.Msg { return tickMsg(t) }) }
func waitUpdate(ch <-chan daemon.Update) tea.Cmd { return func() tea.Msg { return daemonMsg(<-ch) } }

func (m Model) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	switch msg := msg.(type) {
	case tea.WindowSizeMsg:
		m.width, m.height = msg.Width, msg.Height
		m.help.SetWidth(msg.Width)
	case tickMsg:
		m.now = time.Time(msg)
		m.pruneFinished(m.now)
		m.clampScroll(m.panes())
		return m, tick()
	case daemonMsg:
		m.observeFinished(m.now)
		return m, waitUpdate(m.runtime.Updates())
	case handoffDone:
		if msg.err != nil {
			m.lastErr = msg.err.Error()
		}
		if err := m.runtime.Restore(); err != nil {
			m.lastErr = "reconnect after Prime UI: " + err.Error()
		}
	case tea.KeyPressMsg:
		return m.keypress(msg.String())
	}
	return m, nil
}

func (m Model) keypress(value string) (tea.Model, tea.Cmd) {
	if m.filtering {
		switch value {
		case "enter", "esc":
			m.filtering = false
		case "backspace":
			if len(m.filter) > 0 {
				m.filter = string([]rune(m.filter)[:len([]rune(m.filter))-1])
			}
		default:
			if len([]rune(value)) == 1 {
				m.filter += value
			}
		}
		return m, nil
	}
	if m.showHelp && value != "?" {
		m.showHelp = false
		return m, nil
	}
	if m.screen == monitorScreen {
		return m.monitorKey(value)
	}
	rows := m.rows()
	switch value {
	case "q", "ctrl+c":
		return m, tea.Quit
	case "up", "k":
		if m.selected > 0 {
			m.selected--
		}
	case "down", "j":
		if m.selected+1 < len(rows) {
			m.selected++
		}
	case "left", "h":
		if len(rows) > 0 {
			m.collapsed[rows[m.selected].ID] = true
		}
	case "right", "l", " ":
		if len(rows) > 0 {
			m.collapsed[rows[m.selected].ID] = false
		}
	case "/":
		m.filtering = true
	case "?":
		m.showHelp = !m.showHelp
		m.help.ShowAll = m.showHelp
	case "a":
		if len(rows) > 0 {
			m.openMonitor(rows[m.selected].RootID)
		}
	case "A":
		m.openMonitor("")
	case "v":
		if len(rows) > 0 {
			m.openMonitor(rows[m.selected].RootID)
			m.singleAgent, m.focusID = rows[m.selected].ID, rows[m.selected].ID
		}
	case "enter":
		cmd := m.handoffSelected(rows)
		return m, cmd
	}
	return m, nil
}

func (m *Model) openMonitor(root catalog.NodeID) {
	m.screen, m.monitorScope, m.singleAgent, m.focusID, m.page, m.scroll = monitorScreen, root, "", "", 0, 0
}
func (m *Model) handoffSelected(rows []catalog.Node) tea.Cmd {
	if len(rows) == 0 {
		return nil
	}
	n := rows[m.selected]
	if n.ActiveSessionID == "" {
		m.lastErr = "selected agent is queued and has no active session yet"
		return nil
	}
	cmd := m.runtime.HandoffCommand(n.ActiveSessionID, nil)
	return tea.ExecProcess(cmd, func(err error) tea.Msg { return handoffDone{err: err} })
}

func (m Model) monitorKey(value string) (tea.Model, tea.Cmd) {
	panes := m.panes()
	focus := m.focusIndex(panes)
	switch value {
	case "esc":
		m.screen = rosterScreen
		return m, nil
	case "q", "ctrl+c":
		return m, tea.Quit
	case "tab":
		if len(panes) > 0 {
			m.setFocus(panes, (focus+1)%len(panes))
		}
	case "shift+tab":
		if len(panes) > 0 {
			m.setFocus(panes, (focus+len(panes)-1)%len(panes))
		}
	case "[":
		if m.page > 0 {
			m.page--
			m.setFocus(panes, m.page*m.pageSize(len(panes)))
		}
	case "]":
		if m.page+1 < m.pageCount(len(panes)) {
			m.page++
			m.setFocus(panes, m.page*m.pageSize(len(panes)))
		}
	case "up", "k":
		m.scroll++
	case "down", "j":
		m.scroll--
	case "pgup":
		m.scroll += 5
	case "pgdown":
		m.scroll -= 5
	case "x":
		if len(panes) > 0 {
			n := panes[focus]
			if n.Status == catalog.StatusError || n.Status == catalog.StatusCancelled {
				m.dismissed[n.ID] = true
				m.focusAfterRemoval(panes, focus)
			}
		}
	case "enter":
		cmd := m.handoffPane(panes)
		return m, cmd
	}
	m.clampScroll(m.panes())
	return m, nil
}

func (m *Model) handoffPane(panes []catalog.Node) tea.Cmd {
	if len(panes) == 0 {
		return nil
	}
	n := panes[m.focusIndex(panes)]
	if n.ActiveSessionID == "" {
		m.lastErr = "selected agent is queued and has no active session yet"
		return nil
	}
	cmd := m.runtime.HandoffCommand(n.ActiveSessionID, nil)
	return tea.ExecProcess(cmd, func(err error) tea.Msg { return handoffDone{err: err} })
}

func (m *Model) focusAfterRemoval(panes []catalog.Node, removed int) {
	remaining := m.panes()
	if len(remaining) == 0 {
		m.focusID, m.page, m.scroll = "", 0, 0
		return
	}
	// Keep the successor at the removed index, falling back to its predecessor
	// only when the removed pane was last.
	m.setFocus(remaining, min(removed, len(remaining)-1))
}
func (m *Model) observeFinished(now time.Time) {
	states := map[catalog.Status]bool{catalog.StatusQueued: true, catalog.StatusRunning: true, catalog.StatusDone: true, catalog.StatusError: true, catalog.StatusCancelled: true, catalog.StatusDisconnected: true}
	for _, n := range m.runtime.Catalog.Select(catalog.Scope{RootID: m.monitorScope, Statuses: states}, false) {
		if n.IsRoot {
			continue
		}
		if n.Status == catalog.StatusDone {
			if _, ok := m.finished[n.ID]; !ok && !m.expired[n.ID] {
				m.finished[n.ID] = now
			}
		} else {
			delete(m.expired, n.ID)
		}
	}
}
func (m *Model) pruneFinished(now time.Time) {
	// Walk visible panes in stable catalog order so simultaneous expiry moves
	// focus predictably to the next pane, or previous when it was last.
	for _, node := range append([]catalog.Node(nil), m.panes()...) {
		at, ok := m.finished[node.ID]
		if !ok || now.Sub(at) < successRetention {
			continue
		}
		index := m.focusIndex(m.panes())
		wasFocused := m.focusID == node.ID
		delete(m.finished, node.ID)
		m.expired[node.ID] = true
		if wasFocused {
			m.focusAfterRemoval(append([]catalog.Node(nil), m.panes()...), index)
		}
	}
}

func (m Model) rows() []catalog.Node {
	nodes := m.runtime.Catalog.Select(catalog.Scope{Query: m.filter}, false)
	out := make([]catalog.Node, 0, len(nodes))
	hidden := map[catalog.NodeID]bool{}
	for _, n := range nodes {
		if hidden[n.ParentID] {
			hidden[n.ID] = true
			continue
		}
		out = append(out, n)
		if m.collapsed[n.ID] {
			hidden[n.ID] = true
		}
	}
	if m.selected >= len(out) {
		m.selected = max(0, len(out)-1)
	}
	return out
}
func (m Model) panes() []catalog.Node {
	states := map[catalog.Status]bool{catalog.StatusQueued: true, catalog.StatusRunning: true, catalog.StatusDone: true, catalog.StatusError: true, catalog.StatusCancelled: true, catalog.StatusDisconnected: true}
	nodes := m.runtime.Catalog.Select(catalog.Scope{RootID: m.monitorScope, Statuses: states}, false)
	out := nodes[:0]
	for _, n := range nodes {
		if (!n.IsRoot || m.singleAgent == n.ID) && !m.dismissed[n.ID] && !m.expired[n.ID] && (m.singleAgent == "" || m.singleAgent == n.ID) {
			if n.Status != catalog.StatusDone || m.finished[n.ID].IsZero() || m.now.Sub(m.finished[n.ID]) < successRetention {
				out = append(out, n)
			}
		}
	}
	return out
}
func (m *Model) focusIndex(panes []catalog.Node) int {
	for i, n := range panes {
		if n.ID == m.focusID {
			return i
		}
	}
	if len(panes) > 0 {
		m.focusID = panes[0].ID
	}
	return 0
}
func (m *Model) setFocus(panes []catalog.Node, index int) {
	if len(panes) == 0 {
		m.focusID = ""
		return
	}
	index = min(max(0, index), len(panes)-1)
	m.focusID = panes[index].ID
	m.page = index / m.pageSize(len(panes))
	m.scroll = 0
}

func (m Model) View() tea.View {
	if m.width < 40 || m.height < 11 {
		return tea.NewView("primectl needs at least 40×10\nresize the terminal")
	}
	if m.screen == monitorScreen {
		return tea.NewView(m.monitorView())
	}
	return tea.NewView(m.rosterView())
}

func (m Model) rosterView() string {
	var b strings.Builder
	b.WriteString(title.Render("primectl · live RLM roster"))
	b.WriteString("\n")
	if m.filtering {
		b.WriteString("filter: " + m.filter + "▌\n")
	} else if m.filter != "" {
		b.WriteString("filter: " + m.filter + "\n")
	}
	rows := m.rows()
	if len(rows) == 0 {
		b.WriteString("No live Prime sessions found.\n")
	}
	for i, n := range rows {
		prefix := "  "
		if i == m.selected {
			prefix = "> "
		}
		tree := strings.Repeat("  ", n.Depth)
		if !n.IsRoot {
			tree += "└─ "
		}
		line := fmt.Sprintf("%s%s%s  %s  %s", prefix, tree, n.Label, status(n.Status), metadata(n))
		b.WriteString(truncate(line, m.width))
		b.WriteByte('\n')
	}
	if m.lastErr != "" {
		b.WriteString("error: " + truncate(m.lastErr, m.width) + "\n")
	}
	if active, err := m.runtime.LastAttachmentError(); err != nil {
		b.WriteString("attach warning (" + truncate(active, 18) + "): " + truncate(err.Error(), m.width-24) + "\n")
	}
	if m.showHelp {
		b.WriteString(m.help.View(m.keys))
	} else {
		b.WriteString(m.help.View(m.keys))
	}
	return b.String()
}

func (m Model) monitorView() string {
	panes := m.panes()
	cols, rows := grid(m.width, m.height, len(panes))
	per := max(1, cols*rows)
	pages := m.pageCount(len(panes))
	if m.page >= pages {
		m.page = max(0, pages-1)
	}
	start, end := m.page*per, min(len(panes), (m.page+1)*per)
	var b strings.Builder
	b.WriteString(title.Render(fmt.Sprintf("primectl · attach-all · page %d/%d", m.page+1, max(1, pages))))
	b.WriteByte('\n')
	if len(panes) == 0 {
		b.WriteString("No queued, running, or retained child agents.\n")
	}
	cellW := m.width / max(1, cols)
	cellH := max(10, (m.height-1)/max(1, rows))
	focus := m.focusIndex(panes)
	gridRows := make([]string, 0, rows)
	for rowStart := start; rowStart < end; rowStart += cols {
		rowEnd := min(end, rowStart+cols)
		cells := make([]string, 0, rowEnd-rowStart)
		for i := rowStart; i < rowEnd; i++ {
			cells = append(cells, m.pane(panes[i], cellW, cellH, i == focus))
		}
		gridRows = append(gridRows, lipgloss.JoinHorizontal(lipgloss.Top, cells...))
	}
	if len(gridRows) > 0 {
		b.WriteString(lipgloss.JoinVertical(lipgloss.Left, gridRows...))
		b.WriteByte('\n')
	}
	if m.lastErr != "" {
		b.WriteString("error: " + truncate(m.lastErr, m.width))
	}
	return b.String()
}
func (m Model) pane(n catalog.Node, w, h int, focused bool) string {
	head := fmt.Sprintf("%s %s", status(n.Status), n.Label)
	lines := []string{truncate(head, w-2), truncate(n.Recap, w-2), truncate(fmt.Sprintf("%s · %d tok · %d tools", n.Model, n.TokenCount, n.ToolUseCount), w-2)}
	if n.Status == catalog.StatusDone {
		if at := m.finished[n.ID]; !at.IsZero() {
			left := max(0, int(successRetention-m.now.Sub(at)+time.Second-1)/int(time.Second))
			lines = append(lines, fmt.Sprintf("agent finished, closing in %ds…", left))
		}
	}
	if n.Error != "" {
		lines = append(lines, truncate("error: "+n.Error, w-2))
	}
	if err := m.runtime.AttachmentError(n.ActiveSessionID); err != nil {
		lines = append(lines, truncate("attach: "+err.Error(), w-2))
	}
	transcript := m.runtime.Catalog.Transcript(n.ID)
	available := max(0, h-2-len(lines))
	start := max(0, len(transcript)-available)
	if focused {
		start = max(0, start-m.scroll)
	}
	end := min(len(transcript), start+available)
	for _, line := range transcript[start:end] {
		lines = append(lines, truncate(line, w-2))
	}
	for len(lines) < h-2 {
		lines = append(lines, "")
	}
	body := strings.Join(lines[:min(len(lines), h-2)], "\n")
	s := tile
	if focused {
		s = focusedTile
	}
	return s.Width(w - 2).Height(h - 2).Render(body)
}
func (m Model) pageCount(n int) int {
	return (n + m.pageSize(n) - 1) / m.pageSize(n)
}
func (m Model) pageSize(n int) int { c, r := grid(m.width, m.height, n); return max(1, c*r) }
func grid(width, height, n int) (int, int) {
	if width < 40 || height < 10 || n == 0 {
		return 1, 1
	}
	cols := min(max(1, width/40), n)
	rows := min(max(1, (height-1)/10), max(1, (n+cols-1)/cols))
	return cols, rows
}

func (m *Model) clampScroll(panes []catalog.Node) {
	if len(panes) == 0 {
		m.scroll = 0
		return
	}
	_, rows := grid(m.width, m.height, len(panes))
	cellH := max(10, (m.height-1)/max(1, rows))
	focused := panes[m.focusIndex(panes)]
	visible := max(0, cellH-2-3)
	m.scroll = min(max(0, m.scroll), max(0, len(m.runtime.Catalog.Transcript(focused.ID))-visible))
}

var title = lipgloss.NewStyle().Bold(true).Foreground(compat.AdaptiveColor{Light: lipgloss.Color("#264653"), Dark: lipgloss.Color("#8ecae6")})
var tile = lipgloss.NewStyle().Border(lipgloss.RoundedBorder()).BorderForeground(compat.AdaptiveColor{Light: lipgloss.Color("#999999"), Dark: lipgloss.Color("#666666")})
var focusedTile = tile.BorderForeground(compat.AdaptiveColor{Light: lipgloss.Color("#005f73"), Dark: lipgloss.Color("#ffb703")})

func status(s catalog.Status) string { return "[" + string(s) + "]" }
func metadata(n catalog.Node) string {
	return fmt.Sprintf("%s · %s · %s · %dms · %d tok · %d tools", n.Model, n.WorkingDir, truncate(n.Recap, 20), n.DurationMS, n.TokenCount, n.ToolUseCount)
}
func truncate(s string, w int) string { return ansi.TruncateWc(catalog.Sanitize(s), max(1, w), "…") }
func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}
func max(a, b int) int {
	if a > b {
		return a
	}
	return b
}

// StableOrder is exported for golden tests and external renderers.
func StableOrder(nodes []catalog.Node) []catalog.Node {
	out := append([]catalog.Node(nil), nodes...)
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].RootID != out[j].RootID {
			return out[i].RootID < out[j].RootID
		}
		if out[i].Depth != out[j].Depth {
			return out[i].Depth < out[j].Depth
		}
		return out[i].SpawnOrder < out[j].SpawnOrder
	})
	return out
}

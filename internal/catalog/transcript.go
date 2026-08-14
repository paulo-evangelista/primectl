package catalog

import (
	"encoding/json"
	"fmt"
	"strings"
	"unicode/utf8"
)

const (
	MaxTranscriptLines = 500
	MaxTranscriptBytes = 512 << 10
)

// Transcript retains only sanitized rendered lines. Raw tool output, reasoning,
// images, and unsupported blocks are never retained.
type Transcript struct {
	lines []string
	bytes int
}

func (t *Transcript) AppendMessages(messages []json.RawMessage) {
	for _, message := range messages {
		for _, line := range RenderMessage(message) {
			t.Append(line)
		}
	}
}

func (t *Transcript) Append(text string) {
	sanitized := Sanitize(text)
	parts := strings.Split(sanitized, "\n")
	for _, part := range parts {
		t.appendLine(part)
	}
	t.truncate()
}

// AppendDelta extends the current streamed assistant line instead of treating
// each transport chunk as a terminal line. Newlines deliberately start fresh
// lines, so partial output remains readable while retaining the same bounds.
func (t *Transcript) AppendDelta(text string) {
	parts := strings.Split(Sanitize(text), "\n")
	if len(parts) == 0 {
		return
	}
	if len(t.lines) == 0 {
		t.appendLine("")
	}
	t.appendToLast(parts[0])
	for _, part := range parts[1:] {
		t.appendLine(part)
	}
	t.truncate()
}

func (t *Transcript) Lines() []string {
	return append([]string(nil), t.lines...)
}

func (t *Transcript) Text() string { return strings.Join(t.lines, "\n") }
func (t *Transcript) Len() int     { return len(t.lines) }
func (t *Transcript) Bytes() int   { return t.bytes }

func (t *Transcript) appendLine(line string) {
	if len(line) > MaxTranscriptBytes {
		line = validUTF8Tail(line, MaxTranscriptBytes)
	}
	// Clone so a retained short line cannot keep an arbitrarily large source
	// message's backing allocation alive.
	line = strings.Clone(line)
	t.lines = append(t.lines, line)
	t.bytes += len(line)
	if len(t.lines) > 1 {
		t.bytes++
	}
}

func (t *Transcript) appendToLast(value string) {
	if len(t.lines) == 0 {
		t.appendLine(value)
		return
	}
	index := len(t.lines) - 1
	old := t.lines[index]
	line := old + value
	if len(line) > MaxTranscriptBytes {
		line = validUTF8Tail(line, MaxTranscriptBytes)
	}
	line = strings.Clone(line)
	t.lines[index] = line
	t.bytes += len(line) - len(old)
}

func (t *Transcript) truncate() {
	for len(t.lines) > MaxTranscriptLines || t.bytes > MaxTranscriptBytes {
		if len(t.lines) == 0 {
			t.bytes = 0
			return
		}
		removed := len(t.lines[0])
		if len(t.lines) > 1 {
			removed++
		}
		t.lines[0] = ""
		t.lines = t.lines[1:]
		t.bytes -= removed
	}
}

func validUTF8Tail(value string, maximum int) string {
	if len(value) <= maximum {
		return value
	}
	start := len(value) - maximum
	for start < len(value) && !utf8.RuneStart(value[start]) {
		start++
	}
	return strings.Clone(value[start:])
}

// RenderMessage converts Prime's extensible message shape into the deliberately
// compact read-only transcript surface.
func RenderMessage(raw json.RawMessage) []string {
	return renderMessage(raw, nil, nil)
}

// renderMessage allows catalog snapshots to suppress a repeated tool call or
// result with the same Prime toolCallId while keeping the public renderer
// simple for normal transcript tests.
func renderMessage(raw json.RawMessage, keepTool, keepResult func(id, name string) bool) []string {
	var message struct {
		Role       string          `json:"role"`
		Content    json.RawMessage `json:"content"`
		ToolName   string          `json:"toolName"`
		ToolCallID string          `json:"toolCallId"`
		IsError    bool            `json:"isError"`
		CustomType string          `json:"customType"`
	}
	if json.Unmarshal(raw, &message) != nil {
		return []string{"[unsupported message]"}
	}
	switch message.Role {
	case "assistant":
		return renderAssistantContent(message.Content, keepTool)
	case "toolResult":
		name := firstNonEmpty(message.ToolName, "unknown")
		if keepResult != nil && !keepResult(message.ToolCallID, name) {
			return nil
		}
		if message.IsError {
			return []string{fmt.Sprintf("[tool result: %s, error]", Sanitize(name))}
		}
		return []string{fmt.Sprintf("[tool result: %s, collapsed]", Sanitize(name))}
	case "user":
		// Monitor panes intentionally show assistant output and tool activity only.
		return nil
	default:
		kind := firstNonEmpty(message.CustomType, message.Role, "unknown")
		return []string{fmt.Sprintf("[unsupported message: %s]", Sanitize(kind))}
	}
}

func renderAssistantContent(raw json.RawMessage, keepTool func(id, name string) bool) []string {
	var blocks []struct {
		Type     string `json:"type"`
		Text     string `json:"text"`
		Thinking string `json:"thinking"`
		Name     string `json:"name"`
		ID       string `json:"id"`
		MimeType string `json:"mimeType"`
	}
	if json.Unmarshal(raw, &blocks) != nil {
		return []string{"[unsupported assistant content]"}
	}
	var rendered []string
	for _, block := range blocks {
		switch block.Type {
		case "text":
			text := Sanitize(block.Text)
			rendered = append(rendered, strings.Split(text, "\n")...)
		case "thinking":
			rendered = appendCollapsed(rendered, "[reasoning collapsed]")
		case "toolCall":
			name := firstNonEmpty(block.Name, "unknown")
			if keepTool == nil || keepTool(block.ID, name) {
				rendered = append(rendered, fmt.Sprintf("[tool: %s]", Sanitize(name)))
			}
		case "image":
			if block.MimeType == "" {
				rendered = append(rendered, "[image]")
			} else {
				rendered = append(rendered, fmt.Sprintf("[image: %s]", Sanitize(block.MimeType)))
			}
		default:
			kind := firstNonEmpty(block.Type, "unknown")
			rendered = append(rendered, fmt.Sprintf("[unsupported content: %s]", Sanitize(kind)))
		}
	}
	return rendered
}

func appendCollapsed(lines []string, placeholder string) []string {
	if len(lines) == 0 || lines[len(lines)-1] != placeholder {
		return append(lines, placeholder)
	}
	return lines
}

// Sanitize removes terminal escape/control sequences before text enters memory
// or a renderer. Newlines and tabs remain; carriage returns become newlines so
// terminal-overwrite payloads cannot hide prior content.
func Sanitize(value string) string {
	var output strings.Builder
	for index := 0; index < len(value); {
		current := value[index]
		if current == 0x1b {
			index = consumeEscape(value, index)
			continue
		}
		if current == 0x9b {
			index = consumeCSI(value, index+1)
			continue
		}
		if current < 0x20 || current == 0x7f {
			switch current {
			case '\n', '\t':
				output.WriteByte(current)
			case '\r':
				output.WriteByte('\n')
				if index+1 < len(value) && value[index+1] == '\n' {
					index++
				}
			}
			index++
			continue
		}
		runeValue, size := utf8.DecodeRuneInString(value[index:])
		if runeValue == utf8.RuneError && size == 1 {
			output.WriteRune(utf8.RuneError)
			index++
			continue
		}
		output.WriteRune(runeValue)
		index += size
	}
	return output.String()
}

func consumeEscape(value string, index int) int {
	if index+1 >= len(value) {
		return len(value)
	}
	next := value[index+1]
	switch next {
	case '[':
		return consumeCSI(value, index+2)
	case ']', 'P', '^', '_':
		for cursor := index + 2; cursor < len(value); cursor++ {
			if value[cursor] == 0x07 {
				return cursor + 1
			}
			if value[cursor] == 0x1b && cursor+1 < len(value) && value[cursor+1] == '\\' {
				return cursor + 2
			}
		}
		return len(value)
	default:
		return index + 2
	}
}

func consumeCSI(value string, index int) int {
	for index < len(value) {
		if value[index] >= 0x40 && value[index] <= 0x7e {
			return index + 1
		}
		index++
	}
	return len(value)
}

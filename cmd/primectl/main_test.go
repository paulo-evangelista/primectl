package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"testing"

	"github.com/paulo-evangelista/primectl/internal/app"
	"github.com/paulo-evangelista/primectl/internal/catalog"
	"github.com/paulo-evangelista/primectl/internal/daemon"
)

func TestVersionAndGlobalFlagParsing(t *testing.T) {
	var out, err bytes.Buffer
	if code := run([]string{"--socket", "/tmp/prime.sock", "version"}, &out, &err); code != 0 || out.String() != "v0.1.0\n" {
		t.Fatalf("version: code=%d out=%q err=%q", code, out.String(), err.String())
	}
	out.Reset()
	err.Reset()
	if code := run([]string{"--version"}, &out, &err); code != 0 || out.String() != "v0.1.0\n" {
		t.Fatalf("--version: code=%d out=%q err=%q", code, out.String(), err.String())
	}
	o, rest, parseErr := parse([]string{"attach-all", "--root", "root", "--prime-bin=/bin/prime"})
	if parseErr != nil || o.primeBin != "/bin/prime" || len(rest) != 3 {
		t.Fatalf("parse: %#v %#v %v", o, rest, parseErr)
	}
}

func TestDirectAttachFakePrimeForwardsSocketAndPreservesExit(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "primectl-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	socket := filepath.Join(dir, "daemon.sock")
	argsFile := filepath.Join(dir, "args")
	listener, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	done := make(chan error, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			done <- err
			return
		}
		defer conn.Close()
		encoder := json.NewEncoder(conn)
		if err := encoder.Encode(map[string]any{"type": "daemon_hello", "protocol": map[string]any{"name": "prime-agent.daemon", "version": 7}, "schemaRevision": 16, "serverCapabilities": []string{"attach_snapshot", "event_sequence", "slim_attach", "chunked_snapshot"}}); err != nil {
			done <- err
			return
		}
		var command struct {
			ID      string `json:"id"`
			Command struct {
				Type string `json:"type"`
			} `json:"command"`
		}
		if err := json.NewDecoder(bufio.NewReader(conn)).Decode(&command); err != nil {
			done <- err
			return
		}
		done <- encoder.Encode(map[string]any{"type": "response", "id": command.ID, "command": command.Command.Type, "success": true, "data": map[string]any{"sessions": []any{map[string]any{"id": "active", "sessionId": "stable", "activeSessionId": "active", "sessionName": "chosen", "runtimeKind": "interactive", "rlmDepth": 0}}}})
	}()
	prime := filepath.Join(dir, "prime-agent")
	script := "#!/bin/sh\nif [ \"$1\" = status ]; then\n  printf '%s\\n' '" + `[{"socketPath":"` + socket + `","isDefault":true}]` + "'\n  exit 0\nfi\nprintf '%s\\n' \"$@\" > \"" + argsFile + "\"\nexit 7\n"
	if err := os.WriteFile(prime, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	var stdout, stderr bytes.Buffer
	if code := directAttach(context.Background(), app.Options{PrimeBin: prime, Socket: socket}, []string{"chosen"}, &stdout, &stderr); code != 7 {
		t.Fatalf("exit code=%d stderr=%s", code, stderr.String())
	}
	want := "attach\nactive\n--daemon-socket\n" + socket + "\n"
	got, err := os.ReadFile(argsFile)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != want {
		t.Fatalf("fake prime args=%q want=%q", got, want)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestAttachAllStartsMonitorForGlobalAndRootScopes(t *testing.T) {
	c := catalog.New()
	root := daemon.SessionSummary{ID: "r", SessionID: "root", ActiveSessionID: "active", RuntimeKind: "interactive", RLMDepth: 0}
	c.ApplySessions([]daemon.SessionSummary{root})
	r := &app.Runtime{Catalog: c}
	global, err := configureTUI(r, true, "")
	if err != nil || !global.Monitoring() || global.MonitorScope() != "" {
		t.Fatalf("global attach-all mode: monitor=%v scope=%q err=%v", global.Monitoring(), global.MonitorScope(), err)
	}
	rooted, err := configureTUI(r, true, "root")
	if err != nil || !rooted.Monitoring() || rooted.MonitorScope() != catalog.SessionNodeID("root") {
		t.Fatalf("root attach-all mode: monitor=%v scope=%q err=%v", rooted.Monitoring(), rooted.MonitorScope(), err)
	}
	roster, err := configureTUI(r, false, "")
	if err != nil || roster.Monitoring() {
		t.Fatalf("default roster mode: monitor=%v err=%v", roster.Monitoring(), err)
	}
}

func TestDuplicateSelectorIsDiagnostic(t *testing.T) {
	c := catalog.New()
	root := daemon.SessionSummary{ID: "r", SessionID: "r", ActiveSessionID: "r", RuntimeKind: "interactive", RLMDepth: 0}
	c.ApplySessions([]daemon.SessionSummary{root})
	c.ApplySnapshot(daemon.Snapshot{ActiveSessionID: "r", Summary: root, Children: []daemon.ChildSnapshot{{ID: "one", Label: "same", Status: daemon.ChildRunning}, {ID: "two", Label: "same", Status: daemon.ChildRunning}}})
	if _, err := selectNode(c, "same"); err == nil {
		t.Fatal("duplicate label should be rejected")
	}
}

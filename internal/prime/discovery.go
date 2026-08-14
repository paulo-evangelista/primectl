// Package prime resolves the Prime Agent executable and daemon endpoint.
package prime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"strings"
)

const DefaultBinaryName = "prime-agent"

// Options is the library boundary for the global --prime-bin and --socket
// flags. An explicit socket wins over the daemon marked as default by Prime.
type Options struct {
	PrimeBin string
	Socket   string
}

// DaemonStatus is one entry returned by `prime-agent status --json`. Unknown
// fields are intentionally ignored so additive Prime releases remain usable.
type DaemonStatus struct {
	SocketPath        string `json:"socketPath"`
	PID               int    `json:"pid"`
	Version           string `json:"version"`
	ProtocolVersion   int    `json:"protocolVersion"`
	SchemaID          string `json:"schemaId"`
	BuildID           string `json:"buildId"`
	ExecutablePath    string `json:"executablePath"`
	PIDSource         string `json:"pidSource"`
	SessionCount      int    `json:"sessionCount"`
	Status            string `json:"status"`
	IsDefault         bool   `json:"isDefault"`
	HasTrackedWorkers bool   `json:"hasTrackedWorkers"`
}

// Endpoint contains everything later CLI/TUI layers need to open the daemon or
// hand a session back to the real Prime UI.
type Endpoint struct {
	PrimeBin string
	Socket   string
	Daemon   *DaemonStatus
}

type lookPathFunc func(string) (string, error)
type statusFunc func(context.Context, string) ([]byte, error)

// Resolver permits narrow tests without mutating PATH or starting Prime.
type Resolver struct {
	lookPath lookPathFunc
	status   statusFunc
}

func NewResolver() *Resolver {
	return &Resolver{
		lookPath: exec.LookPath,
		status: func(ctx context.Context, binary string) ([]byte, error) {
			command := exec.CommandContext(ctx, binary, "status", "--json")
			output, err := command.CombinedOutput()
			if err != nil {
				detail := strings.TrimSpace(string(output))
				if detail == "" {
					detail = err.Error()
				}
				return nil, fmt.Errorf("run %q status --json: %s", binary, detail)
			}
			return output, nil
		},
	}
}

// Resolve discovers Prime, parses its status inventory, and chooses either the
// explicit socket or the single daemon marked isDefault.
func Resolve(ctx context.Context, options Options) (Endpoint, error) {
	return NewResolver().Resolve(ctx, options)
}

func (r *Resolver) Resolve(ctx context.Context, options Options) (Endpoint, error) {
	if r == nil || r.lookPath == nil || r.status == nil {
		return Endpoint{}, errors.New("prime resolver is not configured")
	}

	binaryName := strings.TrimSpace(options.PrimeBin)
	if binaryName == "" {
		binaryName = DefaultBinaryName
	}
	binary, err := r.lookPath(binaryName)
	if err != nil {
		flag := ""
		if options.PrimeBin == "" {
			flag = " or pass --prime-bin"
		}
		return Endpoint{}, fmt.Errorf("find Prime Agent executable %q in PATH%s: %w", binaryName, flag, err)
	}

	output, err := r.status(ctx, binary)
	if err != nil {
		return Endpoint{}, fmt.Errorf("inspect Prime Agent daemons: %w", err)
	}
	statuses, err := ParseStatus(output)
	if err != nil {
		return Endpoint{}, err
	}

	if socket := strings.TrimSpace(options.Socket); socket != "" {
		endpoint := Endpoint{PrimeBin: binary, Socket: socket}
		for index := range statuses {
			if statuses[index].SocketPath == socket {
				endpoint.Daemon = &statuses[index]
				break
			}
		}
		return endpoint, nil
	}

	var selected *DaemonStatus
	for index := range statuses {
		if !statuses[index].IsDefault {
			continue
		}
		if selected != nil {
			return Endpoint{}, errors.New("Prime Agent reported more than one default daemon; pass --socket explicitly")
		}
		selected = &statuses[index]
	}
	if selected == nil {
		return Endpoint{}, errors.New("Prime Agent has no default daemon; start Prime Agent or pass --socket explicitly")
	}
	if strings.TrimSpace(selected.SocketPath) == "" {
		return Endpoint{}, errors.New("Prime Agent default daemon returned an empty socket path")
	}
	return Endpoint{PrimeBin: binary, Socket: selected.SocketPath, Daemon: selected}, nil
}

func ParseStatus(data []byte) ([]DaemonStatus, error) {
	var statuses []DaemonStatus
	if err := json.Unmarshal(data, &statuses); err != nil {
		return nil, fmt.Errorf("parse `prime-agent status --json`: %w", err)
	}
	return statuses, nil
}

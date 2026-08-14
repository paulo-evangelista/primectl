package prime

import (
	"context"
	"errors"
	"strings"
	"testing"
)

func TestResolverSelectsDefaultDaemon(t *testing.T) {
	r := &Resolver{
		lookPath: func(name string) (string, error) {
			if name != DefaultBinaryName {
				t.Fatalf("looked up %q", name)
			}
			return "/opt/prime-agent", nil
		},
		status: func(_ context.Context, binary string) ([]byte, error) {
			if binary != "/opt/prime-agent" {
				t.Fatalf("ran %q", binary)
			}
			return []byte(`[
				{"socketPath":"/tmp/old.sock","isDefault":false},
				{"socketPath":"/tmp/current.sock","isDefault":true,"futureField":true}
			]`), nil
		},
	}

	endpoint, err := r.Resolve(context.Background(), Options{})
	if err != nil {
		t.Fatal(err)
	}
	if endpoint.PrimeBin != "/opt/prime-agent" || endpoint.Socket != "/tmp/current.sock" {
		t.Fatalf("unexpected endpoint: %#v", endpoint)
	}
}

func TestResolverPlumbsExplicitOverrides(t *testing.T) {
	r := &Resolver{
		lookPath: func(name string) (string, error) { return name, nil },
		status:   func(context.Context, string) ([]byte, error) { return []byte(`[]`), nil },
	}

	endpoint, err := r.Resolve(context.Background(), Options{
		PrimeBin: "/custom/prime",
		Socket:   "/custom/daemon.sock",
	})
	if err != nil {
		t.Fatal(err)
	}
	if endpoint.PrimeBin != "/custom/prime" || endpoint.Socket != "/custom/daemon.sock" {
		t.Fatalf("unexpected endpoint: %#v", endpoint)
	}
}

func TestResolverRequiresDefaultWithoutSocketOverride(t *testing.T) {
	r := &Resolver{
		lookPath: func(name string) (string, error) { return name, nil },
		status:   func(context.Context, string) ([]byte, error) { return []byte(`[]`), nil },
	}

	_, err := r.Resolve(context.Background(), Options{})
	if err == nil || !strings.Contains(err.Error(), "no default daemon") {
		t.Fatalf("expected actionable default-daemon error, got %v", err)
	}
}

func TestResolverReportsMissingExecutable(t *testing.T) {
	r := &Resolver{
		lookPath: func(string) (string, error) { return "", errors.New("not found") },
		status:   func(context.Context, string) ([]byte, error) { return nil, nil },
	}

	_, err := r.Resolve(context.Background(), Options{})
	if err == nil || !strings.Contains(err.Error(), "--prime-bin") {
		t.Fatalf("expected --prime-bin hint, got %v", err)
	}
}

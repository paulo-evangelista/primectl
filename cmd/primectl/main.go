// primectl is a read-only observer for Prime Agent's RLM hierarchy.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"

	tea "charm.land/bubbletea/v2"
	"github.com/paulo-evangelista/primectl/internal/app"
	"github.com/paulo-evangelista/primectl/internal/catalog"
	"github.com/paulo-evangelista/primectl/internal/daemon"
	"github.com/paulo-evangelista/primectl/internal/prime"
	"github.com/paulo-evangelista/primectl/internal/tui"
)

// version is set by release builds with -ldflags. Keep the first-release value
// here so source builds and development installs report a useful version too.
var version = "v0.1.0"

func main() { os.Exit(run(os.Args[1:], os.Stdout, os.Stderr)) }

func run(args []string, stdout, stderr io.Writer) int {
	opts, rest, err := parse(args)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}
	if len(rest) > 0 && (rest[0] == "version" || rest[0] == "--version") {
		fmt.Fprintln(stdout, version)
		return 0
	}
	debug, err := openDebug(opts.debugLog)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}
	if debug != nil {
		defer debug.Close()
	}
	options := app.Options{PrimeBin: opts.primeBin, Socket: opts.socket}
	if debug != nil {
		options.DebugLog = debug
	}
	ctx := context.Background()
	if len(rest) > 0 && rest[0] == "attach" {
		return directAttach(ctx, options, rest[1:], stdout, stderr)
	}
	if len(rest) > 0 && rest[0] != "attach-all" {
		fmt.Fprintf(stderr, "unknown command %q\n", rest[0])
		return 2
	}
	if len(rest) > 0 && rest[0] == "attach-all" {
		root, err := attachAllRoot(rest[1:])
		if err != nil {
			fmt.Fprintln(stderr, err)
			return 2
		}
		return openTUI(ctx, options, true, root, stderr)
	}
	return openTUI(ctx, options, false, "", stderr)
}

type cliOptions struct{ primeBin, socket, debugLog string }

// parse accepts global flags both before and after a subcommand, which keeps
// direct attach useful in shell aliases without changing its positional form.
func parse(args []string) (cliOptions, []string, error) {
	var o cliOptions
	var rest []string
	for i := 0; i < len(args); i++ {
		a := args[i]
		switch {
		case a == "--prime-bin":
			i++
			if i >= len(args) {
				return o, nil, errors.New("--prime-bin requires a path")
			}
			o.primeBin = args[i]
		case strings.HasPrefix(a, "--prime-bin="):
			o.primeBin = strings.TrimPrefix(a, "--prime-bin=")
		case a == "--socket":
			i++
			if i >= len(args) {
				return o, nil, errors.New("--socket requires a path")
			}
			o.socket = args[i]
		case strings.HasPrefix(a, "--socket="):
			o.socket = strings.TrimPrefix(a, "--socket=")
		case a == "--debug-log":
			i++
			if i >= len(args) {
				return o, nil, errors.New("--debug-log requires a path")
			}
			o.debugLog = args[i]
		case strings.HasPrefix(a, "--debug-log="):
			o.debugLog = strings.TrimPrefix(a, "--debug-log=")
		case a == "--root" || strings.HasPrefix(a, "--root="):
			rest = append(rest, a)
			if a == "--root" {
				i++
				if i >= len(args) {
					return o, nil, errors.New("--root requires a selector")
				}
				rest = append(rest, args[i])
			}
		case a == "--version":
			rest = append(rest, a)
		case strings.HasPrefix(a, "-"):
			return o, nil, fmt.Errorf("unknown flag %s", a)
		default:
			rest = append(rest, a)
		}
	}
	return o, rest, nil
}
func openDebug(path string) (*os.File, error) {
	if path == "" {
		return nil, nil
	}
	return os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
}
func attachAllRoot(args []string) (string, error) {
	fs := flag.NewFlagSet("attach-all", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	root := fs.String("root", "", "root selector")
	if err := fs.Parse(args); err != nil {
		return "", err
	}
	if fs.NArg() != 0 {
		return "", errors.New("attach-all accepts only --root <selector>")
	}
	return *root, nil
}

func openTUI(ctx context.Context, options app.Options, startMonitor bool, rootSelector string, stderr io.Writer) int {
	// A root selector must be resolved from the initial catalog before a
	// watcher is attached, while roster/global monitor both watch all roots.
	options.WatchAll = rootSelector == ""
	runtime, err := app.Open(ctx, options)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	defer runtime.Close()
	model, err := configureTUI(runtime, startMonitor, rootSelector)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}
	program := tea.NewProgram(model)
	if _, err := program.Run(); err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	return 0
}

func configureTUI(runtime *app.Runtime, startMonitor bool, rootSelector string) (tui.Model, error) {
	model := tui.New(runtime)
	if rootSelector != "" {
		node, err := selectNode(runtime.Catalog, rootSelector)
		if err != nil {
			return model, err
		}
		model.StartMonitor(node.RootID)
		runtime.SetWatchScope(node.RootID)
	} else if startMonitor {
		model.StartMonitor("")
		runtime.SetWatchAll()
	}
	return model, nil
}

func directAttach(ctx context.Context, options app.Options, args []string, stdout, stderr io.Writer) int {
	if len(args) != 1 {
		fmt.Fprintln(stderr, "usage: primectl attach <selector>")
		return 2
	}
	endpoint, err := prime.Resolve(ctx, prime.Options{PrimeBin: options.PrimeBin, Socket: options.Socket})
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	client, err := daemon.NewClient(daemon.Options{SocketPath: endpoint.Socket})
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	defer client.Close()
	if err := client.Connect(ctx); err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	sessions, err := client.List(ctx)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	c := catalog.New()
	c.ApplySessions(sessions)
	selected, err := selectNode(c, args[0])
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}
	if selected.ActiveSessionID == "" {
		fmt.Fprintf(stderr, "%q is queued and has no active session yet\n", args[0])
		return 1
	}
	// Explicitly release our read-only socket before handing terminal control to Prime.
	_ = client.Close()
	attachArgs := []string{"attach", selected.ActiveSessionID}
	if options.Socket != "" {
		// Prime 0.7.2 exposes its daemon override as --daemon-socket. This
		// maps primectl's own --socket flag without letting a direct handoff
		// fall back to a different default daemon.
		attachArgs = append(attachArgs, "--daemon-socket", endpoint.Socket)
	}
	cmd := exec.Command(endpoint.PrimeBin, attachArgs...)
	cmd.Stdin, cmd.Stdout, cmd.Stderr = os.Stdin, stdout, stderr
	if err := cmd.Run(); err != nil {
		var exit *exec.ExitError
		if errors.As(err, &exit) {
			return exit.ExitCode()
		}
		fmt.Fprintln(stderr, err)
		return 1
	}
	return 0
}

func selectNode(c *catalog.Catalog, selector string) (catalog.Node, error) {
	selector = strings.TrimSpace(selector)
	var exact []catalog.Node
	for _, n := range c.Select(catalog.Scope{}, false) {
		if n.StableID == selector || n.ActiveSessionID == selector || n.SessionID == selector || n.Name == selector || n.Label == selector {
			exact = append(exact, n)
		}
	}
	if len(exact) == 1 {
		return exact[0], nil
	}
	if len(exact) == 0 {
		return catalog.Node{}, fmt.Errorf("no agent matches %q", selector)
	}
	ids := make([]string, len(exact))
	for i, n := range exact {
		ids[i] = n.StableID
	}
	return catalog.Node{}, fmt.Errorf("selector %q is ambiguous; use a stable ID: %s", selector, strings.Join(ids, ", "))
}

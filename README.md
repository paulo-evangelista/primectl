# primectl

`primectl` is a read-only mission-control client for Prime Agent's RLM agent
hierarchy. The v0.1 foundation targets Prime Agent 0.7.2's
`prime-agent.daemon` protocol 7 and schema revision 16 or newer.

## Commands

Run `primectl` for the live hierarchical roster.

- `primectl attach <selector>` hands the matching active session to Prime's UI.
- `primectl attach-all [--root <selector>]` opens the native monitor grid.
- `primectl version` (or `primectl --version`) reports the release version.
- `--prime-bin <path>`, `--socket <path>`, and `--debug-log <path>` are global
  flags and may be placed before or after a subcommand.

The client sends only `list`, `attach`, and `detach` daemon commands. It never
starts, stops, prompts, steers, deletes, or otherwise modifies an agent. It
persists no session data and emits no runtime telemetry.

### Keyboard controls

In the roster, use `Enter` to open Prime's real attach UI, `v` for the native
single-agent monitor, `a` for the selected root's monitor, `A` for the global
monitor, `/` to filter, `?` for help, and `q` to quit. The monitor uses
`Tab`/`Shift-Tab` to focus panes, `[`/`]` to change pages, normal scrolling
keys in the focused transcript, `Enter` to open Prime's attach UI, `Esc` to
return to the roster, and `x` to dismiss retained failed/cancelled panes.

## Install and release

Install the npm launcher with `npm install -g primectl`. It uses exact-version
optional packages for macOS/Linux on arm64/x64 and has no JavaScript runtime
dependencies. Unsupported OS/CPU combinations and disabled/missing optional
dependencies produce an actionable error.

Native release archives and SHA256SUMS are attached to GitHub Releases. See
[release instructions](docs/releasing.md) for the `@primectl` scope and trusted
publisher prerequisite, local packaging checks, and the tag-driven release
workflow.

Licensed under the [MIT License](LICENSE).

# Releasing primectl

`v0.1.0` is the first release. Releases require Go 1.25 or newer, Node 22.14.0
or newer, and npm CLI 11.5.1 or newer. The release workflow uses Node 24 and
publishes four static (`CGO_ENABLED=0`) native binaries: darwin-arm64,
darwin-x64, linux-arm64, and linux-x64.

Before creating the first `v*` tag, create and control the public `@primectl`
npm scope, and configure GitHub Actions as the trusted publisher for each of
the five packages. Enter `release.yml` exactly as the workflow filename (not
the `.github/workflows/` path), and use repository
`paulo-evangelista/primectl`. The release workflow relies on npm OIDC trusted
publishing (`--provenance`); it deliberately does not use an npm token. For
trusted publishers created after May 20, 2026, explicitly select `npm publish`
as an allowed action before tagging.

Run these local, non-publishing checks:

```sh
./scripts/build-release.sh
./scripts/npm-smoke.sh
```

The build stages npm packages under `dist/npm`, release archives under
`dist/release`, and checksums in `dist/release/SHA256SUMS`. All outputs are
ignored. On a `v*` push, GitHub Actions publishes the four platform packages,
then the `primectl` launcher, and attaches the native archives and SHA256SUMS
to the GitHub Release.

The launcher has no runtime JavaScript dependencies. It selects the exact
optional native package for the current supported OS/CPU, passes all arguments
and terminal streams through, and reports unsupported platforms or missing
optional packages with a reinstall-oriented error.

# Release Process

## Automatic Releases with release-plz

Releases are managed by [release-plz](https://release-plz.dev/), split into two GitHub Actions workflows:

- **`.github/workflows/prepare-release.yml`** — Creates or updates the release PR when manually dispatched from `main`.
- **`.github/workflows/publish-release.yml`** — Publishes crates and npm packages when the release PR is merged.

### How it works

1. A maintainer manually dispatches the **Prepare Release** workflow from `main`, which runs `release-plz release-pr`.
2. release-plz compares the workspace version in `Cargo.toml` against what's published on crates.io. If they differ, it creates (or updates) a PR titled `chore: [medium] release v<version>` (configured via `pr_name` in `release-plz.toml`) with changelog entries.
3. A follow-up job builds the WASM package, bumps the npm version in `package.json`, and pushes a commit to the release PR.
4. When the release PR is merged, the release workflow runs `release-plz release`, which publishes all crates to crates.io and npm packages to the npm registry.

### Version progression

After the initial `1.0.0-rc.1` release, the flow is:

1. release-plz automatically creates PRs proposing the next version bump (e.g. `1.0.0-rc.2`).
2. Merging these PRs triggers publication of the new RC.
3. To move from RC to a stable release (e.g. `1.0.0`), manually update the version in `[workspace.package]` and `[workspace.dependencies]` in the root `Cargo.toml` to the desired version in one of these release PRs before merging.

### Choosing the version

release-plz picks the next version from the commits since the last release and from [cargo-semver-checks](https://github.com/obi1kenobi/cargo-semver-checks). A commit marked as breaking (`!`) or a breaking API change gives a major bump. All crates share one version, so one breaking change in any crate bumps all of them.

To release another version, set the **version** input when you dispatch **Prepare Release** (e.g. `1.5.0`). After release-plz opens the release PR, the workflow runs `tools/set-release-version.sh`. The script changes the workspace version, the `=x.y.z` pins of the workspace crates, `Cargo.lock` and the new changelog headings, and the workflow commits the result to the release PR. Then `tools/set-release-pr-version.sh` sets the version in the PR title and summary, and the npm job uses the new version.

If you release a minor or patch version that has breaking changes, write them in a `### ⚠️ Breaking changes` section under `## [Unreleased]` in the changelog of each affected crate before you dispatch the workflow. release-plz keeps that section in the new version's changelog, which also becomes the GitHub release notes.

If you dispatch **Prepare Release** again while the release PR is open, release-plz sets its own version again, so give the **version** input again.

## Unified Workspace Versioning

All crates in the workspace share a single version, defined once in the root `Cargo.toml`:

```toml
[workspace.package]
version = "1.0.0-rc.1"
```

Each member crate inherits it with `version.workspace = true` instead of hardcoding its own version.

Internal dependencies use exact version pinning (`=1.0.0-rc.1`) so that each crate can only be used with the matching version of every other crate in the workspace.

## NPM Packages

The npm package `lumina-node` follows the same version as the Rust crate `lumina-node-wasm`. The release workflow automatically extracts the version from Cargo and applies it to `package.json`.

For pre-release versions (e.g. `1.0.0-rc.1`), npm publish uses `--tag rc` so that `npm install lumina-node` continues to install the last stable release. Users opt into the RC with `npm install lumina-node@rc` or `npm install lumina-node@1.0.0-rc.1`.

## UniFFI (iOS/Android) — Discontinued

iOS and Android build automation has been removed. The only production consumer (Leap wallet) is
sunsetting on May 28, 2026, and no other production consumers were identified. The `node-uniffi`
crate remains in the repository but the builds will be removed in future versions.

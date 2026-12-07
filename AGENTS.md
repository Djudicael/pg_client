# Repository agent guidance

This file applies to every coding agent working in this repository, regardless of vendor or model.

## Environment

- Run all Rust, build, test, lint, formatting, dependency, audit, and fuzz commands in WSL 2. Do not execute them with Windows-native Rust tooling.
- From Windows, invoke commands with `wsl.exe bash -lc 'cd /mnt/d/dev/wasi_pg_client && <command>'`.
- Keep source edits portable across Windows and Linux. Do not introduce machine-specific absolute paths into committed files.

## Dependency updates

- Read and follow `.agents/skills/update-rust-dependencies/SKILL.md` before auditing or changing dependencies.
- Preserve the workspace MSRV declared by `workspace.package.rust-version` unless the user explicitly approves changing it.
- Treat both WASI Preview 2 (`wasm32-wasip2`) and WASI Preview 3 (`wasm32-wasip3`) compatibility as release requirements.
- Prefer workspace-managed dependency declarations when a dependency is shared by multiple members.
- Update `Cargo.lock` with the manifests and never edit the lockfile manually.
- Separate routine compatible upgrades from breaking major-version or backend replacements; explain migrations and compatibility tradeoffs.
- Do not overwrite unrelated user changes. The working tree may already be dirty.

## Documentation updates

- Read and follow `.agents/skills/refresh-project-documentation/SKILL.md` after version, MSRV, dependency, API, feature, workflow, or release changes.
- Treat manifests, CI configuration, public source, and tests as sources of truth over prose.
- Update maintained documentation such as the README and current setup/release guides. Do not rewrite historical plans or changelog entries merely because they contain older values.

## Required validation

Run the checks selected by the dependency-update skill in WSL. At minimum, validate formatting, workspace compilation, library tests with all features, the WASI targets (`wasm32-wasip2` and `wasm32-wasip3`), and dependency policy. Report commands that could not run and why.

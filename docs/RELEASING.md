# Releasing

The six crates are released together, with one version: `bloom-fs-store-derive`, `bloom-fs-store`, `bloom-fs-core` and `bloom-fs-server` (in `server/`), `bloom-fs-fuse-backend` and `bloom-fs` (in `client/`). A release is a git tag `v<version>`; pushing it runs `.github/workflows/release.yml`.

## Commit messages

Commits follow [Conventional Commits](https://www.conventionalcommits.org): `type(scope): summary`, with `type` one of `feat`, `fix`, `perf`, `refactor`, `docs`, `test`, `build`, `ci`, `chore`. `feat!:` (or a `BREAKING CHANGE:` footer) marks a breaking change. The changelog is generated from them by [git-cliff](https://git-cliff.org) (`cliff.toml`): `feat` goes under Added, `fix` under Fixed, and so on; a message that does not follow the convention is listed under Other.

## Steps

1. **Version.** Set the new version in the 7 places that carry it (the release refuses to start if one differs):
   - `server/Cargo.toml`: `[workspace.package] version`, and the `version` of `bloom-fs-store-derive`, `bloom-fs-store` and `bloom-fs-core` in `[workspace.dependencies]`;
   - `client/Cargo.toml`: `[workspace.package] version`;
   - `client/vendor/fuse-backend-rs/Cargo.toml`: `version`;
   - `client/grpc-fs/Cargo.toml`: the `version` of the `bloom-fs-fuse-backend` dependency.

   Then `cargo build` in `server/` and `client/` to update the lock files.
2. **Changelog.** `git cliff --tag v<version> -o CHANGELOG.md`, read it, fix wording in commit messages if needed (or edit the file).
3. **Commit** both: `chore(release): v<version>` (git-cliff leaves this commit out of the changelog).
4. **Tag and push**: `git tag v<version> && git push origin main v<version>`.

## What the workflow does

1. Checks that the tag matches the version of every crate and of their dependencies on each other, and that `CHANGELOG.md` has a section for it.
2. Runs the whole CI (`ci.yml`).
3. Publishes to crates.io in dependency order, waiting for each crate to reach the index before the next one. A crate already published at that version is skipped, so a failed run can be re-run.
4. Builds the Linux binaries (`.github/workflows/binaries.yml`) for x86_64 and aarch64, each on a runner of its architecture: for glibc (`bloom-server` for glibc 2.35 or newer, a static `bloom`) and for musl (both static, started in an Alpine container). `bloom` ships without its debug info (`strip --strip-debug`), the server as built. "Run workflow" on `Binaries` builds them without a release, to try a change.
5. Creates the GitHub release with those binaries and the version's section of the changelog as its notes.

It needs the repository secret `CARGO_REGISTRY_TOKEN`: a crates.io API token allowed to publish the six crates. Its crate scopes must name both `bloom-fs` and `bloom-fs-*`: the pattern `bloom-fs-*` alone does not cover `bloom-fs`, and the run then stops after the five other crates.

A version on crates.io can never be changed or deleted, only yanked (`cargo yank`): new projects stop picking it, existing lock files still download it. Fix a bad release with a new version.

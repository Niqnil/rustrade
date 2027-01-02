# Contributing to rustrade

Thank you for your interest in contributing to rustrade!

## Prerequisites

Rust, installed with [rustup](https://rustup.rs). `rust-toolchain.toml` pins an exact stable release
with clippy and rustfmt. rustup installs it on first use in the repository, or run `rustup toolchain
install` there. You then build and lint with the same compiler as CI, so a new Rust release cannot
fail CI with lints you never saw. Dependabot proposes each new release as a PR, which fixes any
lints it adds. The MSRV, the oldest compiler users may build with, is `1.95` (`rust-version` in
`Cargo.toml`). CI checks that the workspace still builds with it. A change that needs a newer
compiler raises `rust-version` in the same PR, updates the version named here and in the README,
and says so in the CHANGELOG.

**New dependency releases wait a week.** `.cargo/config.toml` sets a 7-day minimum publish age,
so with the pinned toolchain `cargo update` skips any crates.io release younger than that, and
Dependabot holds back its version updates for as long. Most malicious releases are found and
yanked within hours. Dependabot's cargo runs read that file too, so a crate's security update
waits until the fix is 7 days old. GitHub still raises the alert at once. An exact (`=`)
requirement on a release younger than 7 days makes `cargo update` fail with "is too new". The
window protects this workspace only: the published crates are libraries, so a dependent resolves
their dependencies itself, from our `Cargo.toml` requirements, ignoring our `Cargo.lock`. The
README's "Dependency Security" section tells users how to set the window for themselves.

To take a younger release on purpose, usually a security fix:

1. Confirm the advisory is real (RustSec or the GitHub Advisory Database). A fake advisory is the
   easiest way past the window.
2. Pick the lowest version that fixes it, not the newest: a malicious release can follow a genuine
   fix within hours. Review it.
3. Run `CARGO_RESOLVER_INCOMPATIBLE_PUBLISH_AGE=allow cargo update -p <crate> --precise <version>`.
4. Raise the requirement in `Cargo.toml` to that version. Otherwise the next bare `cargo update`
   inside the 7 days quietly downgrades the crate again, printing only a "Downgrading" line. A
   transitive crate has no requirement to raise, so until its release ages, update other crates
   with `cargo update -p <crate>` rather than a bare `cargo update`, and check `Cargo.lock`'s diff
   for downgrades. CI's `cargo audit` flags a downgrade back to a version with an advisory.

**Linux contributors also need the [mold](https://github.com/rui314/mold) linker.**
`.cargo/config.toml` sets `-fuse-ld=mold` unconditionally for
`x86_64-unknown-linux-gnu`, so without it every link fails:

```bash
sudo apt install mold        # Debian/Ubuntu
```

mold is used because this workspace links large binaries against several exchange
SDKs at once, where the default linker is markedly slower. macOS and Windows are
unaffected — the flag is scoped to the Linux GNU target.

That same target also sets `-C split-debuginfo=unpacked`, which writes DWARF to `.dwo`
sidecar files next to the object files instead of into the linked binary. With full debug
info, debug builds here are dominated by `.debug_str` — monomorphised type names. The examples that
instantiate the stream machinery across every exchange once came within a few percent of
the 4 GiB ceiling on a 32-bit relocation, and one crossed it and failed to link. Since the
market stream's reconnect chain was type-erased they carry about a twentieth of that.
Splitting the debug info keeps the binaries smaller and that ceiling out of reach. The
visible cost is a `target/` directory holding thousands of `.dwo` files; `cargo clean`
clears them with everything else.

Debug builds carry line tables only (`[profile.dev]` in `Cargo.toml`), which keep file and line
numbers in backtraces, though some frames name a function without its module path. A debugger
needs full debug info to show variables, arguments and types. To build a test binary that has it:

```bash
CARGO_PROFILE_DEV_DEBUG=full cargo test -p rustrade-execution --all-features --lib --no-run
```

It rebuilds the dependencies too, as the setting applies to them, and prints the binary's path.

## Branching Strategy

| Branch | Purpose |
|--------|---------|
| `main` | Stable release branch. |
| `develop` | Integration and testing. All feature PRs target this branch. |
| `<type>/*` | Your branches, named by the kind of change: `feature/`, `fix/`, `docs/`, `chore/`, `refactor/`, `perf/` or `test/`. Branch off `develop`. |
| `release/*` | Release-prep branches (version bump + changelog finalize). Branch off `develop`. |

### Workflow

1. **Branch off `develop`:**
   ```bash
   git checkout develop
   git pull origin develop
   git checkout -b feature/my-feature
   ```

2. **Make your changes** and commit them. Messages follow [Conventional
   Commits](https://www.conventionalcommits.org): `type(scope): Subject`, where the type is `feat`,
   `fix`, `docs`, `chore`, `refactor`, `perf`, `test`, `style`, `build`, `ci` or `deps`, and the
   scope is the crate or area, e.g. `fix(execution): Reject a zero-quantity order before sending
   it`. A breaking change adds `!` after the scope and says what breaks in the body.

3. **Open a PR to `develop`** (not `main`).

4. **CI checks run automatically** (fmt, clippy, tests).

5. **After review and merge**, maintainers will periodically promote `develop` → `main` after validation.

## Pre-commit Hooks (Optional)

This repo provides optional git hooks. They're not required—CI enforces the same checks—but they catch issues before push. Set them up once after cloning:

```bash
git config core.hooksPath .githooks
```

The pre-commit hook runs:
- `cargo fmt --all -- --check`
- `cargo clippy --workspace --all-targets --all-features -- -D clippy::correctness -D clippy::suspicious -D clippy::style -W clippy::complexity -D clippy::perf`

If your commit is blocked, fix the issues and try again:
```bash
cargo fmt --all      # Auto-fix formatting
cargo clippy ...     # Review and fix warnings
```

If your local toolchain is broken, you can bypass the hook: `git commit --no-verify` (CI still enforces quality).

## Code Quality

Before submitting a PR, ensure:

1. **Formatting:** `cargo fmt --all`
2. **Lints:** `cargo clippy --workspace --all-targets --all-features -- -D clippy::correctness -D clippy::suspicious -D clippy::style -W clippy::complexity -D clippy::perf`
   - Note: `complexity` is `-W` (warn) not `-D` (deny) because the codebase intentionally allows `type_complexity` and `too_many_arguments` in some areas.
3. **Tests pass** — the two commands CI runs:
   ```bash
   cargo test --workspace --all-features --lib --bins --tests --examples
   cargo test --workspace --all-features --doc
   ```
   See [Testing](#testing) for why the target list is spelled out rather than left
   to default, and for running a single test file while iterating.

## Testing

**Unit and doc tests** run in CI and require no API keys:
```bash
cargo test --workspace --all-features --lib --bins --tests --examples
cargo test --workspace --all-features --doc
```

`--all-features` is not optional here. Every exchange integration sits behind its own
Cargo feature and the crates declare `default = []`, so without it none of the
integration code compiles at all — the run reports success while that code goes
entirely unbuilt.

### Why the target list is spelled out

Naming the targets keeps doc-tests out of the first command so that the second owns
them outright. A rustdoc example that stops compiling then fails a step of its own,
rather than disappearing into a sweep of everything at once.

`--examples` is there because linking an example catches what type-checking it cannot:
errors that only surface once generic code is monomorphised and the binary is actually
produced. Under `--all-features` these are the largest binaries the workspace makes, so
they are also where the linker limits described under [Prerequisites](#prerequisites)
show up first.

Benches are not in either command. They are type-checked, along with everything else, by:

```bash
cargo check --workspace --all-targets --all-features
```

### Running a single test file

While iterating, narrow to one target instead of running the whole sweep:

```bash
cargo test --lib <filter>
cargo test --test <file>
```

### Integration tests

Integration tests talk to live exchange APIs. They need credentials, are marked
`#[ignore]` so they never run in the default suite, and are gated behind their
provider's feature:

```bash
cp .env.template .env
# Edit .env with your API keys

cargo test -p rustrade-execution --features alpaca --test alpaca_integration -- --ignored
cargo test -p rustrade-data --features alpaca --test alpaca_data -- --ignored
```

Both halves matter. Without `--features <provider>` the test file's contents are gated
out and the binary holds no tests at all; without `-- --ignored` the `#[ignore]` markers
mean none of them run. Either omission produces a green run that asserted nothing.

### Mutation testing

Passing tests show that the code runs, not that the tests would notice if it changed.
[cargo-mutants](https://mutants.rs) checks that: it makes small changes to the code (`<` to
`<=`, `&&` to `||`, a function body replaced with `Default::default()`) and reruns the tests
against each one. A change the tests catch is a *caught* mutant. A change they still pass on
is a *missed* mutant: behaviour that no test pins.

Only the mutated crate's own tests run against each mutant. A mutant in `rustrade-execution`
that only a test in `rustrade` would catch is therefore reported as missed.

CI's `cargo mutants` job runs it on the lines each PR into `develop` changes. The job is
informational, so it stays green when a mutant is missed. It is split into shards that each test a
share of the mutants. Each shard's job summary lists the mutants it missed, and the first few are
also annotated on their lines in the PR's diff (GitHub caps how many annotations a job shows). Its
log ends with the same counts, also for a shard stopped before it tested all its mutants. For each
missed mutant, either:

- **add a test that fails on the mutant**, or
- **explain in the PR why it is equivalent**: the change cannot alter anything observable, for
  example `<` against `<=` where the two operands can never be equal, or
- **name the test in another crate that catches it**.

The job does not run on a PR into `main`, which is the release PR (`develop` into `main`). Its diff
is the whole release cycle, thousands of mutants, more than the shards can test in their time, and
each of them was already tested on the PR into `develop` that brought it in.

To run the same check locally, on your committed changes:

```bash
cargo install --locked cargo-mutants@27.1.0
git diff --no-renames origin/develop... -- '*/src/*.rs' > "${TMPDIR:-/tmp}/pr.diff"
cargo mutants --in-diff "${TMPDIR:-/tmp}/pr.diff" \
  --cargo-arg=--lib --cargo-arg=--bins --cargo-arg=--tests
```

`.cargo/mutants.toml` supplies the rest: `--all-features`, so that feature-gated code is built
and tested rather than reported as missed, and the `mutants` profile, which builds without
debug info. Results land in `mutants.out/`, with the missed mutants in `missed.txt`.

- cargo-mutants copies the source tree into a temporary directory for each build, which needs
  free space in `$TMPDIR`. If `/tmp` is a small RAM-backed filesystem, point `TMPDIR` at a
  directory on disk.
- The diff must match the working tree. Commit or stash any further edits to the files it
  touches first, or cargo-mutants refuses to run.
- To narrow a run, mutate one crate with `-p <crate>`. With it, replacing `--cargo-arg=--tests`
  with `--cargo-arg=--test=<file>` runs that one integration test file in place of all of them
  (the crate's unit tests still run).
- To recheck missed mutants after adding their tests, keep the whole PR's diff: a diff of test
  code alone gives cargo-mutants nothing to mutate. Select the mutants with `--re` (short
  form `-F`), a regex matched against the names `--list` prints, for example
  `--re 'ValueRule::check'`, and run with `--list` first to see what it selects. `-f` is
  different: a glob over file paths. Match on the function or the change, not the line: CI
  reports the lines of the PR merged into its base, which differ from the branch's once the
  base has moved on. The job summary shows each missed mutant's diff for that reason.
- Never pass `--in-place` locally. CI uses it on a throwaway runner, but it mutates your working
  tree, and a run that is killed part-way can leave a mutant in it.

## Changelog & Versioning

We follow [Keep a Changelog](https://keepachangelog.com/) and [Semantic Versioning](https://semver.org/).

**For contributors:**
- Add notable changes under `## [Unreleased]` in CHANGELOG.md
- Use sections: `Added`, `Changed`, `Deprecated`, `Removed`, `Fixed`, `Security`
- Don't bump version numbers — maintainers handle this at release time

**Deprecation policy:**
This is a library crate — avoid breaking downstream users unnecessarily.
- Use `#[deprecated(since = "x.y.z", note = "Use X instead")]` before removing APIs
- Keep deprecated items for at least one minor version
- Document migration paths in CHANGELOG.md under `Deprecated`
- Only remove in the next major version (or minor version pre-1.0)

**Pre-release checklist (maintainers):**
Before cutting a release, verify documentation is current:
- [ ] **CHANGELOG.md** — `[Unreleased]` captures all notable changes since the last release
- [ ] **README.md files** — all are up to date with any API, feature, or behavior changes. Check every crate:
  - `README.md` (workspace root)
  - `rustrade/README.md`
  - `rustrade-data/README.md`
  - `rustrade-execution/README.md`
  - `rustrade-instrument/README.md`
  - `rustrade-integration/README.md`
  - `rustrade-pricing/README.md`
  - `rustrade-chart/README.md`
- [ ] Version numbers are consistent across all `Cargo.toml` files

**Release process (maintainers):**

We use a **two-PR flow** so `develop` and `main` stay in sync — the version bump lands on `develop` first, so there's no post-release back-merge, only a fast-forward (step 4):

1. Complete the pre-release checklist above.
2. Create a release-prep branch off `develop` (e.g. `release/x.y.z`):
   - Bump versions in all `Cargo.toml` files and re-sync `Cargo.lock` (CI runs `--locked`, so the lock must stay consistent).
   - Rename `[Unreleased]` → `[x.y.z] - YYYY-MM-DD` and add a fresh empty `[Unreleased]`.
3. Open the release-prep PR targeting **`develop`**; merge after CI is green.
4. Open the release PR **`develop` → `main`**; merge it after CI is green, **as a merge commit,
   not a squash**. A `Closes #N` in a commit message on `develop` fires only when that commit
   reaches `main`, and a squash leaves those messages behind.

   Then fast-forward `develop` to the merge commit:

   ```bash
   git fetch origin
   git push origin origin/main:refs/heads/develop
   ```

   The merge commit's parents are the previous `main` tip and `develop`'s tip, so this adds no
   commit to `develop` and changes no file. It makes `main` an ancestor of `develop` again. Skip it
   and `develop` never holds `main`'s merge commits, so the next release PR shows as out of date,
   which `main`'s branch protection treats as a blocker. The push goes straight to `develop`, so it
   needs a maintainer who can bypass that branch's protection. GitHub rejects it if `develop` gained
   a commit after the release PR merged. In that case, open a PR from `main` into `develop` instead,
   and merge it as a merge commit too: a squash or rebase leaves `main`'s merge commit out of
   `develop`'s history, and the next release PR is out of date again.
5. Tag the **merge commit on `main`** — not `develop`'s tip. Step 4 leaves you on `develop`, so a
   bare `git tag vx.y.z` would tag the wrong commit. Name the commit explicitly:

   ```bash
   git fetch origin
   git log -1 origin/main   # confirm this is the release merge commit
   # Check that every crate on that commit is at x.y.z, in a throwaway worktree so local changes
   # cannot leak into the check. The tag is created and pushed only if the check passes.
   git worktree add --detach ../rustrade-release-check origin/main
   (cd ../rustrade-release-check && RELEASE_TAG=vx.y.z DRY_RUN=1 .github/scripts/publish-crates.sh) \
     && git tag vx.y.z origin/main && git push origin vx.y.z
   git worktree remove ../rustrade-release-check
   ```
6. The publish workflow runs automatically on the tag.

   It runs `.github/scripts/publish-crates.sh`, which derives the publish order from the
   workspace's dependency graph and waits for each crate to appear in the crates.io index before
   publishing the next, failing if it does not appear in time. Test it with `DRY_RUN=1`, which
   prints the order and what would be published without uploading anything. The workflow passes
   the tag as `RELEASE_TAG`, so a tag that does not match every crate's version fails in the
   workflow's validate job, before the tests run, and again before anything is published, so no
   GitHub Release is created for it.

   Publishing uses crates.io [Trusted Publishing](https://crates.io/docs/trusted-publishing): the
   workflow stores no crates.io token. It exchanges its OIDC identity for a token that lasts
   30 minutes, and no long-lived token exists, so there is nothing to rotate or expire. A failed
   release is therefore not an expired token. (Only a new crate's first publish, done by hand,
   uses an API token; see below.)

   Each crate's **Settings → Trusted Publishing** lists a GitHub publisher with owner `Niqnil`,
   repository `rustrade`, workflow `publish.yml` and environment `release`. The entry and the
   workflow must agree: removing or editing the entry, or renaming `publish.yml`, the environment
   or the repository, breaks publishing. The `release` environment (**Settings → Environments**)
   only deploys from tags matching `v*`. A crate missing that publisher fails the release when its
   turn comes, after the crates before it in the publish order are already out; add it and re-run
   the failed job, as below.

   **A new crate** cannot publish this way until it exists on crates.io. Publish its first version
   by hand with a short-lived API token scoped to `publish-new`, revoke the token, then add the
   trusted publisher to the crate before the next release tag.

   That order works only if the new crate builds against the workspace crates already on crates.io.
   One that needs what this release adds to another of them (as `rustrade-chart` needs
   `rustrade::recording`) can only follow it: push the release tag, and the run fails at the new
   crate, with those it depends on already out. Publish the new crate by hand from the tag, add its
   trusted publisher, and re-run the failed job as below, which skips the crates already there,
   publishes any that are left and creates the GitHub Release. By hand, lift the 7-day minimum
   publish age (`.cargo/config.toml`) for that one command, since the crates it depends on are
   minutes old. Also skip the local build, so that no build script or proc macro runs while your
   token is set; the run's validate job has built and tested that commit. The publish workflow lifts
   the age and skips the build in the same way:

   ```bash
   CARGO_RESOLVER_INCOMPATIBLE_PUBLISH_AGE=allow cargo publish -p <crate> --no-verify
   ```

   **A failed publish seldom needs a version bump.** Before publishing a crate, the script looks
   up its exact version in the crates.io sparse index, so crates already there are skipped and a
   re-run resumes where it stopped. If the tagged commit is right and the cause lies outside it (a
   new crate, a missing trusted publisher, a slow index), re-run the failed job. It gets a fresh
   crates.io token, and the tag stays as it is:

   ```bash
   gh run rerun <run-id> --failed --repo Niqnil/rustrade
   ```

   A re-run uses the same commit. If the fix changes a file, bring it to `main` first (a PR into
   `develop`, then step 4). Then check `git diff vx.y.z origin/main`, since all of it would ship as
   x.y.z. Release a new version instead if the diff changes a crate that is already published, which
   keeps the content it has, or holds work that does not belong in x.y.z. Otherwise delete the tag
   and push it again on the new merge commit:

   ```bash
   git push origin :refs/tags/vx.y.z
   git tag -d vx.y.z
   # then re-tag and re-push as in step 5
   ```

## Scope: Library or Downstream

rustrade is a general-purpose trading library. It draws the line between **mechanism** and
**policy**. The library delivers events correctly and models each venue faithfully. The decisions
a trading system makes with them belong to that system. To place a change, ask whether a different
user of the library would need it in the same form. If so, it belongs here.

**In the library:**

- **Venue adapters, including each venue's own rules where correct delivery needs them.** An
  adapter translates the venue's orders, fills, balances, positions and errors into the generic
  types, honours its rate limits and bans, and reads what it reports about margin, borrowing and
  delistings. Venue-specific code is expected here, as long as it describes the venue rather than
  deciding for the caller.
- **The engine's accounting:** positions, PnL, fees and the trading summary, computed from the
  generic types, whichever venue they came from.
- **The hooks a policy plugs into:** for example the engine's `RiskManager`, which filters order
  requests, and its trading state, which can disable trading.
- **Simulation:** simulated venues, fill, fee and holding-cost models, and backtesting. These are
  configurable rather than tuned to one consumer.
- **Market data as the source sends it,** including option greeks that a venue or data provider
  computes.
- **Option pricing models** (`rustrade-pricing`): an option's price, implied volatility and Greeks
  from inputs the caller supplies, the same in simulation and live. A model is a mechanism; the
  engine does not use it.
- **Charts of a recorded run** (`rustrade-chart`): its trades, position and PnL, with the candles and
  indicators the caller supplies. It draws indicators and computes none.

**Downstream, in the consumer:**

- Trading strategy, signals and position sizing.
- Per-trade decisions, such as when to borrow or repay, and which margin mode or account an order
  goes through.
- The rules and values of risk limits and safety checks.
- What to do when a stream ends or a request fails: whether to resume, retry or halt. Each
  component documents its own reconnects and retries, and when, if ever, it gives up.
- When to trade: gating orders by trading hours or a market calendar.
- Choosing a model's inputs (rates, dividends, which quote to solve on), and analytics built on its
  results, such as volatility surfaces and signals.

**Instrument names.** The library never rewrites an instrument name, such as `BTCUSD` into
`BTC/USD`. Each client matches a requested name by one rule, the venue's own spelling exactly or
ignoring case, and documents that rule and the spelling it reports what it finds under (see the
`ExecutionClient` docs). A requested instrument the client cannot match is refused with
`ApiError::InstrumentInvalid`: it is never dropped from a read, nor reported flat or empty, since
nothing was read about it. A simulated venue follows the same rule as the venue it stands in for.
Mapping names between venues, or onto a consumer's own identifiers, is the consumer's.

The library should make a policy possible without choosing it. It exposes what a consumer needs to
decide, such as a `retry_after`, a stream's termination reason or a venue notice, and leaves the
decision to the consumer. When a venue rule needs a threshold, make it a documented default the
caller can override, or end the operation and report what the caller needs, such as how long to
wait.

## Questions?

Open a Discussion.

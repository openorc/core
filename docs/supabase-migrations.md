# Supabase migrations: repository-native developer workflow

This document is the supported command reference for authoring and applying
OpenOrc schema migrations. The **policy** behind it (migration-first, no ad
hoc live-schema mutation, least-privilege grants, environment-driven project
identity) is authoritative in [`supabase/AGENTS.md`](../supabase/AGENTS.md);
this page describes how to execute it.

## Summary

| Activity | Supported command |
| --- | --- |
| Create a migration | `supabase migration new <name>` |
| Validate against a target (no writes) | `scripts/supabase-apply-migrations.sh --dry-run …` |
| Apply current-checkout migrations to a non-production target | `scripts/supabase-apply-migrations.sh …` |

Schema changes are authored in `supabase/migrations/` first, reviewed with the
code change, and only then applied to deployed environments. Production
application is the responsibility of the deployment operator, using the
committed migration chain from the selected release. This repository's
**developer tooling** never writes to production. For standalone production
migration procedure see the [self-hosting guide](self-hosting.md#apply-the-release-migrations).

## Supabase CLI version pin (exact)

The repository commits an **exact** supported Supabase CLI version in
`supabase/cli-version` (currently `3.5.0`, the upstream stable release at
pin time; see the dependency policy in the root `AGENTS.md`). The CLI is not
version-floored: `scripts/supabase-apply-migrations.sh` refuses to run unless
`supabase --version` matches the pin exactly.

The Supabase CLI is a machine-wide installation shared by every repository
and project on this machine. The pin is the repository contract: the tooling
fails closed if the shared binary drifts away from the pinned identity.

Supported ways to align the machine-wide CLI with the pin:

1. **Homebrew** — preferred when the `supabase/tap/supabase` formula provides
   the exact version pinned in `supabase/cli-version`:

   ```bash
   brew upgrade supabase/tap/supabase   # or: brew install supabase/tap/supabase
   supabase --version                   # must print exactly the pinned version
   ```

2. **Official standalone pinned release binary** — the fallback when Homebrew
   does not carry the exact pin. Download the official release archive for
   the pinned version from `github.com/supabase/cli/releases`, install the
   extracted binary on PATH, then verify it:

   ```bash
   supabase --version                   # must print exactly the pinned version
   ```

Supabase does not support global npm installation; do not install the CLI
through npm.

Always finish alignment with an explicit `supabase --version` check. The
reported identity must match the pin exactly, including any prerelease or
build suffix (a prerelease is refused even when its base numbers match the
pin).

Rolling back to the exact previous pin: if a qualification fails, restore
the exact previous pinned version — not merely the latest release of the
previous major. Homebrew carries only major-version formulas
(`supabase/tap/supabase@2` is the latest v2, not the exact pin), so an
exact-version rollback installs the official standalone release binary:

1. `brew uninstall supabase` (the `supabase` and `supabase@2` Homebrew
   formulas conflict).
2. Download the official release archive for the exact previous version from
   `github.com/supabase/cli/releases` (the pin before the CLI v3 adoption
   was `2.117.0`; choose the archive matching your platform) and install the
   extracted binary on PATH.
3. Verify: `supabase --version` must print exactly the previous pin.

Upgrade procedure: when a new stable release is adopted, update
`supabase/cli-version` in the same change, align the machine-wide CLI using
one of the supported paths above, verify with `supabase --version`, and
commit the bump — never run the tooling with an unverified CLI version.

## Creating a migration

```bash
supabase migration new <short_name>
# creates supabase/migrations/<timestamp>_<short_name>.sql
```

Authoring rules that apply to every migration (see `supabase/AGENTS.md`):

- Public-schema changes explicitly define least-privilege grants; do not rely
  on broad defaults.
- Never hardcode environment/project identifiers or credentials in migration
  files.
- Migration files are committed together with the code change that depends on
  them.

## Applying migrations to a non-production target

`scripts/supabase-apply-migrations.sh` applies the **current checkout's**
`supabase/migrations/*` to exactly one explicitly designated non-production
target. It never mutates production, and it fails closed whenever a target
cannot be reliably proven non-production.

```bash
# Show what would be applied, without writing anything:
scripts/supabase-apply-migrations.sh --dry-run --branch my-branch

# Apply to a preview branch hosted under the parent project:
scripts/supabase-apply-migrations.sh --branch my-branch

# Apply to a local (loopback) Supabase stack database:
scripts/supabase-apply-migrations.sh --db-url postgresql://postgres:...@127.0.0.1:54322/postgres
```

### Target modes and the production guard

- `--branch NAME` resolves the branch through the CLI (machine-readable
  `-o env` output) against the parent project `OPENORC_SUPABASE_PROJECT_REF`,
  waits (bounded) for the branch to publish its database credentials, then
  checks the branch's **own** project identity against the configured
  production identity before any write. Branch `main` is refused outright:
  it is the production branch identity, and its database credentials are
  never retrievable anyway.
- `--db-url URL` is accepted only when the target is provably
  non-production: a loopback host (local stack), or a Supabase-hosted URL
  whose embedded project ref differs from
  `OPENORC_SUPABASE_PRODUCTION_PROJECT_REF`. If the guard is unconfigured or
  the ref cannot be reliably extracted from a non-loopback URL, the script
  fails closed. There is no override flag.

The parent project for branch operations may legitimately be the hosted
production project (preview branches are hosted on it); only read-only
branch resolution touches the parent, and that case logs a warning. Writes
always target the branch database itself.

## Environment contract

Variables already documented in `.env.example` (copy to `.env`, never
committed; exported variables win over `.env`):

| Variable | Used for |
| --- | --- |
| `OPENORC_SUPABASE_PROJECT_REF` | Parent project ref for `--branch` mode |
| `OPENORC_SUPABASE_PRODUCTION_PROJECT_REF` | Production identity guard (required for non-loopback `--db-url` targets) |
| `SUPABASE_ACCESS_TOKEN` | Intended non-interactive authentication path (Cline Hub / self-hosted); a stored interactive `supabase login` also works |

Generated branch credentials (database URLs, API keys) are consumed in-process
by the tooling and are never printed, written to tracked files, or committed.

## Migration-history baseline

The original hosted development parent project's `supabase_migrations.schema_migrations`
contains version `20260914035628` (name: `remote_schema`) — the platform
recorded the base project's initialization state (Supabase default
extensions and grants) when preview branches were first provisioned. No
OpenOrc-owned schema existed at that point (the `public` schema was empty;
all other schemas are platform-managed).

`supabase/migrations/20260914035628_bootstrap_baseline.sql` is the
repository-side counterpart of that lineage entry: a deliberate no-op
baseline. Preview branches inherit the parent's history, so `db push` sees
local and remote histories as aligned. Independent fresh deployments apply
the same committed baseline and subsequent migrations; they do not import
another deployment's migration ledger. All future schema changes must be
represented by later committed migrations; never delete or repair this
baseline entry to make a mismatch disappear.

## Behavior notes

- Database commands always select their target explicitly with
  `--remote=<url>`; the Supabase CLI v3 default (the local stack) and
  implicit linked-project defaults are never relied on.
- Hosted mutations pass explicit `--yes` only after this tooling has itself
  proven the target non-production (loopback construction or a verified
  non-production project ref). The flag records that validated consent —
  CLI v3 fails unattended hosted mutations without it — and never
  substitutes for the production guard.
- The script enforces the exact CLI pin before anything else, refuses
  ambiguous or missing targets, and never uses `--include-all` (history
  drift must fail hard, not be masked).
- An empty local `supabase/migrations/` is a clean no-op ("nothing to
  apply") rather than an error.
- A failed push fails the script hard; partial application must be
  reconciled through new migrations, not manual patching.
- URLs are logged redacted (host only); credentials are never logged.
- Branch readiness is stability, not reachability: a successful probe must
  survive the settle window and a confirmation probe (issue #105).

## Development lifecycle

1. Create a git branch for the feature work.
2. Author migrations with `supabase migration new`.
3. Validate against an ephemeral Supabase branch (or a local stack database)
   with the script above.
4. Commit migrations together with the dependent code change; open the PR.
5. Production deployments apply reviewed, committed release migrations
   through an operator-controlled deployment path after merge — never first,
   never through the developer tooling above.

`scripts/devserver.sh` does not use this hosted tooling for its own local
provisioning (issue #469): it manages a disposable native local Supabase
environment through the CLI's experimental stack backend, applies
current-checkout migrations with the CLI's supported local `db push` path,
and destroys the environment on exit. The hosted branch helper above remains
independently useful for hosted preview-branch workflows and is untouched.

Local provisioning is exclusively local: automatic devserver runs require no
hosted login, project ref, access token, or Docker daemon, never issue hosted
management/migration operations, and never fall back to an inherited hosted
database. Local readiness is bounded: `stack start` returns only when the
stack is ready, and the devserver confirms the database answers through a
bounded CLI probe before applying migrations or starting consumers.

`supabase/seed.sql` is reserved for future representative non-production
seed data. The tooling skips seeding while the file is absent; do not invent
product seed data to prove tooling works.

## Manual smoke checklist (requires a hosted parent project)

The automated tests exercise the tooling against a stub CLI and never touch
live infrastructure. The full lifecycle below requires a real parent project
and access token; it is the Owner's manual verification step and is fully
exercised by `scripts/devserver.sh` E2E:

1. `supabase login` (or export `SUPABASE_ACCESS_TOKEN`).
2. Export `OPENORC_SUPABASE_PROJECT_REF` and
   `OPENORC_SUPABASE_PRODUCTION_PROJECT_REF` in your environment or `.env`.
3. Create a branch:
   `supabase branches create <name> --remote=$OPENORC_SUPABASE_PROJECT_REF --yes`
4. `scripts/supabase-apply-migrations.sh --dry-run --branch <name>` — expect
   a clean dry run.
5. `scripts/supabase-apply-migrations.sh --branch <name>`.
6. Delete the branch:
   `supabase branches delete <name> --remote=$OPENORC_SUPABASE_PROJECT_REF --yes`
7. Negative checks: `--branch main` must refuse; parent ref equal to
   `OPENORC_SUPABASE_PRODUCTION_PROJECT_REF` must warn but proceed; a remote
   `--db-url` with the production guard unset must fail closed.

## Out of scope for this repository tooling

- Authoring the OpenOrc domain/persistence schema itself.
- Production migration deployment automation and production provisioning
  (owned by the deployment operator, not this developer tooling).
- Supabase Auth application behavior.

# GitHub / CI Agent Context

Own repository CI, automation, dependency/release tooling and protection-coupled workflow names; not Cloud production deployment.

- Work through PRs to protected main. Actual repository settings govern merge/update policy; agents do not merge implementation PRs. Keep required workflow/job names stable; least-privilege Actions permissions and no secrets in tracked files.
- All routine Core PR CI checks are required. Python, Cline SDK bridge and Persistence integration checks are permanent Core gates. The existing Frontend check stays required until the scaffold relocation moves Vue build/test ownership out of Core and the Owner adjusts required-check settings. Preserve repository-wide quality gates; do not replace them with changed-files exceptions.
- Persistence CI runs the canonical devserver.sh --testdb against a fresh invocation-owned Docker-free native local Supabase stack on a hosted Linux runner, no hosted project/secret. Read CLI pin from supabase/cli-version. Manual runs remain Owner-only. Required-check configuration and integration changes are Owner-operated; no parallel production migration/preview authority.
- Dependabot configuration is .github/dependabot.yml. Security alerts/updates enabled by repository settings; security remediation stays individual and never auto-merges. Ordinary weekly updates group compatible patch/minor by ecosystem; majors separate. Dedicated ungrouped bridge npm entry surfaces every stable SDK release as compatibility signal, not upgrade authority.
- Pin Actions by full commit SHA with adjacent version comment; weekly version updates refresh SHA pins. Do not treat SHA pinning as vulnerability-alert coverage. Follow root dependency and release policy; no auto-merge.

Read tests/AGENTS.md and affected subsystem guides for CI changes.

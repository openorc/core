"""Focused deterministic guard for the persistence integration CI job (issue #473).

The persistence integration job must run the canonical Owner command
(`./scripts/devserver.sh --testdb`) unchanged on every PR against a
GitHub-hosted Linux runner, with the Supabase CLI version always read from
`supabase/cli-version` (never duplicated in the workflow) and no skip or
failure-suppression mechanisms anywhere in the job.

These checks parse `.github/workflows/ci.yml` as committed text: the workflow
file is a repository artifact, not a runtime program, so a full YAML
parser/dependency is not required to pin its contract. The canonical testdb
suite selection itself (`DEFAULT_TESTDB_COMMAND`) is owned by
`tests/test_devserver.py`; this module guards the workflow's consumption of
it.
"""

from __future__ import annotations

import re
from pathlib import Path

WORKFLOW_PATH = Path(__file__).resolve().parents[1] / ".github" / "workflows" / "ci.yml"

PERSISTENCE_JOB_ID = "persistence-integration-checks"
PERSISTENCE_JOB_NAME = "Persistence integration checks"
CANONICAL_TESTDB_INVOCATION = "run: ./scripts/devserver.sh --testdb"
CLI_VERSION_PIN_FILE = "supabase/cli-version"


def _workflow_text() -> str:
    return WORKFLOW_PATH.read_text(encoding="utf-8")


def _job_blocks(text: str) -> dict[str, str]:
    """Map top-level job id -> full indented job block text."""
    lines = text.splitlines()
    starts: list[tuple[int, str]] = []
    for index, line in enumerate(lines):
        match = re.match(r"^  ([A-Za-z][A-Za-z0-9-]*):\s*$", line)
        if match:
            starts.append((index, match.group(1)))
    blocks: dict[str, str] = {}
    for position, (start, job_id) in enumerate(starts):
        end = starts[position + 1][0] if position + 1 < len(starts) else len(lines)
        blocks[job_id] = "\n".join(lines[start:end])
    return blocks


def test_persistence_job_exists_with_distinct_stable_name() -> None:
    """The fourth job exists, is distinctly named, and preserves the other three."""
    blocks = _job_blocks(_workflow_text())
    assert PERSISTENCE_JOB_ID in blocks
    assert PERSISTENCE_JOB_NAME in blocks[PERSISTENCE_JOB_ID]
    # The three established jobs and their names are unchanged.
    assert "python-checks" in blocks and "name: Python checks" in blocks["python-checks"]
    assert "frontend-checks" in blocks and "name: Frontend checks" in blocks["frontend-checks"]
    assert "bridge-checks" in blocks and "name: Cline SDK bridge checks" in blocks["bridge-checks"]


def test_persistence_job_runs_canonical_testdb_command_unchanged() -> None:
    """The job invokes the bare canonical --testdb command with no substitutions."""
    block = _job_blocks(_workflow_text())[PERSISTENCE_JOB_ID]
    assert CANONICAL_TESTDB_INVOCATION in block
    # No inline-supplied command after '--': the built-in canonical suite
    # selection stays owned by the devserver's DEFAULT_TESTDB_COMMAND.
    assert re.search(r"--testdb\b.*--", block) is None


def test_persistence_job_has_bounded_timeout() -> None:
    """A bounded job-level timeout protects against an unbounded hosted run."""
    block = _job_blocks(_workflow_text())[PERSISTENCE_JOB_ID]
    assert re.search(r"^    timeout-minutes: \d+$", block, flags=re.MULTILINE) is not None


def test_persistence_job_runs_on_github_hosted_linux() -> None:
    """The job targets a standard GitHub-hosted Linux runner (no Docker)."""
    block = _job_blocks(_workflow_text())[PERSISTENCE_JOB_ID]
    assert "runs-on: ubuntu-latest" in block


def test_pull_request_trigger_is_not_path_filtered() -> None:
    """Every PR runs the persistence job; the triggers carry no paths filters."""
    text = _workflow_text()
    trigger_block = text.split("jobs:", 1)[0]
    assert "pull_request:" in trigger_block
    assert "paths:" not in trigger_block


def test_all_workflow_actions_are_full_sha_pinned() -> None:
    """Every action is pinned to a full 40-character commit SHA."""
    text = _workflow_text()
    for match in re.finditer(r"uses:\s*(\S+)", text):
        ref = match.group(1).split("@", 1)[1]
        assert re.fullmatch(r"[0-9a-f]{40}", ref), f"unpinned action ref: {match.group(1)}"


def test_supabase_cli_version_is_read_from_the_repository_pin() -> None:
    """The CLI version comes from supabase/cli-version; the value is never duplicated."""
    text = _workflow_text()
    assert CLI_VERSION_PIN_FILE in text
    # The exact pinned value must not appear in the workflow file: a
    # duplicated pin would drift from the repository pin. (The workflow's
    # action-ref version comments and the deliberate CI uv pin are unrelated
    # and remain allowed.)
    pinned = (
        (Path(__file__).resolve().parents[1] / CLI_VERSION_PIN_FILE)
        .read_text(encoding="utf-8")
        .strip()
    )
    assert pinned and re.fullmatch(r"[0-9]+(\.[0-9]+)+", pinned)
    assert pinned not in text


def test_persistence_job_installs_official_pinned_cli_binary() -> None:
    """The CLI install step downloads the official versioned release binary."""
    block = _job_blocks(_workflow_text())[PERSISTENCE_JOB_ID]
    assert "github.com/supabase/cli/releases/download/" in block
    assert "supabase_${version}_linux_amd64.tar.gz" in block


def test_workflow_has_no_skip_or_suppression_mechanisms() -> None:
    """No failure suppression, conditional test-step skips, or xfail hints."""
    text = _workflow_text()
    assert "continue-on-error" not in text
    assert "if: always()" not in text
    assert "xfail" not in text
    assert "|| true" not in text

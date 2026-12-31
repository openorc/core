"""The listing-synchronization retirement contract (issue #610).

GitHub owns the backlog; OpenOrc owns Tasks. The one-way open-issue listing
synchronization — the discovery/upsert sweep behind the retired durable
mirror — no longer exists as an application seam: no sweep, no recovery
unit, and no read path may synchronize or enumerate the repository listing.
The on-demand issue reads consume bounded live provider pages instead, and
the adapter's single bounded page operation is the only listing surface.
"""

from __future__ import annotations

import openorc.services.github_reconciliation as github_reconciliation
from openorc.adapters.github.observations import GitHubRepositoryIssuePage

__all__ = []


def test_the_listing_synchronization_seam_is_retired() -> None:
    """No synchronize/listing symbol survives on the reconciliation service."""
    assert not hasattr(github_reconciliation, "synchronize_repository_open_issue_listing")
    assert not hasattr(github_reconciliation, "RepositoryIssueListingEntry")
    assert not hasattr(github_reconciliation, "RepositoryIssueListingEntryOutcome")
    assert not hasattr(github_reconciliation, "RepositoryIssueListingSynchronization")
    # The authoritative observation path remains, now bound to the exact
    # current Task's owned evidence (issue #610).
    assert hasattr(github_reconciliation, "reconcile_current_task_issue")
    assert hasattr(github_reconciliation, "reconcile_repository_observation")


def test_the_adapter_listing_surface_is_one_bounded_page() -> None:
    """The adapter exposes the single bounded page, not a listing walk."""

    from openorc.adapters.github.client import HttpGitHubAppClient

    method = HttpGitHubAppClient.get_repository_issue_page
    assert method is not None
    page = GitHubRepositoryIssuePage(issues=(), pull_request_entries_skipped=0, has_more=False)
    assert page.issues == ()
    assert page.has_more is False
    # The old full-walk concrete operation is retired.
    assert not hasattr(HttpGitHubAppClient, "list_repository_open_issues")

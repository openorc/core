Clean up the Task workspace for {{repository_full_name}} issue #{{issue_number}}.

You have been authorized cleanup of exactly one Task checkout:

- Task: {{task_uuid}}
- Repository: {{repository_full_name}}
- Task checkout directory: {{target_directory}}

Remove only that designated Task checkout.

- For a linked Git worktree, identify its actual common Git directory through the checkout's Git metadata. Verify that it belongs to the expected Workspace repository cache under the original repository base. Use the same repository-local lock as preparation and Git's native `git worktree remove` for the exact designated path, with `--force` when needed to discard Task-local changes under this terminal cleanup authorization. Remove the corresponding worktree registration as part of removal.
- For a legacy standalone clone created before shared-cache preparation, remove only that exact checkout directory as before. If the checkout is already absent, do not remove anything else.
- Retain the persistent repository cache, its Git objects and branch refs, all other Task checkouts, and all remote branches. Do not prune all worktrees or perform broad filesystem or branch cleanup. Never follow an unexpected symlink or delete an ambiguous target.

Verify that the designated checkout is absent before reporting completion. There is no broader cleanup to perform.

Cleanup is authorized, not inferred: a pull request being closed is not evidence that it was merged, and no other workflow event substitutes for this authorization. If you cannot establish that cleanup completed safely, report failure; never report completed cleanup based on intent alone.

Respond with a canonical `workspace_result` with `operation` `"CLEANUP"`: `status` `"COMPLETED"` when cleanup is complete, or `status` `"FAILED"` when safe completion cannot be established.
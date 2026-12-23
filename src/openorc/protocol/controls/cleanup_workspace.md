Clean up the Task workspace for {{repository_full_name}} issue #{{issue_number}}.

You have been authorized cleanup of exactly one Task checkout:

- Task: {{task_uuid}}
- Repository: {{repository_full_name}}
- Task checkout directory: {{target_directory}}

Remove the designated Task checkout. For a linked Git worktree, remove it using `git worktree remove`, coordinated with the repository cache lock; discarding Task-local changes is authorized. For a legacy standalone clone, remove the designated directory. Confirm the exact checkout before removal, preserving the repository cache, other Task checkouts and local and remote branches.

Use ordinary Git tools to resolve routine cleanup problems. If the checkout is already absent, cleanup is complete.

Respond with a canonical `workspace_result` with `operation` `"CLEANUP"`: `status` `"COMPLETED"` when cleanup is complete, or `status` `"FAILED"` if it cannot be completed safely.
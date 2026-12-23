Prepare the Task workspace for {{repository_full_name}} issue #{{issue_number}}.

- Task: {{task_uuid}}
- Repository: {{repository_full_name}}
- Target checkout directory: {{target_directory}}

Create a clean, detached Git worktree at the target directory from the current default branch of the authoritative GitHub repository.

The persistent repository cache is at `<parent of target directory>/.openorc-cache/<owner>/<repo>.git`. If it does not exist, clone the authoritative repository into that path as a bare repository. Otherwise, reuse the existing cache. Configure ordinary remote-tracking refs (e.g. `+refs/heads/*:refs/remotes/origin/*`) and fetch current updates using the runtime's Git authentication. Coordinate cache initialization, refresh and worktree creation using a short local lock at `<cache path>.lock`. Preserve existing Task checkouts, local branches and unrelated files.

Use ordinary Git tools to resolve routine setup problems. This authorizes workspace preparation only; planning and feature-branch creation happen separately.

Respond with a canonical `workspace_result` with `operation` `"PREPARE"`: `status` `"COMPLETED"` when the designated checkout is ready for planning, or `status` `"FAILED"` if it cannot be prepared safely.
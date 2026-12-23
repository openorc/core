Prepare the Task workspace for {{repository_full_name}} issue #{{issue_number}}.

You have been authorized preparation of your isolated Task checkout:

- Task: {{task_uuid}}
- Repository: {{repository_full_name}}
- Target checkout directory: {{target_directory}}

Prepare the checkout using one persistent Git repository cache for the authoritative repository.

- The parent of the target checkout directory is the repository base. Use a dedicated bare Git cache at `<repository base>/.openorc-cache/<owner>/<repo>.git`, derived from the repository identity above. Reuse this cache across Tasks in the same Workspace runtime. Do not use another Task's checkout as a source.
- If the cache is absent, initialize a bare repository with the authoritative GitHub repository as `origin` using the runtime's existing Git authentication. Use ordinary remote-tracking fetch configuration (`+refs/heads/*:refs/remotes/origin/*`), not a mirror that overwrites local branches. If the cache already exists, confirm that it is the expected bare repository with the correct origin and fetch configuration; do not overwrite or repurpose an unexpected path.
- Serialize initialization, fetch/default-branch discovery and worktree creation for this cache using a short, repository-local lock at `<cache path>.lock` (for example, using `flock` where supported). Use this same lock for later cache updates and worktree removal; release it when the operation finishes. Do not hold it across turns or while writing code.
- Fetch the current remote branches (`git fetch --prune origin`) and refresh the remote default-branch reference (`git remote set-head origin --auto`). Require both to succeed; do not fall back to a stale local ref. Create a detached Git worktree at the exact target directory from the freshly fetched `refs/remotes/origin/HEAD` using `git worktree add --detach`.
- Verify that the designated worktree exists, is clean, has detached HEAD, and is checked out at the fetched default-branch commit before reporting completion.

Only the narrowly scoped cache preparation above and creation of this exact Task checkout are authorized. Perform subsequent Task work within the assigned checkout.

Do not create a feature branch, produce a plan, implement anything, or open a pull request yet. Normal planning begins separately after preparation has completed.

Never substitute a different repository or destination, and never destructively overwrite an unexpected existing path. If you cannot complete preparation safely, report failure rather than claiming success.

Respond with a canonical `workspace_result` with `operation` `"PREPARE"`: `status` `"COMPLETED"` when preparation is complete, or `status` `"FAILED"` when preparation cannot be completed safely.
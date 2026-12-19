"""The Core MCP tool catalog leaves (issues #541/#542/#543).

The tool-owning AX leaves extend the SDK server registered by the MCP
transport surface (issue #525) with exactly their approved tool catalogs.
Each leaf module builds its own SDK handlers over the shared application
services; the surface composes them — this package owns the approved
identifiers, native tool advertisements, typed schemas and standard
annotations, never a parallel authority or a general executor.
"""

from openorc.api.mcp.tools.workspace_github import (
    WorkspaceGitHubTools,
    build_workspace_github_tools,
)

__all__ = ["WorkspaceGitHubTools", "build_workspace_github_tools"]

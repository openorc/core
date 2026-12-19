"""The Core MCP tool catalog leaves (issues #541/#542/#543).

The tool-owning AX leaves extend the SDK server registered by the MCP
transport surface (issue #525) with exactly their approved tool catalogs.
Each leaf module builds its own SDK handlers over the shared application
services; this package composes the leaves into the single handler pair the
SDK server registers — the union catalog (every approved tool exactly once,
no pagination) and per-call dispatch to the owning leaf. The package owns
the approved identifiers, native tool advertisements, typed schemas and
standard annotations, never a parallel authority or a general executor.
"""

from __future__ import annotations

from openorc.api.mcp.tools.catalog import CATALOG_TOOLS
from openorc.api.mcp.tools.catalog_runtime import RUNTIME_CATALOG_TOOLS
from openorc.api.mcp.tools.catalog_workflow import WORKFLOW_CATALOG_TOOLS
from openorc.api.mcp.tools.runtime_configuration import build_runtime_configuration_tools
from openorc.api.mcp.tools.transport import ComposedTools, compose_tool_leaves
from openorc.api.mcp.tools.workflow_governance import build_workflow_governance_tools
from openorc.api.mcp.tools.workspace_github import build_workspace_github_tools
from openorc.config import Settings

__all__ = ["build_mcp_tools"]

# The exact approved assignment across the leaves (C2: 20, C3: 4, C4: 20).
_APPROVED_CATALOG_SIZE = 44


def build_mcp_tools(settings: Settings) -> ComposedTools:
    """Compose the AX leaves' catalogs into the SDK server's handlers.

    ``settings`` is deployment configuration (never caller-supplied
    material): each leaf resolves its own process resources per call.
    """
    composed = compose_tool_leaves(
        (
            build_workspace_github_tools(settings),
            build_runtime_configuration_tools(settings),
            build_workflow_governance_tools(settings),
        )
    )
    catalog_size = len(CATALOG_TOOLS) + len(RUNTIME_CATALOG_TOOLS) + len(WORKFLOW_CATALOG_TOOLS)
    assert catalog_size == _APPROVED_CATALOG_SIZE, (
        "the composed MCP catalog is exactly the approved assignment"
    )
    return composed

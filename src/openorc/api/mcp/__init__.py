"""MCP transport surface (issues #525/#541/#542).

Owns the composition of the qualified MCP Python SDK's Streamable HTTP
transport into the Core application factory and the boundary plumbing
between the SDK's external token-verifier path and the shared MCP admission
service. See :mod:`openorc.api.mcp.surface` for the composition boundaries,
:mod:`openorc.api.mcp.admission` for the admission plumbing, and
:mod:`openorc.api.mcp.tools` for the tool-owning AX leaves that compose
their approved catalogs on the composed SDK server.
"""

from openorc.api.mcp.surface import MCP_HTTP_PATH, McpSurface, build_mcp_surface
from openorc.api.mcp.tools import build_mcp_tools

__all__ = [
    "MCP_HTTP_PATH",
    "McpSurface",
    "build_mcp_surface",
    "build_mcp_tools",
]

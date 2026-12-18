"""MCP transport surface (issue #525).

Owns the composition of the qualified MCP Python SDK's Streamable HTTP
transport into the Core application factory and the boundary plumbing
between the SDK's external token-verifier path and the shared MCP admission
service. See :mod:`openorc.api.mcp.surface` for the composition boundaries
and :mod:`openorc.api.mcp.admission` for the admission plumbing.
"""

from openorc.api.mcp.surface import MCP_HTTP_PATH, McpSurface, build_mcp_surface

__all__ = ["MCP_HTTP_PATH", "McpSurface", "build_mcp_surface"]

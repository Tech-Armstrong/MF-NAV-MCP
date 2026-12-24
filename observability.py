"""
LangSmith tracing for the NAV Analytics MCP server.

One FastMCP middleware records every tools/call as a LangSmith `tool` run:
arguments in, result out, latency, and errors. Tools need no changes, and any
tool added to server.py later is traced automatically.

langsmith.integrations.mcp.configure_mcp() (mcp>=2) is a built-in alternative that
patches the mcp package. The runs recorded here have the same shape (run_type
"tool", metadata ls_integration "mcp"), so either can feed the same dashboards.
This middleware also works on mcp 1.x, so rolling fastmcp back keeps tracing.

Tracing is OFF unless LANGSMITH_TRACING=true, and langsmith is not even imported
then. See .env.example for the settings.
"""

from __future__ import annotations

import logging
import os
import sys
from typing import Any

from fastmcp import FastMCP
from fastmcp.server.middleware import Middleware

logger = logging.getLogger(__name__)


class LangSmithToolTracing(Middleware):
    """Record each tool call as a LangSmith run.

    Tracing must never change what the caller sees, so every LangSmith step is
    guarded: if one fails, it is logged and the tool call carries on untraced.
    """

    async def on_call_tool(self, context, call_next):
        from langsmith import trace

        name = context.message.name
        try:
            tracer = trace(
                name=name,
                run_type="tool",
                inputs={"name": name, "arguments": context.message.arguments or {}},
                metadata={"ls_integration": "mcp"},
                # Each call is its own trace; never attach to a caller's context.
                parent="ignore",
            )
            run = await tracer.__aenter__()
        except Exception:
            logger.warning("LangSmith: could not start run for %s", name, exc_info=True)
            return await call_next(context)

        try:
            result = await call_next(context)
        except BaseException as exc:
            await self._finish(tracer, name, exc)
            raise

        try:
            run.end(
                outputs=_outputs(result),
                error="MCP tool returned an error" if result.is_error else None,
            )
        except Exception:
            logger.warning("LangSmith: could not record result of %s", name, exc_info=True)
        await self._finish(tracer, name, None)
        return result

    @staticmethod
    async def _finish(tracer: Any, name: str, exc: BaseException | None) -> None:
        try:
            await tracer.__aexit__(
                type(exc) if exc else None, exc, exc.__traceback__ if exc else None
            )
        except Exception:
            logger.warning("LangSmith: could not finish run for %s", name, exc_info=True)


def _outputs(result: Any) -> dict:
    # `content` is the same payload again as a JSON string, so send it only when
    # there is no structured form. Some results (NAV series) are large.
    if result.structured_content is not None:
        return result.structured_content
    return {"content": [block.model_dump(mode="json") for block in result.content]}


def setup_tracing(mcp: FastMCP) -> bool:
    """Attach tool tracing to `mcp` if LANGSMITH_TRACING=true. Returns whether it did."""
    if os.environ.get("LANGSMITH_TRACING", "").strip() != "true":
        return False
    # stderr, not stdout: stdout carries the protocol in stdio mode.
    if not os.environ.get("LANGSMITH_API_KEY"):
        sys.stderr.write(
            "NAV MCP: LANGSMITH_TRACING is true but LANGSMITH_API_KEY is not set; "
            "running without tracing.\n"
        )
        return False
    try:
        import langsmith  # noqa: F401
    except ImportError as exc:
        sys.stderr.write(f"NAV MCP: running without tracing, langsmith import failed: {exc}\n")
        return False
    mcp.add_middleware(LangSmithToolTracing())
    sys.stderr.write("NAV MCP: LangSmith tool tracing is on.\n")
    return True

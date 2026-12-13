"""Tests that MCP tool handlers offload blocking VMS calls off the asyncio event loop."""

import asyncio
import contextvars
import time
import unittest

from fastmcp import FastMCP

from vast_admin_mcp.mcp_server import _install_threadpool_tool_offload


class TestNonBlockingTools(unittest.TestCase):
    def test_offloaded_tools_do_not_block_event_loop_and_preserve_contextvars(self):
        mcp = FastMCP("test-nonblocking")
        _install_threadpool_tool_offload(mcp)

        req_token = contextvars.ContextVar("req_token", default="missing")

        @mcp.tool(name="slow_blocking_vast", description="Simulated blocking VMS call")
        async def slow_blocking_mcp(cluster: str, top: int = 10) -> str:
            """Simulated sync VMS call inside async def."""
            time.sleep(0.15)
            return f"{cluster}:{top}:{req_token.get()}"

        async def scenario():
            # Verify FastMCP schema is preserved
            tools = await mcp.list_tools()
            self.assertEqual(len(tools), 1)
            self.assertEqual(tools[0].name, "slow_blocking_vast")
            self.assertEqual(tools[0].parameters["required"], ["cluster"])
            self.assertEqual(tools[0].parameters["properties"]["top"]["default"], 10)

            req_token.set("bearer_alice")
            t0 = time.monotonic()
            health_elapsed_ms = None

            async def simulated_health_probe():
                nonlocal health_elapsed_ms
                await asyncio.sleep(0.02)
                health_elapsed_ms = (time.monotonic() - t0) * 1000

            results = await asyncio.gather(
                mcp.call_tool("slow_blocking_vast", {"cluster": "var201", "top": 5}),
                mcp.call_tool("slow_blocking_vast", {"cluster": "var202", "top": 5}),
                mcp.call_tool("slow_blocking_vast", {"cluster": "var203", "top": 5}),
                mcp.call_tool("slow_blocking_vast", {"cluster": "var204", "top": 5}),
                simulated_health_probe(),
            )
            total_ms = (time.monotonic() - t0) * 1000

            # Health probe must finish promptly without waiting for blocking tools
            self.assertIsNotNone(health_elapsed_ms)
            self.assertLess(
                health_elapsed_ms,
                100,
                f"Event loop was blocked: health probe took {health_elapsed_ms:.1f}ms",
            )
            # 4 x 150ms blocking calls should run concurrently (< 450ms, not 600ms+)
            self.assertLess(
                total_ms,
                450,
                f"Tools serialized instead of running concurrently ({total_ms:.1f}ms)",
            )

            texts = [r.content[0].text for r in results[:4]]
            self.assertEqual(
                texts,
                [
                    "var201:5:bearer_alice",
                    "var202:5:bearer_alice",
                    "var203:5:bearer_alice",
                    "var204:5:bearer_alice",
                ],
            )

        asyncio.run(scenario())


if __name__ == "__main__":
    unittest.main()

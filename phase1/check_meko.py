import asyncio
import json
import os
import re
from typing import Any

import httpx
from dotenv import load_dotenv
from mcp import ClientSession
from mcp.client.streamable_http import streamable_http_client
from rich.console import Console
from rich.table import Table

load_dotenv()
console = Console()

UUID_RE = re.compile(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}")


def _extract_text(result: Any) -> str:
    return "\n".join(getattr(c, "text", str(c)) for c in getattr(result, "content", []))


def _extract_uuid(text: str) -> str | None:
    try:
        parsed = json.loads(text)
        if isinstance(parsed, dict):
            for key in ("conversation_id", "id", "memory_id"):
                if isinstance(parsed.get(key), str) and UUID_RE.fullmatch(parsed[key]):
                    return parsed[key]
            nested = parsed.get("data")
            if isinstance(nested, dict):
                for key in ("conversation_id", "id"):
                    if isinstance(nested.get(key), str) and UUID_RE.fullmatch(nested[key]):
                        return nested[key]
    except Exception:
        pass
    match = UUID_RE.search(text)
    return match.group(0) if match else None


async def verify_meko_connection() -> None:
    url = os.getenv("MEKO_MCP_URL", "https://mcp.mekodata.ai/mcp")
    api_key = os.getenv("MEKO_API_KEY", "")
    shared_dp = os.getenv("MEKO_DATAPACK_SHARED", "fleet_antibodies")

    if not api_key or "replace_with_your_key" in api_key:
        console.print("[bold red]ERROR:[/bold red] Set MEKO_API_KEY in your .env file first.")
        return

    base_headers = {
        "Authorization": f"Bearer {api_key}",
        "User-Agent": "meko-mcp-installer/1.0",
    }

    console.print(f"[cyan]Connecting to Meko MCP Server:[/cyan] {url}")
    async with httpx.AsyncClient(headers=base_headers, timeout=30.0) as http_client:
        async with streamable_http_client(url, http_client=http_client) as streams:
            read_stream, write_stream = streams[0], streams[1]
            async with ClientSession(read_stream, write_stream) as session:
                await session.initialize()

                tools_resp = await session.list_tools()
                schemas = {t.name: (t.input_schema or {}) for t in tools_resp.tools}

                table = Table(title="Verified Meko MCP Tools & Live Schemas")
                table.add_column("Tool Name", style="bold green")
                table.add_column("Required Args", style="cyan")
                for name in ("datapack_list", "conversation_create", "memory_add", "memory_search", "context_search"):
                    if name in schemas:
                        req = ", ".join(schemas[name].get("required", [])) or "none"
                        table.add_row(name, req)
                console.print(table)

                # 1. Discover datapack ID for fleet_antibodies
                dp_id: str | None = None
                if "datapack_list" in schemas:
                    dp_res = await session.call_tool("datapack_list", arguments={})
                    dp_text = _extract_text(dp_res)
                    try:
                        dp_data = json.loads(dp_text)
                        items = dp_data if isinstance(dp_data, list) else dp_data.get("datapacks", dp_data.get("items", []))
                        for item in items:
                            if isinstance(item, dict) and item.get("name") == shared_dp:
                                dp_id = str(item.get("id"))
                                break
                    except Exception:
                        pass
                    console.print(f"[cyan]Target Datapack:[/cyan] {shared_dp} (id={dp_id or 'default'})")

    # 2. Open session scoped to fleet_antibodies and write a real memory via conversation_create -> memory_add
    scoped_headers = dict(base_headers)
    if dp_id:
        scoped_headers["X-Datapack-Id"] = dp_id
        scoped_headers["X-Meko-Datapack"] = dp_id

    async with httpx.AsyncClient(headers=scoped_headers, timeout=30.0) as http_client:
        async with streamable_http_client(url, http_client=http_client) as streams:
            read_stream, write_stream = streams[0], streams[1]
            async with ClientSession(read_stream, write_stream) as session:
                await session.initialize()
                tools_resp = await session.list_tools()
                schemas = {t.name: (t.input_schema or {}) for t in tools_resp.tools}

                conv_props = schemas.get("conversation_create", {}).get("properties", {})
                conv_args: dict[str, Any] = {}
                if "title" in conv_props:
                    conv_args["title"] = f"PlanVigil-{shared_dp}"
                if dp_id and "datapack_id" in conv_props:
                    conv_args["datapack_id"] = dp_id

                conv_res = await session.call_tool("conversation_create", arguments=conv_args)
                conv_text = _extract_text(conv_res)
                conv_id = _extract_uuid(conv_text)

                if not conv_id:
                    console.print(f"[bold red]conversation_create output:[/bold red] {conv_text}")
                    return

                mem_props = schemas.get("memory_add", {}).get("properties", {})
                mem_args: dict[str, Any] = {
                    "conversation_id": conv_id,
                    "text": (
                        "PlanVigil Live Sync Verified: Dual-cluster query-plan immune network "
                        "connected to Meko Cloud shared memory."
                    ),
                }
                if dp_id and "datapack_id" in mem_props:
                    mem_args["datapack_id"] = dp_id

                mem_res = await session.call_tool("memory_add", arguments=mem_args)
                mem_text = _extract_text(mem_res)

                if "validation error" in mem_text.lower() or "error" in mem_text.lower():
                    console.print(f"[bold red]Meko Write Error:[/bold red] {mem_text}")
                else:
                    console.print(f"\n[bold green]LIVE MEKO CLOUD MEMORY SAVED ({shared_dp}):[/bold green]\n{mem_text}")


if __name__ == "__main__":
    asyncio.run(verify_meko_connection())

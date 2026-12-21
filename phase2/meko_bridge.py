import hashlib
import json
import os
import pathlib
import re
from datetime import datetime, timezone
from typing import Any

import httpx
from dotenv import load_dotenv
from mcp import ClientSession
from mcp.client.streamable_http import streamable_http_client

load_dotenv()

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


class MekoImmuneBridge:
    """3-Tier Meko MCP Memory Spine with 7-Field Context-Aware Antibodies & Confidence Lifecycle."""

    def __init__(self) -> None:
        self.url = os.getenv("MEKO_MCP_URL", "https://mcp.mekodata.ai/mcp")
        self.api_key = os.getenv("MEKO_API_KEY", "")
        self.dp_cluster_a = os.getenv("MEKO_DATAPACK_CLUSTER_A", "cluster_a_private")
        self.dp_cluster_b = os.getenv("MEKO_DATAPACK_CLUSTER_B", "cluster_b_private")
        self.dp_shared = os.getenv("MEKO_DATAPACK_SHARED", "fleet_antibodies")
        self.audit_path = pathlib.Path("phase2_meko_audit.json")

        self._local_store: dict[str, list[dict[str, Any]]] = {
            self.dp_cluster_a: [],
            self.dp_cluster_b: [],
            self.dp_shared: [],
        }
        self._datapack_ids: dict[str, str] = {}
        self._conversation_ids: dict[str, str] = {}
        self.decision_traces: list[dict[str, Any]] = []
        self.meko_online = False

    def _headers(self, dp_id: str | None = None) -> dict[str, str]:
        headers = {
            "Authorization": f"Bearer {self.api_key}",
            "User-Agent": "meko-mcp-installer/1.0",
        }
        if dp_id:
            headers["X-Datapack-Id"] = dp_id
            headers["X-Meko-Datapack"] = dp_id
        return headers

    def _has_valid_key(self) -> bool:
        return bool(self.api_key) and "replace_with_your_key" not in self.api_key

    async def _discover_datapacks(self, session: ClientSession, schemas: dict[str, Any]) -> None:
        if self._datapack_ids or "datapack_list" not in schemas:
            return
        res = await session.call_tool("datapack_list", arguments={})
        raw = _extract_text(res)
        try:
            data = json.loads(raw)
            items = data if isinstance(data, list) else data.get("datapacks", data.get("items", []))
            for item in items:
                if isinstance(item, dict) and item.get("name") and item.get("id"):
                    self._datapack_ids[str(item["name"])] = str(item["id"])
        except Exception:
            pass

    async def _write_meko_memory(self, target_dp: str, text_payload: str, promote: bool = False) -> str:
        if not self._has_valid_key():
            return "LOCAL_MIRROR_NO_KEY"

        try:
            if not self._datapack_ids:
                async with httpx.AsyncClient(headers=self._headers(), timeout=20.0) as client:
                    async with streamable_http_client(self.url, http_client=client) as streams:
                        async with ClientSession(streams[0], streams[1]) as session:
                            await session.initialize()
                            tools_resp = await session.list_tools()
                            schemas = {t.name: (t.input_schema or {}) for t in tools_resp.tools}
                            await self._discover_datapacks(session, schemas)

            dp_id = self._datapack_ids.get(target_dp)

            async with httpx.AsyncClient(headers=self._headers(dp_id), timeout=20.0) as client:
                async with streamable_http_client(self.url, http_client=client) as streams:
                    async with ClientSession(streams[0], streams[1]) as session:
                        await session.initialize()
                        tools_resp = await session.list_tools()
                        schemas = {t.name: (t.input_schema or {}) for t in tools_resp.tools}

                        conv_id = self._conversation_ids.get(target_dp)
                        if not conv_id and "conversation_create" in schemas:
                            conv_props = schemas["conversation_create"].get("properties", {})
                            conv_args: dict[str, Any] = {}
                            if "title" in conv_props:
                                conv_args["title"] = f"PlanVigil-{target_dp}"
                            if dp_id and "datapack_id" in conv_props:
                                conv_args["datapack_id"] = dp_id
                            conv_res = await session.call_tool("conversation_create", arguments=conv_args)
                            conv_id = _extract_uuid(_extract_text(conv_res))
                            if conv_id:
                                self._conversation_ids[target_dp] = conv_id

                        if not conv_id:
                            return "FAILED_CONVERSATION_CREATE"

                        mem_props = schemas.get("memory_add", {}).get("properties", {})
                        mem_args: dict[str, Any] = {
                            "conversation_id": conv_id,
                            "text": text_payload,
                        }
                        if dp_id and "datapack_id" in mem_props:
                            mem_args["datapack_id"] = dp_id

                        mem_res = await session.call_tool("memory_add", arguments=mem_args)
                        mem_text = _extract_text(mem_res)

                        if "validation error" in mem_text.lower():
                            return f"VALIDATION_ERROR: {mem_text[:140]}"

                        if promote and "memory_promote" in schemas:
                            mem_uuid = _extract_uuid(mem_text)
                            prom_props = schemas["memory_promote"].get("properties", {})
                            prom_args: dict[str, Any] = {}
                            if mem_uuid and "memory_id" in prom_props:
                                prom_args["memory_id"] = mem_uuid
                            if mem_uuid and "memory_ids" in prom_props:
                                prom_args["memory_ids"] = [mem_uuid]
                            if prom_args:
                                await session.call_tool("memory_promote", arguments=prom_args)

                        self.meko_online = True
                        return f"MEKO_CLOUD_SYNCED (conv={conv_id[:8]})"
        except Exception as exc:
            return f"LOCAL_MIRROR_FALLBACK ({type(exc).__name__})"

    async def _search_meko_memory(self, target_dp: str, query_text: str) -> str:
        if not self._has_valid_key():
            return "LOCAL_MIRROR"
        try:
            dp_id = self._datapack_ids.get(target_dp)
            async with httpx.AsyncClient(headers=self._headers(dp_id), timeout=20.0) as client:
                async with streamable_http_client(self.url, http_client=client) as streams:
                    async with ClientSession(streams[0], streams[1]) as session:
                        await session.initialize()
                        tools_resp = await session.list_tools()
                        schemas = {t.name: (t.input_schema or {}) for t in tools_resp.tools}
                        tool_name = "memory_search" if "memory_search" in schemas else "context_search"
                        props = schemas.get(tool_name, {}).get("properties", {})
                        args: dict[str, Any] = {"query": query_text}
                        if dp_id and "datapack_id" in props:
                            args["datapack_id"] = dp_id
                        res = await session.call_tool(tool_name, arguments=args)
                        self.meko_online = True
                        return _extract_text(res)[:160]
        except Exception as exc:
            return f"LOCAL_MIRROR ({type(exc).__name__})"

    def record_trace(
        self,
        agent: str,
        cluster: str,
        action: str,
        datapack_accessed: str,
        blocked_datapacks: list[str],
        detail: dict[str, Any],
    ) -> dict[str, Any]:
        entry = {
            "trace_id": hashlib.sha256(
                f"{datetime.now(timezone.utc).isoformat()}-{agent}-{action}".encode()
            ).hexdigest()[:12],
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "agent": agent,
            "cluster": cluster,
            "action": action,
            "datapack_accessed": datapack_accessed,
            "blocked_datapacks": blocked_datapacks,
            "detail": detail,
        }
        self.decision_traces.append(entry)
        self._flush_audit()
        return entry

    async def write_private_telemetry(self, cluster_name: str, payload: dict[str, Any]) -> None:
        target_dp = self.dp_cluster_a if cluster_name == "cluster_a" else self.dp_cluster_b
        other_dp = self.dp_cluster_b if cluster_name == "cluster_a" else self.dp_cluster_a

        self._local_store[target_dp].append(payload)
        summary_text = (
            f"[PRIVATE:{cluster_name}] state={payload.get('state')} "
            f"skew={payload.get('skew_ratio')}x latency={payload.get('execution_ms')}ms "
            f"raw_query={payload.get('raw_query', '')[:120]}"
        )
        sync_status = await self._write_meko_memory(target_dp, summary_text, promote=False)
        self.record_trace(
            agent="SentinelAgent",
            cluster=cluster_name,
            action="WRITE_PRIVATE_PRODROME",
            datapack_accessed=target_dp,
            blocked_datapacks=[other_dp],
            detail={
                "skew_ratio": payload.get("skew_ratio"),
                "state": payload.get("state"),
                "meko_status": sync_status,
            },
        )

    @staticmethod
    def format_antibody_memory(ab: dict[str, Any]) -> str:
        """Render the 7-field Context-Aware Antibody into a compact ~175-token Meko memory string."""
        return (
            f"ANTIBODY[{ab['ast_hash']}] status={ab.get('status', 'ACTIVE')} "
            f"conf={ab.get('confidence_score', 0.75):.2f} confirmed={','.join(ab.get('confirmed_clusters', []))} | "
            f"schema={ab.get('schema_hash', 'any')} table={ab['table_name']} "
            f"cols={','.join(ab['correlated_columns'])} min_rows={ab.get('min_rows_required', 10000)} "
            f"skew>={ab['trigger_skew_threshold']}x | cause={ab.get('root_cause_class', 'CORRELATED_PREDICATE_SKEW')} "
            f"cure=\"{ab['cure_sql']}\" | speedup={ab['verified_speedup_x']}x "
            f"rollback_if_cost_ratio>={ab.get('max_allowed_cost_ratio', 0.90)}"
        )

    async def promote_antibody(self, antibody: dict[str, Any]) -> str:
        antibody.setdefault("status", "ACTIVE")
        antibody.setdefault("confidence_score", 0.75)
        antibody.setdefault("confirmed_clusters", ["cluster_a"])
        antibody.setdefault("min_rows_required", 10000)
        antibody.setdefault("max_allowed_cost_ratio", 0.90)
        antibody.setdefault("root_cause_class", "CORRELATED_PREDICATE_SKEW")

        compact_memory = self.format_antibody_memory(antibody)
        antibody["compact_memory"] = compact_memory

        # Replace existing entry for same ast_hash or append
        self._local_store[self.dp_shared] = [
            ab for ab in self._local_store[self.dp_shared] if ab["ast_hash"] != antibody["ast_hash"]
        ]
        self._local_store[self.dp_shared].append(antibody)

        sync_status = await self._write_meko_memory(self.dp_shared, compact_memory, promote=True)
        self.record_trace(
            agent="SanitizerAgent",
            cluster="cluster_a",
            action="PROMOTE_CONTEXT_AWARE_ANTIBODY",
            datapack_accessed=self.dp_shared,
            blocked_datapacks=[self.dp_cluster_b],
            detail={
                "ast_hash": antibody["ast_hash"],
                "schema_hash": antibody.get("schema_hash"),
                "root_cause_class": antibody["root_cause_class"],
                "confidence_score": antibody["confidence_score"],
                "token_estimate": len(compact_memory.split()) * 2,
                "meko_status": sync_status,
            },
        )
        return compact_memory

    async def update_antibody_confidence(
        self,
        ast_hash: str,
        cluster_name: str,
        succeeded: bool,
        cost_drop_pct: float = 0.0,
    ) -> dict[str, Any] | None:
        """Reinforce antibody confidence across confirmed clusters, or quarantine on autoimmune rollback."""
        target_ab = next(
            (ab for ab in reversed(self._local_store[self.dp_shared]) if ab["ast_hash"] == ast_hash),
            None,
        )
        if not target_ab:
            return None

        forbidden_dp = self.dp_cluster_a if cluster_name == "cluster_b" else self.dp_cluster_b

        if succeeded:
            target_ab["confidence_score"] = min(0.99, round(float(target_ab.get("confidence_score", 0.75)) + 0.20, 2))
            confirmed = list(target_ab.get("confirmed_clusters", []))
            if cluster_name not in confirmed:
                confirmed.append(cluster_name)
            target_ab["confirmed_clusters"] = confirmed
            target_ab["compact_memory"] = self.format_antibody_memory(target_ab)

            sync_status = await self._write_meko_memory(
                self.dp_shared,
                f"REINFORCE[{ast_hash}] confirmed_by={cluster_name} new_conf={target_ab['confidence_score']:.2f} cost_drop={cost_drop_pct}%",
                promote=True,
            )
            self.record_trace(
                agent="InoculatorAgent",
                cluster=cluster_name,
                action="REINFORCE_ANTIBODY_CONFIDENCE",
                datapack_accessed=self.dp_shared,
                blocked_datapacks=[forbidden_dp],
                detail={
                    "ast_hash": ast_hash,
                    "new_confidence": target_ab["confidence_score"],
                    "confirmed_clusters": confirmed,
                    "cost_drop_pct": cost_drop_pct,
                    "meko_status": sync_status,
                },
            )
        else:
            target_ab["confidence_score"] = max(0.05, round(float(target_ab.get("confidence_score", 0.75)) - 0.40, 2))
            target_ab["status"] = "QUARANTINED"
            target_ab["compact_memory"] = self.format_antibody_memory(target_ab)

            sync_status = await self._write_meko_memory(
                self.dp_shared,
                f"QUARANTINE[{ast_hash}] tripped_by={cluster_name} status=QUARANTINED conf={target_ab['confidence_score']:.2f}",
                promote=True,
            )
            self.record_trace(
                agent="AutoimmuneSafetyGuard",
                cluster=cluster_name,
                action="QUARANTINED_FAULTY_ANTIBODY",
                datapack_accessed=self.dp_shared,
                blocked_datapacks=[forbidden_dp],
                detail={
                    "ast_hash": ast_hash,
                    "status": "QUARANTINED",
                    "new_confidence": target_ab["confidence_score"],
                    "meko_status": sync_status,
                },
            )
        return target_ab

    async def search_shared_antibodies(self, requesting_cluster: str, ast_hash: str) -> dict[str, Any] | None:
        forbidden_dp = self.dp_cluster_a if requesting_cluster == "cluster_b" else self.dp_cluster_b
        cloud_hit = await self._search_meko_memory(self.dp_shared, f"ANTIBODY[{ast_hash}]")

        matched = next(
            (ab for ab in reversed(self._local_store[self.dp_shared]) if ab["ast_hash"] == ast_hash),
            None,
        )
        self.record_trace(
            agent="InoculatorAgent",
            cluster=requesting_cluster,
            action="SEARCH_SHARED_ANTIBODIES",
            datapack_accessed=self.dp_shared,
            blocked_datapacks=[forbidden_dp],
            detail={
                "ast_hash": ast_hash,
                "antibody_found": matched is not None,
                "antibody_status": matched.get("status") if matched else None,
                "privacy_enforced": f"Denied read access to {forbidden_dp}",
                "meko_search_status": cloud_hit,
            },
        )
        return matched

    def _flush_audit(self) -> None:
        self.audit_path.write_text(
            json.dumps(
                {
                    "meko_endpoint": self.url,
                    "meko_connected": self.meko_online,
                    "datapack_ids": self._datapack_ids,
                    "conversation_ids": self._conversation_ids,
                    "datapacks": {
                        "private_a": self.dp_cluster_a,
                        "private_b": self.dp_cluster_b,
                        "shared_fleet": self.dp_shared,
                    },
                    "shared_antibodies": self._local_store[self.dp_shared],
                    "decision_traces": self.decision_traces,
                },
                indent=2,
            ),
            encoding="utf-8",
        )

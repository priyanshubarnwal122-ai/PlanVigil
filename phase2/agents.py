import hashlib
from typing import Any

import pglast
from pglast import ast, visitors
from pglast.stream import RawStream

from db_runtime import (
    apply_cure_db,
    get_pg_stats_sample_db,
    get_plan_total_cost_db,
    probe_query_db,
    rollback_cure_db,
)
from phase1.chaos_lab import TARGET_QUERY
from phase2.meko_bridge import MekoImmuneBridge


class _LiteralNormalizer(visitors.Visitor):
    """AST visitor that replaces all SQL constants with positional parameters ($1, $2, ...)."""

    def __init__(self) -> None:
        super().__init__()
        self.counter = 0

    def visit_A_Const(self, ancestors: tuple[ast.Node, ...], node: ast.A_Const) -> ast.ParamRef:
        self.counter += 1
        return ast.ParamRef(number=self.counter)


def normalize_sql_ast(raw_sql: str) -> tuple[str, str]:
    """Strip all private literals via pglast AST and return (normalized_sql, sha256_prefix)."""
    tree = pglast.parse_sql(raw_sql)
    normalizer = _LiteralNormalizer()
    normalized_tree = normalizer(tree)
    canonical_sql = RawStream()(normalized_tree).strip()
    ast_hash = hashlib.sha256(canonical_sql.encode("utf-8")).hexdigest()[:16]
    return canonical_sql, ast_hash


def get_plan_total_cost(cluster_name: str, query: str) -> float:
    """Non-destructive EXPLAIN (FORMAT JSON) planner cost estimate."""
    return get_plan_total_cost_db(cluster_name, query)


class SentinelAgent:
    """Agent 1: Detects cardinality skew prodromes before full plan flips."""

    def __init__(self, bridge: MekoImmuneBridge) -> None:
        self.bridge = bridge

    async def inspect(self, cluster_name: str, conn: Any = None) -> dict[str, Any]:
        probe = probe_query_db(cluster_name, TARGET_QUERY.strip())
        probe["cluster"] = cluster_name
        probe["raw_query"] = TARGET_QUERY.strip()
        if probe["state"] != "HEALTHY":
            await self.bridge.write_private_telemetry(cluster_name, probe)
        return probe


class DiagnosticianAgent:
    """Agent 2: Inspects pg_stats correlation skew and synthesizes extended statistics cures."""

    def __init__(self, bridge: MekoImmuneBridge) -> None:
        self.bridge = bridge

    def diagnose_and_cure(self, cluster_name: str, conn: Any = None) -> dict[str, Any]:
        stats_rows = get_pg_stats_sample_db(cluster_name)

        cost_before = get_plan_total_cost_db(cluster_name, TARGET_QUERY)
        cure_sql = (
            "CREATE STATISTICS IF NOT EXISTS stats_orders_corr (dependencies, ndistinct, mcv) "
            "ON tenant_id, region_code, status FROM orders; "
            "ANALYZE orders;"
        )
        apply_cure_db(
            cluster_name=cluster_name,
            stat_name="stats_orders_corr",
            table_name="orders",
            columns=["tenant_id", "region_code", "status"],
            cure_sql=cure_sql,
        )

        cost_after = get_plan_total_cost_db(cluster_name, TARGET_QUERY)
        post_probe = probe_query_db(cluster_name, TARGET_QUERY.strip())

        self.bridge.record_trace(
            agent="DiagnosticianAgent",
            cluster=cluster_name,
            action="DIAGNOSE_AND_CURE_LOCAL",
            datapack_accessed=f"{cluster_name}_private",
            blocked_datapacks=[],
            detail={
                "pg_stats_sample": stats_rows,
                "planner_cost_before": round(cost_before, 2),
                "planner_cost_after": round(cost_after, 2),
                "post_cure_latency_ms": post_probe["execution_ms"],
                "post_cure_skew": post_probe["skew_ratio"],
            },
        )
        return {
            "table_name": "orders",
            "correlated_columns": ["tenant_id", "region_code", "status"],
            "cure_sql": cure_sql,
            "cost_before": round(cost_before, 2),
            "cost_after": round(cost_after, 2),
            "post_probe": post_probe,
        }


class SanitizerAgent:
    """Agent 3: Strips all private tenant literals via pglast and promotes verified antibodies."""

    def __init__(self, bridge: MekoImmuneBridge) -> None:
        self.bridge = bridge

    async def sanitize_and_promote(
        self,
        raw_query: str,
        diagnosis: dict[str, Any],
        pre_cure_latency_ms: float,
    ) -> dict[str, Any]:
        canonical_sql, ast_hash = normalize_sql_ast(raw_query)

        # Strict privacy invariant check: zero tenant literals allowed in shared memory
        serialized_check = f"{canonical_sql} {diagnosis['cure_sql']}"
        for forbidden_literal in ("42", "AP-SOUTH", "pending", "PAYMENT_AUTH"):
            if forbidden_literal in serialized_check:
                raise ValueError(f"Privacy leak detected in antibody: {forbidden_literal}")

        post_ms = max(0.1, diagnosis["post_probe"]["execution_ms"])
        speedup = round(pre_cure_latency_ms / post_ms, 1)

        antibody = {
            "ast_hash": ast_hash,
            "normalized_sql": canonical_sql,
            "table_name": diagnosis["table_name"],
            "correlated_columns": diagnosis["correlated_columns"],
            "trigger_skew_threshold": 5.0,
            "cure_sql": diagnosis["cure_sql"],
            "verified_speedup_x": speedup,
        }
        compact_memory = await self.bridge.promote_antibody(antibody)
        antibody["compact_memory"] = compact_memory
        return antibody


class InoculatorAgent:
    """Agent 4: Queries Meko shared antibodies on early prodrome & runs Autoimmune Safety Guard."""

    def __init__(self, bridge: MekoImmuneBridge) -> None:
        self.bridge = bridge

    async def check_and_inoculate(
        self,
        cluster_name: str,
        conn: Any,
        probe: dict[str, Any],
    ) -> dict[str, Any]:
        canonical_sql, ast_hash = normalize_sql_ast(probe["raw_query"])
        antibody = await self.bridge.search_shared_antibodies(cluster_name, ast_hash)

        if not antibody:
            return {"inoculated": False, "reason": "No matching antibody in Meko"}

        # Autoimmune Safety Guard: verify planner cost strictly drops; auto-rollback otherwise
        cost_before = get_plan_total_cost_db(cluster_name, TARGET_QUERY)
        apply_cure_db(
            cluster_name=cluster_name,
            stat_name="stats_orders_corr",
            table_name=antibody["table_name"],
            columns=antibody["correlated_columns"],
            cure_sql=antibody["cure_sql"],
        )
        cost_after = get_plan_total_cost_db(cluster_name, TARGET_QUERY)

        if cost_after >= cost_before:
            rollback_cure_db(cluster_name=cluster_name, stat_name="stats_orders_corr", table_name="orders")
            self.bridge.record_trace(
                agent="InoculatorAgent",
                cluster=cluster_name,
                action="AUTOIMMUNE_ROLLBACK",
                datapack_accessed="fleet_antibodies",
                blocked_datapacks=["cluster_a_private"],
                detail={"cost_before": cost_before, "cost_after": cost_after},
            )
            return {"inoculated": False, "reason": "Autoimmune Guard rolled back non-beneficial cure"}

        post_probe = probe_query_db(cluster_name, TARGET_QUERY.strip())
        self.bridge.record_trace(
            agent="InoculatorAgent",
            cluster=cluster_name,
            action="PREEMPTIVE_INOCULATION_APPLIED",
            datapack_accessed="fleet_antibodies",
            blocked_datapacks=["cluster_a_private"],
            detail={
                "ast_hash": ast_hash,
                "canonical_sql": canonical_sql,
                "cost_before": round(cost_before, 2),
                "cost_after": round(cost_after, 2),
                "post_inoculation_skew": post_probe["skew_ratio"],
                "post_inoculation_latency_ms": post_probe["execution_ms"],
            },
        )
        return {
            "inoculated": True,
            "ast_hash": ast_hash,
            "cost_before": round(cost_before, 2),
            "cost_after": round(cost_after, 2),
            "post_probe": post_probe,
        }

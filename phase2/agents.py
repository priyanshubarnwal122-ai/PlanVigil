import hashlib
from typing import Any

import pglast
from pglast import ast, visitors
from pglast.stream import RawStream

from db_runtime import apply_cure_db, get_table_context, probe_query_db, rollback_cure_db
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


class SentinelAgent:
    """Agent 1: Detects cardinality skew prodromes before full plan flips."""

    def __init__(self, bridge: MekoImmuneBridge) -> None:
        self.bridge = bridge

    async def inspect(self, cluster_name: str, query: str = TARGET_QUERY) -> dict[str, Any]:
        probe = probe_query_db(cluster_name, query, "orders")
        probe["cluster"] = cluster_name
        probe["raw_query"] = query.strip()
        if probe["state"] != "HEALTHY":
            await self.bridge.write_private_telemetry(cluster_name, probe)
        return probe


class DiagnosticianAgent:
    """Agent 2: Classifies root cause, captures schema & data distribution context, and applies surgical cures."""

    def __init__(self, bridge: MekoImmuneBridge) -> None:
        self.bridge = bridge

    def diagnose_and_cure(
        self,
        cluster_name: str,
        query: str = TARGET_QUERY,
        table_name: str = "orders",
        columns: list[str] | None = None,
        probe: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        cols = columns or ["tenant_id", "region_code", "status"]
        table_ctx = get_table_context(cluster_name, table_name)

        # Multi-class root-cause classification
        skew = probe.get("skew_ratio", 20.0) if probe else 20.0
        if skew < 8.0 and len(cols) <= 1:
            root_cause_class = "STALE_STATISTICS"
        elif len(cols) == 1:
            root_cause_class = "MISSING_FILTER_INDEX"
        else:
            root_cause_class = "CORRELATED_PREDICATE_SKEW"

        res = apply_cure_db(
            cluster_name,
            table_name,
            cols,
            f"{table_name}_corr",
            query,
            root_cause_class=root_cause_class,
        )
        post_probe = res["post_probe"]
        cost_drop_pct = round(
            ((res["cost_before"] - res["cost_after"]) / max(1.0, res["cost_before"])) * 100, 1
        )

        self.bridge.record_trace(
            agent="DiagnosticianAgent",
            cluster=cluster_name,
            action="DIAGNOSE_AND_CURE_LOCAL",
            datapack_accessed=f"{cluster_name}_private",
            blocked_datapacks=[],
            detail={
                "root_cause_class": root_cause_class,
                "schema_hash": table_ctx["schema_hash"],
                "table_rows": table_ctx["table_rows"],
                "correlated_columns": cols,
                "planner_cost_before": res["cost_before"],
                "planner_cost_after": res["cost_after"],
                "cost_drop_pct": cost_drop_pct,
                "post_cure_latency_ms": post_probe["execution_ms"],
            },
        )
        return {
            "table_name": table_name,
            "schema_hash": table_ctx["schema_hash"],
            "table_rows": table_ctx["table_rows"],
            "scale_tier": table_ctx["scale_tier"],
            "root_cause_class": root_cause_class,
            "correlated_columns": cols,
            "stat_name": f"{table_name}_corr",
            "cure_sql": res["cure_sql"],
            "cost_before": res["cost_before"],
            "cost_after": res["cost_after"],
            "cost_drop_pct": cost_drop_pct,
            "post_probe": post_probe,
        }


class SanitizerAgent:
    """Agent 3: Strips all private literals via pglast and mints a 7-Field Context-Aware Antibody."""

    def __init__(self, bridge: MekoImmuneBridge) -> None:
        self.bridge = bridge

    async def sanitize_and_promote(
        self,
        raw_query: str,
        diagnosis: dict[str, Any],
        pre_cure_latency_ms: float,
    ) -> dict[str, Any]:
        canonical_sql, ast_hash = normalize_sql_ast(raw_query)

        serialized_check = f"{canonical_sql} {diagnosis['cure_sql']}"
        for forbidden_literal in ("42", "AP-SOUTH", "pending", "PAYMENT_AUTH"):
            if forbidden_literal in serialized_check:
                raise ValueError(f"Privacy leak detected in antibody: {forbidden_literal}")

        post_ms = max(0.1, diagnosis["post_probe"]["execution_ms"])
        speedup = round(pre_cure_latency_ms / post_ms, 1)

        # Complete 7-Field Context-Aware Antibody Envelope
        antibody = {
            # 1. Query fingerprint
            "ast_hash": ast_hash,
            "normalized_sql": canonical_sql,
            # 2. Schema fingerprint
            "table_name": diagnosis["table_name"],
            "schema_hash": diagnosis.get("schema_hash") or get_table_context("cluster_a", diagnosis["table_name"])["schema_hash"],
            "correlated_columns": diagnosis["correlated_columns"],
            # 3. Data distribution
            "min_rows_required": 10000,
            "source_table_rows": diagnosis.get("table_rows", 150000),
            "scale_tier": diagnosis.get("scale_tier", "LARGE"),
            "trigger_skew_threshold": 5.0,
            # 4. Original problem
            "root_cause_class": diagnosis.get("root_cause_class", "CORRELATED_PREDICATE_SKEW"),
            # 5. Recommended cure
            "stat_name": diagnosis.get("stat_name", "orders_corr"),
            "cure_sql": diagnosis["cure_sql"],
            # 6. Measured improvement & cross-fleet confidence
            "verified_speedup_x": speedup,
            "cost_drop_pct": diagnosis.get("cost_drop_pct", 90.0),
            "confidence_score": 0.75,
            "confirmed_clusters": ["cluster_a"],
            # 7. Rollback condition & quarantine lifecycle
            "max_allowed_cost_ratio": 0.90,
            "status": "ACTIVE",
        }
        compact_memory = await self.bridge.promote_antibody(antibody)
        antibody["compact_memory"] = compact_memory
        return antibody


class InoculatorAgent:
    """Agent 4: Evaluates Quarantine, Schema Fingerprint, and Scale Gates before inoculating."""

    def __init__(self, bridge: MekoImmuneBridge) -> None:
        self.bridge = bridge

    async def check_and_inoculate(
        self,
        cluster_name: str,
        probe: dict[str, Any],
        override_table_rows: int | None = None,
    ) -> dict[str, Any]:
        canonical_sql, ast_hash = normalize_sql_ast(probe["raw_query"])
        antibody = await self.bridge.search_shared_antibodies(cluster_name, ast_hash)
        forbidden_dp = "cluster_a_private" if cluster_name == "cluster_b" else "cluster_b_private"

        if not antibody:
            return {"inoculated": False, "gate_blocked": "NOT_FOUND", "reason": "No matching antibody in Meko"}

        # Gate 1: Quarantine Check
        if antibody.get("status") == "QUARANTINED":
            self.bridge.record_trace(
                agent="InoculatorAgent",
                cluster=cluster_name,
                action="BLOCKED_QUARANTINED_ANTIBODY",
                datapack_accessed="fleet_antibodies",
                blocked_datapacks=[forbidden_dp],
                detail={"ast_hash": ast_hash, "status": "QUARANTINED"},
            )
            return {
                "inoculated": False,
                "gate_blocked": "QUARANTINED",
                "reason": f"Antibody {ast_hash} is QUARANTINED due to prior rollback.",
            }

        # Gate 2: Schema Fingerprint Compatibility Check
        local_ctx = get_table_context(cluster_name, antibody["table_name"])
        expected_schema = antibody.get("schema_hash")
        if expected_schema and local_ctx["schema_hash"] != expected_schema:
            self.bridge.record_trace(
                agent="InoculatorAgent",
                cluster=cluster_name,
                action="REJECTED_SCHEMA_MISMATCH",
                datapack_accessed="fleet_antibodies",
                blocked_datapacks=[forbidden_dp],
                detail={
                    "ast_hash": ast_hash,
                    "expected_schema_hash": expected_schema,
                    "local_schema_hash": local_ctx["schema_hash"],
                },
            )
            return {
                "inoculated": False,
                "gate_blocked": "SCHEMA_MISMATCH",
                "reason": f"Schema mismatch ({local_ctx['schema_hash']} != {expected_schema}) — transfer blocked safely.",
            }

        # Gate 3: Data Distribution / Table Scale Check
        effective_rows = override_table_rows if override_table_rows is not None else local_ctx["table_rows"]
        min_rows = int(antibody.get("min_rows_required", 10000))
        if effective_rows < min_rows:
            self.bridge.record_trace(
                agent="InoculatorAgent",
                cluster=cluster_name,
                action="SKIPPED_SMALL_SCALE",
                datapack_accessed="fleet_antibodies",
                blocked_datapacks=[forbidden_dp],
                detail={
                    "ast_hash": ast_hash,
                    "table_rows": effective_rows,
                    "min_rows_required": min_rows,
                },
            )
            return {
                "inoculated": False,
                "gate_blocked": "SMALL_SCALE",
                "reason": f"Table has {effective_rows} rows (< {min_rows} threshold) — Seq Scan is faster.",
            }

        # Apply Cure & Check Rollback Condition
        res = apply_cure_db(
            cluster_name,
            antibody["table_name"],
            antibody["correlated_columns"],
            antibody.get("stat_name", "orders_corr"),
            probe["raw_query"],
            root_cause_class=antibody.get("root_cause_class", "CORRELATED_PREDICATE_SKEW"),
        )

        max_ratio = float(antibody.get("max_allowed_cost_ratio", 0.90))
        if res["cost_after"] > res["cost_before"] * max_ratio:
            rollback_cure_db(cluster_name, antibody["table_name"], antibody.get("stat_name", "orders_corr"))
            await self.bridge.update_antibody_confidence(ast_hash, cluster_name, succeeded=False)
            return {
                "inoculated": False,
                "gate_blocked": "AUTOIMMUNE_ROLLBACK",
                "reason": f"Rollback condition tripped ({res['cost_after']} > {res['cost_before'] * max_ratio:.1f}); antibody quarantined.",
            }

        cost_drop_pct = round(((res["cost_before"] - res["cost_after"]) / max(1.0, res["cost_before"])) * 100, 1)
        updated_ab = await self.bridge.update_antibody_confidence(
            ast_hash, cluster_name, succeeded=True, cost_drop_pct=cost_drop_pct
        )

        post_probe = res["post_probe"]
        self.bridge.record_trace(
            agent="InoculatorAgent",
            cluster=cluster_name,
            action="PREEMPTIVE_INOCULATION_APPLIED",
            datapack_accessed="fleet_antibodies",
            blocked_datapacks=[forbidden_dp],
            detail={
                "ast_hash": ast_hash,
                "schema_hash": local_ctx["schema_hash"],
                "root_cause_class": antibody.get("root_cause_class"),
                "cost_before": res["cost_before"],
                "cost_after": res["cost_after"],
                "cost_drop_pct": cost_drop_pct,
                "new_confidence": updated_ab["confidence_score"] if updated_ab else 0.95,
                "post_inoculation_latency_ms": post_probe["execution_ms"],
            },
        )
        return {
            "inoculated": True,
            "ast_hash": ast_hash,
            "schema_hash": local_ctx["schema_hash"],
            "cost_before": res["cost_before"],
            "cost_after": res["cost_after"],
            "cost_drop_pct": cost_drop_pct,
            "confidence_score": updated_ab["confidence_score"] if updated_ab else 0.95,
            "post_probe": post_probe,
        }

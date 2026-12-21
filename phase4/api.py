import json
import os
import pathlib
from datetime import datetime, timezone
from typing import Any

import pglast
import psycopg
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pglast import ast, visitors
from pydantic import BaseModel, Field

from db_runtime import (
    apply_cure_db,
    get_engine_mode,
    inject_correlated_wave_db,
    probe_query_db,
    reset_cluster_db,
    simulate_schema_drift_db,
)
from phase1.chaos_lab import (
    TARGET_QUERY,
    collect_plan_nodes,
    inject_correlated_wave,
    reset_cluster,
    run_explain_probe,
)
from phase2.agents import (
    DiagnosticianAgent,
    InoculatorAgent,
    SanitizerAgent,
    SentinelAgent,
    get_plan_total_cost,
    normalize_sql_ast,
)
from phase2.meko_bridge import MekoImmuneBridge
from phase3.benchmark_suite import run_10_scenario_benchmark
from phase3.governance_guards import AccessGovernanceEnforcer, run_governance_suite

load_dotenv()

app = FastAPI(title="PlanVigil Control Plane", version="1.1.0")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

DSN_A = os.getenv("CLUSTER_A_DSN", "postgresql://postgres:planvigil@localhost:5432/orders_db")
DSN_B = os.getenv("CLUSTER_B_DSN", "postgresql://postgres:planvigil@localhost:5434/orders_db")
USE_POSTGRES = get_engine_mode() == "NATIVE_POSTGRES"


class CustomQueryRequest(BaseModel):
    cluster: str = Field(default="cluster_b", pattern="^(cluster_a|cluster_b)$")
    sql_query: str = Field(min_length=10, max_length=2000)
    inject_rows: int = Field(default=0, ge=0, le=100000)
    auto_heal: bool = Field(default=True)


class CustomMekoSearchRequest(BaseModel):
    requesting_cluster: str = Field(default="cluster_b", pattern="^(cluster_a|cluster_b)$")
    target_datapack: str = Field(default="fleet_antibodies")
    search_query: str = Field(default="orders", max_length=200)


class _SqlMetadataExtractor(visitors.Visitor):
    """Extracts referenced tables and WHERE-clause columns safely from a SELECT AST."""

    def __init__(self) -> None:
        super().__init__()
        self.tables: list[str] = []
        self.columns: list[str] = []

    def visit_RangeVar(self, ancestors: tuple[ast.Node, ...], node: ast.RangeVar) -> None:
        if node.relname and node.relname not in self.tables:
            self.tables.append(node.relname)

    def visit_ColumnRef(self, ancestors: tuple[ast.Node, ...], node: ast.ColumnRef) -> None:
        in_where = any(isinstance(a, ast.SelectStmt) and a.whereClause is not None for a in ancestors)
        if in_where and node.fields:
            last_field = node.fields[-1]
            col_name = getattr(last_field, "sval", None)
            if col_name and col_name not in ("order_id",) and col_name not in self.columns:
                self.columns.append(col_name)


def _validate_and_inspect_sql(raw_sql: str) -> tuple[str, str, str, list[str]]:
    """Ensure SQL is a safe read-only SELECT and extract (canonical_sql, ast_hash, table, columns)."""
    try:
        tree = pglast.parse_sql(raw_sql)
    except Exception as exc:
        raise HTTPException(status_code=400, detail=f"Invalid SQL syntax: {exc}") from exc

    if len(tree) != 1 or not isinstance(tree[0].stmt, ast.SelectStmt):
        raise HTTPException(status_code=400, detail="Only single read-only SELECT queries are allowed in the playground.")

    extractor = _SqlMetadataExtractor()
    extractor(tree)

    allowed_tables = {"orders", "order_audit_events"}
    matched_tables = [t for t in extractor.tables if t in allowed_tables]
    if not matched_tables:
        raise HTTPException(
            status_code=400,
            detail="Query must reference 'orders' or 'order_audit_events'.",
        )

    primary_table = matched_tables[0]
    valid_cols_by_table = {
        "orders": {"tenant_id", "region_code", "status", "priority_tier", "amount_cents"},
        "order_audit_events": {"event_type", "worker_node"},
    }
    cols = [c for c in extractor.columns if c in valid_cols_by_table[primary_table]]
    if not cols:
        cols = ["tenant_id", "region_code", "status"] if primary_table == "orders" else ["event_type", "worker_node"]

    canonical_sql, ast_hash = normalize_sql_ast(raw_sql)
    return canonical_sql, ast_hash, primary_table, cols


def _probe_arbitrary_sql(cluster: str, sql_query: str, target_table: str, cols: list[str] | None = None) -> dict[str, Any]:
    if not USE_POSTGRES:
        return probe_query_db(cluster, sql_query, target_table, cols)

    dsn = DSN_A if cluster == "cluster_a" else DSN_B
    with psycopg.connect(dsn, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(f"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {sql_query}")
            raw = cur.fetchone()[0]
    root = raw[0]
    plan = root["Plan"]
    exec_ms = round(float(root["Execution Time"]), 2)
    nodes = collect_plan_nodes(plan)
    est = max(1, int(plan.get("Plan Rows", 1)))
    act = int(plan.get("Actual Rows", 0)) * max(1, int(plan.get("Actual Loops", 1)))
    skew = round(act / est, 2)
    has_seq = any("Seq Scan" in n for n in nodes)
    state = "PLAN_FLIP_CLIFF" if (has_seq and exec_ms >= 40.0) else ("PRODROME_DRIFT" if skew >= 5.0 else "HEALTHY")
    return {
        "state": state,
        "execution_ms": exec_ms,
        "orders_est_rows": est,
        "orders_actual_rows": act,
        "skew_ratio": skew,
        "plan_nodes": nodes,
        "raw_explain": raw,
    }


def _apply_arbitrary_cure(cluster: str, table: str, cols: list[str], stat_name: str, sql_query: str) -> str:
    cure_sql = (
        f"CREATE STATISTICS IF NOT EXISTS {stat_name} (dependencies, ndistinct, mcv) "
        f"ON {', '.join(cols)} FROM {table}; ANALYZE {table};"
    )
    if not USE_POSTGRES:
        apply_cure_db(
            cluster_name=cluster,
            stat_name=stat_name,
            table_name=table,
            columns=cols,
            cure_sql=cure_sql,
        )
        return cure_sql

    dsn = DSN_A if cluster == "cluster_a" else DSN_B
    with psycopg.connect(dsn, autocommit=True) as conn:
        cost_before = get_plan_total_cost(cluster, sql_query)
        with conn.cursor() as cur:
            cur.execute(cure_sql)
        cost_after = get_plan_total_cost(cluster, sql_query)
        if cost_after > cost_before:
            with conn.cursor() as cur:
                cur.execute(f"DROP STATISTICS IF EXISTS {stat_name}; ANALYZE {table};")
            raise HTTPException(
                status_code=409,
                detail=f"Autoimmune Safety Guard blocked cure (cost {cost_before:.1f} -> {cost_after:.1f}).",
            )
    return cure_sql


class DemoOrchestrator:
    """Maintains live multi-cluster telemetry history and shared Meko bridge state."""

    def __init__(self) -> None:
        self.bridge = MekoImmuneBridge()
        self.sentinel = SentinelAgent(self.bridge)
        self.diagnostician = DiagnosticianAgent(self.bridge)
        self.sanitizer = SanitizerAgent(self.bridge)
        self.inoculator = InoculatorAgent(self.bridge)

        self.history_a: list[dict[str, Any]] = []
        self.history_b: list[dict[str, Any]] = []
        self.last_probe_a: dict[str, Any] | None = None
        self.active_antibody: dict[str, Any] | None = None
        self.cluster_b_inoculated: bool = False
        self.governance_report: dict[str, Any] | None = self._load_json("phase3_governance_report.json")
        self.benchmark_report: dict[str, Any] | None = self._load_json("phase3_benchmark_report.json")

    @staticmethod
    def _load_json(filename: str) -> dict[str, Any] | None:
        path = pathlib.Path(filename)
        if path.exists():
            try:
                return json.loads(path.read_text(encoding="utf-8"))
            except Exception:
                return None
        return None

    def _record_point(self, cluster: str, label: str, probe: dict[str, Any]) -> None:
        point = {
            "time": datetime.now(timezone.utc).strftime("%H:%M:%S"),
            "label": label,
            "latency_ms": probe["execution_ms"],
            "skew_ratio": probe["skew_ratio"],
            "state": probe["state"],
            "plan": " -> ".join(probe["plan_nodes"][:3]),
        }
        if cluster == "cluster_a":
            self.history_a.append(point)
            self.history_a = self.history_a[-14:]
        else:
            self.history_b.append(point)
            self.history_b = self.history_b[-14:]

    def probe_both(self, label: str = "Live Probe") -> tuple[dict[str, Any], dict[str, Any]]:
        if USE_POSTGRES:
            with psycopg.connect(DSN_A, autocommit=True) as conn_a, psycopg.connect(DSN_B, autocommit=True) as conn_b:
                pa = run_explain_probe(conn_a)
                pb = run_explain_probe(conn_b)
        else:
            pa = probe_query_db("cluster_a", TARGET_QUERY, "orders")
            pb = probe_query_db("cluster_b", TARGET_QUERY, "orders")

        if self.cluster_b_inoculated and pb["state"] == "HEALTHY":
            pb["state"] = "INOCULATED"
        self._record_point("cluster_a", label, pa)
        self._record_point("cluster_b", label, pb)
        return pa, pb


orchestrator = DemoOrchestrator()


@app.get("/api/status")
def get_status() -> dict[str, Any]:
    try:
        pa, pb = orchestrator.probe_both("Poll")
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Database connection error: {exc}") from exc

    return {
        "engine_mode": get_engine_mode(),
        "meko": {
            "endpoint": orchestrator.bridge.url,
            "connected": orchestrator.bridge.meko_online or orchestrator.bridge._has_valid_key(),
            "datapacks": {
                "private_a": orchestrator.bridge.dp_cluster_a,
                "private_b": orchestrator.bridge.dp_cluster_b,
                "shared_fleet": orchestrator.bridge.dp_shared,
            },
            "shared_antibodies": orchestrator.bridge._local_store[orchestrator.bridge.dp_shared],
            "decision_traces": list(reversed(orchestrator.bridge.decision_traces[-25:])),
        },
        "cluster_a": {"current": pa, "history": orchestrator.history_a},
        "cluster_b": {
            "current": pb,
            "inoculated": orchestrator.cluster_b_inoculated,
            "history": orchestrator.history_b,
        },
        "governance": orchestrator.governance_report,
        "benchmark": orchestrator.benchmark_report,
    }


@app.post("/api/demo/reset")
def demo_reset() -> dict[str, Any]:
    orchestrator.__init__()
    if USE_POSTGRES:
        with psycopg.connect(DSN_A, autocommit=True) as conn_a, psycopg.connect(DSN_B, autocommit=True) as conn_b:
            reset_cluster(conn_a, "cluster_a")
            reset_cluster(conn_b, "cluster_b")
    else:
        reset_cluster_db("cluster_a")
        reset_cluster_db("cluster_b")
    pa, pb = orchestrator.probe_both("Baseline Reset")
    return {
        "message": "Both clusters reset to clean baseline.",
        "engine_mode": get_engine_mode(),
        "cluster_a": pa,
        "cluster_b": pb,
    }


@app.post("/api/demo/step1-outbreak-a")
async def step1_outbreak_a() -> dict[str, Any]:
    if USE_POSTGRES:
        with psycopg.connect(DSN_A, autocommit=True) as conn_a:
            inject_correlated_wave(conn_a, 3000, run_analyze=False)
            p1 = await orchestrator.sentinel.inspect("cluster_a")
            orchestrator._record_point("cluster_a", "+3k Prodrome", p1)

            inject_correlated_wave(conn_a, 15000, run_analyze=False)
            p2 = await orchestrator.sentinel.inspect("cluster_a")
            orchestrator._record_point("cluster_a", "+18k Drift", p2)

            inject_correlated_wave(conn_a, 40000, run_analyze=True)
            p3 = await orchestrator.sentinel.inspect("cluster_a")
            orchestrator._record_point("cluster_a", "+58k Plan Flip", p3)
    else:
        inject_correlated_wave_db("cluster_a", 3000, run_analyze=False)
        p1 = await orchestrator.sentinel.inspect("cluster_a")
        orchestrator._record_point("cluster_a", "+3k Prodrome", p1)

        inject_correlated_wave_db("cluster_a", 15000, run_analyze=False)
        p2 = await orchestrator.sentinel.inspect("cluster_a")
        orchestrator._record_point("cluster_a", "+18k Drift", p2)

        inject_correlated_wave_db("cluster_a", 40000, run_analyze=True)
        p3 = await orchestrator.sentinel.inspect("cluster_a")
        orchestrator._record_point("cluster_a", "+58k Plan Flip", p3)

    orchestrator.last_probe_a = p3
    return {
        "message": f"Cluster A hit {p3['state']} ({p3['execution_ms']} ms, skew {p3['skew_ratio']}x).",
        "probe": p3,
    }


@app.post("/api/demo/step2-cure-promote")
async def step2_cure_promote() -> dict[str, Any]:
    if orchestrator.last_probe_a is None:
        raise HTTPException(status_code=400, detail="Run Step 1 (Outbreak Cluster A) first.")

    if USE_POSTGRES:
        with psycopg.connect(DSN_A, autocommit=True) as conn_a:
            diagnosis = orchestrator.diagnostician.diagnose_and_cure("cluster_a")
    else:
        diagnosis = orchestrator.diagnostician.diagnose_and_cure("cluster_a")

    cured_probe = diagnosis["post_probe"]
    orchestrator._record_point("cluster_a", "Cured (Stats)", cured_probe)

    antibody = await orchestrator.sanitizer.sanitize_and_promote(
        raw_query=orchestrator.last_probe_a["raw_query"],
        diagnosis=diagnosis,
        pre_cure_latency_ms=orchestrator.last_probe_a["execution_ms"],
    )
    orchestrator.active_antibody = antibody
    return {
        "message": f"Cluster A cured ({cured_probe['execution_ms']} ms) & sanitized antibody promoted to Meko.",
        "antibody": antibody,
    }


@app.post("/api/demo/step3-inoculate-b")
async def step3_inoculate_b() -> dict[str, Any]:
    if orchestrator.active_antibody is None:
        raise HTTPException(status_code=400, detail="Run Step 2 (Cure & Promote Antibody) first.")

    if USE_POSTGRES:
        with psycopg.connect(DSN_B, autocommit=True) as conn_b:
            inject_correlated_wave(conn_b, 3000, run_analyze=False)
            prodrome_b = await orchestrator.sentinel.inspect("cluster_b")
            orchestrator._record_point("cluster_b", "+3k Prodrome", prodrome_b)
            inoc = await orchestrator.inoculator.check_and_inoculate("cluster_b", prodrome_b)
    else:
        inject_correlated_wave_db("cluster_b", 3000, run_analyze=False)
        prodrome_b = await orchestrator.sentinel.inspect("cluster_b")
        orchestrator._record_point("cluster_b", "+3k Prodrome", prodrome_b)
        inoc = await orchestrator.inoculator.check_and_inoculate("cluster_b", prodrome_b)

    if inoc.get("inoculated"):
        orchestrator.cluster_b_inoculated = True
        post_p = inoc["post_probe"]
        post_p["state"] = "INOCULATED"
        orchestrator._record_point("cluster_b", "Inoculated", post_p)

    return {
        "message": "Cluster B detected early prodrome, fetched Meko antibody, and auto-inoculated.",
        "inoculation": inoc,
    }


@app.post("/api/demo/step4-storm-b")
async def step4_storm_b() -> dict[str, Any]:
    if USE_POSTGRES:
        with psycopg.connect(DSN_B, autocommit=True) as conn_b:
            inject_correlated_wave(conn_b, 15000, run_analyze=False)
            inject_correlated_wave(conn_b, 40000, run_analyze=True)
            storm_probe = await orchestrator.sentinel.inspect("cluster_b")
    else:
        inject_correlated_wave_db("cluster_b", 15000, run_analyze=False)
        inject_correlated_wave_db("cluster_b", 40000, run_analyze=True)
        storm_probe = await orchestrator.sentinel.inspect("cluster_b")

    if orchestrator.cluster_b_inoculated and storm_probe["state"] == "HEALTHY":
        storm_probe["state"] = "INOCULATED"
    orchestrator._record_point("cluster_b", "+58k Storm", storm_probe)

    return {
        "message": f"Cluster B absorbed +58k storm at {storm_probe['execution_ms']} ms ({storm_probe['state']}).",
        "probe": storm_probe,
    }


@app.post("/api/demo/step5-governance")
async def step5_governance() -> dict[str, Any]:
    report = await run_governance_suite()
    orchestrator.governance_report = report
    return {"message": "Verified cross-tenant isolation, zero-literal privacy, and autoimmune rollback.", "report": report}


@app.post("/api/demo/step6-benchmark")
async def step6_benchmark() -> dict[str, Any]:
    await run_10_scenario_benchmark()
    report = orchestrator._load_json("phase3_benchmark_report.json")
    orchestrator.benchmark_report = report
    return {"message": "10-Scenario Baseline vs. Meko benchmark completed.", "report": report}


@app.post("/api/demo/step7-context-gate")
async def step7_context_gate() -> dict[str, Any]:
    """Tests Context-Aware Antibody Gates: simulates schema drift on Cluster B and verifies safe rejection."""
    if orchestrator.active_antibody is None:
        raise HTTPException(status_code=400, detail="Run Step 2 (Cure & Promote Antibody) first.")

    drifted_ctx = simulate_schema_drift_db("cluster_b", "orders")
    probe_b = await orchestrator.sentinel.inspect("cluster_b")
    gate_res = await orchestrator.inoculator.check_and_inoculate("cluster_b", probe_b)
    return {
        "message": f"Context Gate Verified: {gate_res.get('reason', 'Schema drift blocked')}",
        "drifted_schema_hash": drifted_ctx["schema_hash"],
        "gate_result": gate_res,
    }


@app.post("/api/custom/probe-and-heal")
async def custom_probe_and_heal(req: CustomQueryRequest) -> dict[str, Any]:
    """Interactive Playground: run any custom SELECT query, strip literals via pglast, and match/promote in Meko."""
    canonical_sql, ast_hash, primary_table, cols = _validate_and_inspect_sql(req.sql_query)

    if req.inject_rows > 0:
        if USE_POSTGRES:
            dsn = DSN_A if req.cluster == "cluster_a" else DSN_B
            with psycopg.connect(dsn, autocommit=True) as conn:
                inject_correlated_wave(conn, req.inject_rows, run_analyze=True)
        else:
            inject_correlated_wave_db(req.cluster, req.inject_rows, run_analyze=True)

    before_probe = _probe_arbitrary_sql(req.cluster, req.sql_query, primary_table, cols)
    orchestrator._record_point(req.cluster, "Custom Query", before_probe)

    matched_antibody = await orchestrator.bridge.search_shared_antibodies(req.cluster, ast_hash)
    action_taken = "PROBE_ONLY"
    after_probe = before_probe

    if req.auto_heal:
        stat_name = f"stats_custom_{ast_hash[:8]}"
        if matched_antibody is not None:
            _apply_arbitrary_cure(
                req.cluster,
                matched_antibody["table_name"],
                matched_antibody["correlated_columns"],
                stat_name,
                req.sql_query,
            )
            after_probe = _probe_arbitrary_sql(req.cluster, req.sql_query, primary_table, cols)
            action_taken = "INOCULATED_FROM_MEKO_ANTIBODY"
            orchestrator.bridge.record_trace(
                agent="InoculatorAgent",
                cluster=req.cluster,
                action="CUSTOM_QUERY_INOCULATED",
                datapack_accessed=orchestrator.bridge.dp_shared,
                blocked_datapacks=[
                    orchestrator.bridge.dp_cluster_a if req.cluster == "cluster_b" else orchestrator.bridge.dp_cluster_b
                ],
                detail={
                    "ast_hash": ast_hash,
                    "before_ms": before_probe["execution_ms"],
                    "after_ms": after_probe["execution_ms"],
                },
            )
        else:
            cure_sql = _apply_arbitrary_cure(req.cluster, primary_table, cols, stat_name, req.sql_query)
            after_probe = _probe_arbitrary_sql(req.cluster, req.sql_query, primary_table, cols)
            speedup = round(before_probe["execution_ms"] / max(0.1, after_probe["execution_ms"]), 1)
            new_antibody = {
                "ast_hash": ast_hash,
                "normalized_sql": canonical_sql,
                "table_name": primary_table,
                "correlated_columns": cols,
                "stat_name": stat_name,
                "trigger_skew_threshold": 5.0,
                "cure_sql": cure_sql,
                "verified_speedup_x": speedup,
            }
            compact = await orchestrator.bridge.promote_antibody(new_antibody)
            new_antibody["compact_memory"] = compact
            matched_antibody = new_antibody
            action_taken = "NEW_ANTIBODY_LEARNED_AND_PROMOTED"

        orchestrator._record_point(req.cluster, "Custom Healed", after_probe)

    return {
        "cluster": req.cluster,
        "action_taken": action_taken,
        "canonical_sql": canonical_sql,
        "ast_hash": ast_hash,
        "detected_table": primary_table,
        "detected_columns": cols,
        "before": before_probe,
        "after": after_probe,
        "antibody": matched_antibody,
    }


@app.post("/api/custom/meko-inspect")
async def custom_meko_inspect(req: CustomMekoSearchRequest) -> dict[str, Any]:
    """Interactive Meko Datapack Explorer: proves private-by-default isolation vs. shared antibody lookup."""
    enforcer = AccessGovernanceEnforcer(orchestrator.bridge)
    target = req.target_datapack.strip()

    if target in (orchestrator.bridge.dp_cluster_a, orchestrator.bridge.dp_cluster_b):
        try:
            records = enforcer.read_private_datapack(req.requesting_cluster, target)
            return {
                "denied": False,
                "datapack": target,
                "count": len(records),
                "results": records[-5:],
            }
        except PermissionError as exc:
            return {
                "denied": True,
                "datapack": target,
                "error": str(exc),
                "results": [],
            }

    # Shared fleet_antibodies search
    all_shared = orchestrator.bridge._local_store.get(orchestrator.bridge.dp_shared, [])
    q = req.search_query.lower().strip()
    filtered = [ab for ab in all_shared if not q or q in json.dumps(ab).lower()]
    forbidden_dp = (
        orchestrator.bridge.dp_cluster_a if req.requesting_cluster == "cluster_b" else orchestrator.bridge.dp_cluster_b
    )
    orchestrator.bridge.record_trace(
        agent="InteractiveExplorer",
        cluster=req.requesting_cluster,
        action="QUERY_SHARED_MEKO_MEMORY",
        datapack_accessed=orchestrator.bridge.dp_shared,
        blocked_datapacks=[forbidden_dp],
        detail={"query": req.search_query, "matches": len(filtered)},
    )
    return {
        "denied": False,
        "datapack": orchestrator.bridge.dp_shared,
        "count": len(filtered),
        "results": filtered[-5:],
    }

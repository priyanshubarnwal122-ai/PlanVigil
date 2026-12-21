"""Comprehensive E2E pytest suite for PlanVigil (Zero-Docker mode).

Covers:
- Stage 2: db_runtime idempotency, Windows file lock safety, skew state transitions
- Stage 3: pglast SQL AST privacy stripping across multiple query shapes
- Stage 4: Phase 2 4-agent immune loop end-to-end
- Stage 5: Phase 3 governance isolation, privacy, autoimmune rollback & 10-scenario benchmark
- Stage 6: FastAPI Control Plane happy path, negative 400 guardrails, and /api/status schema
"""

from __future__ import annotations

import asyncio
import json
import pathlib

from fastapi.testclient import TestClient

import db_runtime as dbr
from phase2.agents import normalize_sql_ast
from phase2.immune_loop import run_end_to_end_immune_demo
from phase3.benchmark_suite import run_10_scenario_benchmark
from phase3.governance_guards import run_governance_suite
from phase4.api import app


def test_db_runtime_lifecycle_and_idempotent_reset() -> None:
    assert dbr.get_engine_mode() == "sqlite_embedded"
    # Double-reset idempotency (verifies Windows lock/WAL safety)
    dbr.reset_cluster_db("cluster_a")
    dbr.reset_cluster_db("cluster_a")
    dbr.reset_cluster_db("cluster_b")
    dbr.reset_cluster_db("cluster_b")

    p0 = dbr.probe_query_db("cluster_a")
    assert p0["state"] == "HEALTHY"

    dbr.inject_correlated_wave_db("cluster_a", 3000, run_analyze=False)
    p1 = dbr.probe_query_db("cluster_a")
    assert p1["state"] == "PRODROME_DRIFT"
    assert p1["skew_ratio"] >= 5.0

    dbr.inject_correlated_wave_db("cluster_a", 55000, run_analyze=True)
    p2 = dbr.probe_query_db("cluster_a")
    assert p2["state"] == "PLAN_FLIP_CLIFF"
    assert p2["execution_ms"] > 100.0

    dbr.apply_cure_db("cluster_a", "stats_orders_corr", "orders", ["tenant_id", "region_code", "status"])
    p3 = dbr.probe_query_db("cluster_a")
    assert p3["state"] == "HEALTHY"
    assert p3["execution_ms"] < 15.0

    dbr.rollback_cure_db("cluster_a", "stats_orders_corr", "orders")
    p4 = dbr.probe_query_db("cluster_a")
    assert p4["state"] == "PLAN_FLIP_CLIFF"


def test_ast_privacy_stripping_multiple_shapes() -> None:
    queries = [
        (
            "SELECT o.order_id FROM orders o "
            "JOIN order_audit_events e ON e.order_id = o.order_id "
            "WHERE o.tenant_id = 42 AND o.region_code = 'AP-SOUTH' "
            "AND o.status = 'pending' AND e.event_type = 'PAYMENT_AUTH';"
        ),
        (
            "SELECT region_code, COUNT(*) FROM orders "
            "WHERE tenant_id IN (42, 77, 99) AND region_code = 'EU-CENTRAL' "
            "GROUP BY region_code;"
        ),
        (
            "SELECT COUNT(*), SUM(amount_cents) FROM orders "
            "WHERE region_code = 'US-EAST' AND priority_tier = 'SAME_DAY' AND amount_cents > 9900;"
        ),
    ]
    forbidden = ["42", "77", "99", "AP-SOUTH", "EU-CENTRAL", "US-EAST", "pending", "PAYMENT_AUTH", "SAME_DAY", "9900"]
    for idx, q in enumerate(queries, start=1):
        canonical, ast_hash = normalize_sql_ast(q)
        assert len(ast_hash) == 16
        leaks = [tok for tok in forbidden if tok in canonical]
        assert not leaks, f"Literal leak detected in query {idx}: {leaks} -> {canonical}"


def test_phase2_immune_loop_and_audit_trace() -> None:
    report = asyncio.run(run_end_to_end_immune_demo())
    assert report["cluster_a_peak_latency_ms"] > 100.0
    assert report["cluster_a_cured_latency_ms"] < 15.0
    assert report["cluster_b_prodrome_state"] == "PRODROME_DRIFT"
    assert report["cluster_b_final_state"] == "HEALTHY"
    assert report["token_reduction_pct"] > 85.0

    audit_path = pathlib.Path("phase2_meko_audit.json")
    assert audit_path.exists()
    audit = json.loads(audit_path.read_text(encoding="utf-8"))
    assert len(audit["decision_traces"]) >= 5
    for trace in audit["decision_traces"]:
        assert "datapack_accessed" in trace
        assert "blocked_datapacks" in trace


def test_phase3_governance_and_10_scenario_benchmark() -> None:
    gov = asyncio.run(run_governance_suite())
    assert gov["all_passed"] is True
    assert len(gov["checks"]) == 3

    bench = asyncio.run(run_10_scenario_benchmark())
    assert bench["total_scenarios"] == 10
    assert bench["governance_all_passed"] is True
    assert bench["overall_token_reduction_pct"] > 85.0
    assert bench["overall_llm_call_reduction_pct"] > 80.0
    assert pathlib.Path("phase3_benchmark_report.json").exists()
    assert pathlib.Path("phase3_benchmark_results.csv").exists()


def test_fastapi_happy_path_and_negative_guardrails() -> None:
    client = TestClient(app)

    # Reset first
    r_reset = client.post("/api/demo/reset")
    assert r_reset.status_code == 200
    assert r_reset.json()["engine_mode"] == "sqlite_embedded"

    # Negative out-of-order guardrails (MUST return 400, never 500)
    r_bad_s2 = client.post("/api/demo/step2-cure-promote")
    assert r_bad_s2.status_code == 400

    r_bad_s3 = client.post("/api/demo/step3-inoculate-b")
    assert r_bad_s3.status_code == 400

    # Initial status contract check
    r_status = client.get("/api/status")
    assert r_status.status_code == 200
    payload = r_status.json()
    for key in ("engine_mode", "meko", "cluster_a", "cluster_b", "governance", "benchmark"):
        assert key in payload
    assert payload["engine_mode"] == "sqlite_embedded"
    assert len(payload["cluster_a"]["history"]) >= 1
    assert len(payload["cluster_b"]["history"]) >= 1

    # Happy path steps 1 -> 5
    r1 = client.post("/api/demo/step1-outbreak-a")
    assert r1.status_code == 200
    assert r1.json()["probe"]["state"] == "PLAN_FLIP_CLIFF"

    r2 = client.post("/api/demo/step2-cure-promote")
    assert r2.status_code == 200
    assert "antibody" in r2.json()

    r3 = client.post("/api/demo/step3-inoculate-b")
    assert r3.status_code == 200
    assert r3.json()["inoculation"]["inoculated"] is True

    r4 = client.post("/api/demo/step4-storm-b")
    assert r4.status_code == 200
    assert r4.json()["probe"]["state"] in ("HEALTHY", "INOCULATED")
    assert r4.json()["probe"]["execution_ms"] < 15.0

    r5 = client.post("/api/demo/step5-governance")
    assert r5.status_code == 200
    assert r5.json()["report"]["all_passed"] is True

    # Final status must have decision traces populated
    r_final = client.get("/api/status").json()
    assert len(r_final["meko"]["decision_traces"]) >= 5


def test_custom_playground_and_meko_privacy_endpoints() -> None:
    client = TestClient(app)
    assert client.post("/api/demo/reset").status_code == 200

    # 1. Valid custom SELECT query learns & promotes a sanitized antibody
    custom_sql = (
        "SELECT COUNT(*), SUM(amount_cents) FROM orders "
        "WHERE region_code = 'US-EAST' AND priority_tier = 'SAME_DAY';"
    )
    r_learn = client.post(
        "/api/custom/probe-and-heal",
        json={"cluster": "cluster_a", "sql_query": custom_sql, "inject_rows": 35000, "auto_heal": True},
    )
    assert r_learn.status_code == 200
    data_learn = r_learn.json()
    assert data_learn["action_taken"] == "NEW_ANTIBODY_LEARNED_AND_PROMOTED"
    assert "US-EAST" not in data_learn["canonical_sql"]
    assert "SAME_DAY" not in data_learn["canonical_sql"]
    assert data_learn["after"]["execution_ms"] < data_learn["before"]["execution_ms"]

    # 2. Same SQL shape with different literals hits existing Meko antibody on Cluster B
    variant_sql = (
        "SELECT COUNT(*), SUM(amount_cents) FROM orders "
        "WHERE region_code = 'AP-SOUTH' AND priority_tier = 'FLASH';"
    )
    r_inoc = client.post(
        "/api/custom/probe-and-heal",
        json={"cluster": "cluster_b", "sql_query": variant_sql, "inject_rows": 0, "auto_heal": True},
    )
    assert r_inoc.status_code == 200
    assert r_inoc.json()["action_taken"] == "INOCULATED_FROM_MEKO_ANTIBODY"
    assert r_inoc.json()["ast_hash"] == data_learn["ast_hash"]

    # 3. Reject destructive DDL / SQL injection with HTTP 400
    r_drop = client.post(
        "/api/custom/probe-and-heal",
        json={"cluster": "cluster_b", "sql_query": "DROP TABLE orders;", "inject_rows": 0, "auto_heal": True},
    )
    assert r_drop.status_code == 400

    # 4. Shared Meko read allowed
    r_shared = client.post(
        "/api/custom/meko-inspect",
        json={"requesting_cluster": "cluster_b", "target_datapack": "fleet_antibodies", "search_query": "orders"},
    )
    assert r_shared.status_code == 200
    assert r_shared.json()["denied"] is False
    assert r_shared.json()["count"] >= 1

    # 5. Cross-tenant private datapack read MUST be denied
    r_priv = client.post(
        "/api/custom/meko-inspect",
        json={"requesting_cluster": "cluster_b", "target_datapack": "cluster_a_private", "search_query": "tenant"},
    )
    assert r_priv.status_code == 200
    assert r_priv.json()["denied"] is True
    assert "SECURITY_DENIED" in r_priv.json()["error"]

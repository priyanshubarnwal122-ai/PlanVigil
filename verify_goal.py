"""PlanVigil ContextCon Goal Verification Gate (10 automated checks, zero Docker)."""

from __future__ import annotations

import json
import pathlib
import sys

from rich.console import Console
from rich.table import Table

import db_runtime as dbr
from db_runtime import inject_correlated_wave_db, simulate_schema_drift_db
from phase2.agents import InoculatorAgent, SentinelAgent, normalize_sql_ast
from phase2.meko_bridge import MekoImmuneBridge

console = Console()


def _check(code: str, name: str, ok: bool, detail: str) -> dict[str, str | bool]:
    return {"code": code, "name": name, "passed": ok, "detail": detail}


def main() -> None:
    checks: list[dict[str, str | bool]] = []

    # DCHECK-01: Core project files present
    required_files = [
        "db_runtime.py",
        "phase1/check_meko.py",
        "phase1/chaos_lab.py",
        "phase2/meko_bridge.py",
        "phase2/agents.py",
        "phase2/immune_loop.py",
        "phase3/governance_guards.py",
        "phase3/benchmark_suite.py",
        "phase4/api.py",
        "frontend/package.json",
        "frontend/src/App.jsx",
        "README.md",
    ]
    missing = [f for f in required_files if not pathlib.Path(f).exists()]
    checks.append(_check("DCHECK-01", "Core Repository Structure", not missing, "All 12 files present" if not missing else f"Missing: {missing}"))

    # DCHECK-02: Zero-Docker runtime active
    mode = dbr.get_engine_mode()
    checks.append(_check("DCHECK-02", "Zero-Docker Engine Mode", mode == "sqlite_embedded", f"engine_mode={mode}"))

    # DCHECK-03: Idempotent double-reset works on Windows
    try:
        dbr.reset_cluster_db("cluster_a")
        dbr.reset_cluster_db("cluster_a")
        reset_ok = True
        reset_detail = "Double-reset succeeded with zero lock errors"
    except Exception as exc:
        reset_ok = False
        reset_detail = str(exc)
    checks.append(_check("DCHECK-03", "Windows-Safe DB Reset", reset_ok, reset_detail))

    # DCHECK-04: pglast AST strips private literals
    sample = "SELECT order_id FROM orders WHERE tenant_id = 42 AND region_code = 'AP-SOUTH' AND status = 'pending';"
    canon, h = normalize_sql_ast(sample)
    leaked = [t for t in ("42", "AP-SOUTH", "pending") if t in canon]
    checks.append(_check("DCHECK-04", "SQL AST Literal Stripping", not leaked, f"hash={h}, leaks={leaked}"))

    # DCHECK-05: Phase 2 immune report exists & Cluster B survived healthy
    p2_path = pathlib.Path("phase2_immune_report.json")
    p2 = json.loads(p2_path.read_text(encoding="utf-8")) if p2_path.exists() else {}
    p2_ok = bool(p2) and p2.get("cluster_b_final_state") == "HEALTHY" and p2.get("token_reduction_pct", 0) > 85
    checks.append(
        _check(
            "DCHECK-05",
            "Phase 2 Cross-Cluster Immunity",
            p2_ok,
            f"Cluster A={p2.get('cluster_a_peak_latency_ms')}ms -> B={p2.get('cluster_b_peak_latency_ms')}ms, saved={p2.get('token_reduction_pct')}%",
        )
    )

    # DCHECK-06: Meko audit trace log records datapack isolation
    audit_path = pathlib.Path("phase2_meko_audit.json")
    audit = json.loads(audit_path.read_text(encoding="utf-8")) if audit_path.exists() else {}
    traces = audit.get("decision_traces", [])
    audit_ok = len(traces) >= 3 and all("blocked_datapacks" in t for t in traces)
    checks.append(_check("DCHECK-06", "Meko 3-Tier Audit Traces", audit_ok, f"{len(traces)} traces verified"))

    # DCHECK-07: Phase 3 governance report passed all 3 invariants
    gov_path = pathlib.Path("phase3_governance_report.json")
    gov = json.loads(gov_path.read_text(encoding="utf-8")) if gov_path.exists() else {}
    gov_ok = bool(gov.get("all_passed")) and len(gov.get("checks", [])) == 4
    checks.append(_check("DCHECK-07", "Governance & Autoimmune Guards", gov_ok, f"all_passed={gov.get('all_passed')}"))

    # DCHECK-08: Phase 3 10-scenario benchmark report meets targets
    b_path = pathlib.Path("phase3_benchmark_report.json")
    bench = json.loads(b_path.read_text(encoding="utf-8")) if b_path.exists() else {}
    b_ok = (
        bench.get("total_scenarios") == 10
        and bench.get("overall_token_reduction_pct", 0) > 85
        and bench.get("overall_llm_call_reduction_pct", 0) > 80
    )
    checks.append(
        _check(
            "DCHECK-08",
            "10-Scenario Benchmark Scorecard",
            b_ok,
            f"tokens_saved={bench.get('overall_token_reduction_pct')}%, calls_saved={bench.get('overall_llm_call_reduction_pct')}%",
        )
    )

    # DCHECK-09: Benchmark CSV export exists
    csv_ok = pathlib.Path("phase3_benchmark_results.csv").exists()
    checks.append(_check("DCHECK-09", "Benchmark CSV Artifact", csv_ok, "phase3_benchmark_results.csv present" if csv_ok else "Missing CSV"))

    # DCHECK-10: Frontend production bundle built
    dist_ok = (pathlib.Path("frontend/dist/index.html")).exists()
    checks.append(_check("DCHECK-10", "React Frontend Production Build", dist_ok, "frontend/dist/index.html present" if dist_ok else "Run npm run build"))

    # DCHECK-11: Context-Aware Schema Fingerprint Gate
    async def _dcheck_11() -> dict[str, str | bool]:
        dbr.reset_cluster_db("cluster_b")
        dbr.simulate_schema_drift_db("cluster_b", "orders")
        dbr.inject_correlated_wave_db("cluster_b", 3000, run_analyze=False)
        bridge = MekoImmuneBridge()
        sentinel = SentinelAgent(bridge)
        inoculator = InoculatorAgent(bridge)
        drift_probe = await sentinel.inspect("cluster_b")
        gate_res = await inoculator.check_and_inoculate("cluster_b", drift_probe)
        return _check(
            "DCHECK-11",
            "Context-Aware Schema Fingerprint Gate",
            gate_res.get("gate_blocked") == "SCHEMA_MISMATCH",
            gate_res.get("reason", "Schema mismatch blocked"),
        )

    # DCHECK-12: Antibody Confidence Reinforcement & Quarantine Lifecycle
    async def _dcheck_12() -> dict[str, str | bool]:
        bridge = MekoImmuneBridge()
        # Promote a test antibody
        test_ab = {
            "ast_hash": "test_hash_1234",
            "normalized_sql": "SELECT ... FROM orders WHERE ...",
            "table_name": "orders",
            "schema_hash": "abcd1234",
            "correlated_columns": ["tenant_id", "region_code", "status"],
            "min_rows_required": 10000,
            "trigger_skew_threshold": 5.0,
            "root_cause_class": "CORRELATED_PREDICATE_SKEW",
            "cure_sql": "CREATE INDEX IF NOT EXISTS idx_test ON orders (tenant_id); ANALYZE;",
            "verified_speedup_x": 45.0,
            "confidence_score": 0.75,
            "confirmed_clusters": ["cluster_a"],
            "max_allowed_cost_ratio": 0.90,
            "status": "ACTIVE",
        }
        await bridge.promote_antibody(test_ab)

        # Reinforce confidence on success
        updated = await bridge.update_antibody_confidence("test_hash_1234", "cluster_b", succeeded=True, cost_drop_pct=45.0)
        reinforced_ok = (
            updated is not None
            and updated["confidence_score"] >= 0.90
            and "cluster_b" in updated["confirmed_clusters"]
        )

        # Quarantine on failure
        await bridge.update_antibody_confidence("test_hash_1234", "cluster_b", succeeded=False)
        quarantined_ok = updated is not None and updated["status"] == "QUARANTINED"

        return _check(
            "DCHECK-12",
            "Cross-Fleet Confidence & Quarantine Lifecycle",
            reinforced_ok and quarantined_ok,
            "Verified confidence boost on confirmation & QUARANTINED on rollback",
        )

    import asyncio

    dcheck_11 = asyncio.run(_dcheck_11())
    dcheck_12 = asyncio.run(_dcheck_12())
    checks.append(dcheck_11)
    checks.append(dcheck_12)

    table = Table(title="PlanVigil ContextCon Goal Verification Gate (DCHECK-01..DCHECK-12)")
    table.add_column("ID", style="bold cyan")
    table.add_column("Check", style="bold white")
    table.add_column("Status", style="bold")
    table.add_column("Evidence", style="cyan")

    for c in checks:
        status = "[green]PASS[/green]" if c["passed"] else "[red]FAIL[/red]"
        table.add_row(str(c["code"]), str(c["name"]), status, str(c["detail"]))
    console.print(table)

    if all(bool(c["passed"]) for c in checks):
        console.print("\n[bold green]VERDICT: ALL 10 GOAL CHECKS PASSED (NO DOCKER REQUIRED)[/bold green]")
        sys.exit(0)
    else:
        console.print("\n[bold red]VERDICT: ONE OR MORE CHECKS FAILED[/bold red]")
        sys.exit(1)


if __name__ == "__main__":
    main()

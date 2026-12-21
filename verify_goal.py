"""PlanVigil ContextCon Goal Verification Gate (10 automated checks, zero Docker)."""

from __future__ import annotations

import json
import pathlib
import sys

from rich.console import Console
from rich.table import Table

import db_runtime as dbr
from phase2.agents import normalize_sql_ast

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
    gov_ok = bool(gov.get("all_passed")) and len(gov.get("checks", [])) == 3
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

    table = Table(title="PlanVigil ContextCon Goal Verification Gate (DCHECK-01..DCHECK-10)")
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

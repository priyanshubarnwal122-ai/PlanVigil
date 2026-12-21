import asyncio
import json
import pathlib

from dotenv import load_dotenv
from rich.console import Console
from rich.panel import Panel
from rich.table import Table

from db_runtime import get_engine_mode, inject_correlated_wave_db, reset_cluster_db
from phase2.agents import (
    DiagnosticianAgent,
    InoculatorAgent,
    SanitizerAgent,
    SentinelAgent,
)
from phase2.meko_bridge import MekoImmuneBridge

load_dotenv()
console = Console()


async def run_end_to_end_immune_demo() -> dict:
    bridge = MekoImmuneBridge()
    sentinel = SentinelAgent(bridge)
    diagnostician = DiagnosticianAgent(bridge)
    sanitizer = SanitizerAgent(bridge)
    inoculator = InoculatorAgent(bridge)

    timeline_rows: list[dict[str, str]] = []

    # Clean reset of both clusters (zero-Docker embedded mode)
    reset_cluster_db("cluster_a")
    reset_cluster_db("cluster_b")

    # ------------------------------------------------------------------
    # STAGE 1: Cluster A gets hit by correlated wave -> Plan Flip -> Cured
    # ------------------------------------------------------------------
    console.print(Panel(f"[bold cyan]STAGE 1: Cluster A Correlated Outbreak & Local Diagnosis ({get_engine_mode()})[/bold cyan]"))
    inject_correlated_wave_db("cluster_a", 3000, run_analyze=False)
    inject_correlated_wave_db("cluster_a", 15000, run_analyze=False)
    inject_correlated_wave_db("cluster_a", 40000, run_analyze=True)

    probe_a_sick = await sentinel.inspect("cluster_a")
    timeline_rows.append(
        {
            "stage": "1A. Cluster A Outbreak",
            "cluster": "Cluster A",
            "state": f"[red]{probe_a_sick['state']}[/red]",
            "skew": f"{probe_a_sick['skew_ratio']}x",
            "latency": f"{probe_a_sick['execution_ms']} ms",
            "plan": " -> ".join(probe_a_sick["plan_nodes"][:3]),
        }
    )

    diagnosis_a = diagnostician.diagnose_and_cure("cluster_a")
    probe_a_cured = diagnosis_a["post_probe"]
    timeline_rows.append(
        {
            "stage": "1B. Cluster A Cured (CREATE STATISTICS)",
            "cluster": "Cluster A",
            "state": f"[green]{probe_a_cured['state']}[/green]",
            "skew": f"{probe_a_cured['skew_ratio']}x",
            "latency": f"{probe_a_cured['execution_ms']} ms",
            "plan": " -> ".join(probe_a_cured["plan_nodes"][:3]),
        }
    )

    # ------------------------------------------------------------------
    # STAGE 2: Sanitize AST & Promote Antibody to Meko Shared Memory
    # ------------------------------------------------------------------
    console.print(Panel("[bold magenta]STAGE 2: AST Literal Stripping & Meko Antibody Promotion[/bold magenta]"))
    antibody = await sanitizer.sanitize_and_promote(
        raw_query=probe_a_sick["raw_query"],
        diagnosis=diagnosis_a,
        pre_cure_latency_ms=probe_a_sick["execution_ms"],
    )
    console.print(f"[bold green]Sanitized SQL AST:[/bold green] {antibody['normalized_sql']}")
    console.print(f"[bold green]Meko Shared Antibody:[/bold green] {antibody['compact_memory']}\n")

    # ------------------------------------------------------------------
    # STAGE 3: Cluster B Early Prodrome -> Meko Lookup -> Preemptive Inoculation
    # ------------------------------------------------------------------
    console.print(Panel("[bold yellow]STAGE 3: Cluster B Early Prodrome & Preemptive Inoculation[/bold yellow]"))
    inject_correlated_wave_db("cluster_b", 3000, run_analyze=False)
    probe_b_prodrome = await sentinel.inspect("cluster_b")
    timeline_rows.append(
        {
            "stage": "2A. Cluster B Early Wave (+3k rows)",
            "cluster": "Cluster B",
            "state": f"[yellow]{probe_b_prodrome['state']}[/yellow]",
            "skew": f"{probe_b_prodrome['skew_ratio']}x",
            "latency": f"{probe_b_prodrome['execution_ms']} ms",
            "plan": " -> ".join(probe_b_prodrome["plan_nodes"][:3]),
        }
    )

    inoc_result = await inoculator.check_and_inoculate("cluster_b", None, probe_b_prodrome)
    console.print(
        f"[bold cyan]Inoculation Status:[/bold cyan] inoculated={inoc_result['inoculated']} "
        f"(Planner Cost: {inoc_result['cost_before']} -> {inoc_result['cost_after']})\n"
    )

    # ------------------------------------------------------------------
    # STAGE 4: Hit Cluster B with the EXACT +55k Storm that Crushed Cluster A
    # ------------------------------------------------------------------
    console.print(Panel("[bold green]STAGE 4: Cluster B Stress Test (+55k Correlated Rows + ANALYZE)[/bold green]"))
    inject_correlated_wave_db("cluster_b", 15000, run_analyze=False)
    inject_correlated_wave_db("cluster_b", 40000, run_analyze=True)
    probe_b_protected = await sentinel.inspect("cluster_b")
    timeline_rows.append(
        {
            "stage": "2B. Cluster B After +58k Storm",
            "cluster": "Cluster B",
            "state": f"[green]{probe_b_protected['state']}[/green]",
            "skew": f"{probe_b_protected['skew_ratio']}x",
            "latency": f"{probe_b_protected['execution_ms']} ms",
            "plan": " -> ".join(probe_b_protected["plan_nodes"][:3]),
        }
    )

    # Render Final End-to-End Scorecard
    table = Table(title="PlanVigil Phase 2: Cross-Cluster Collective Immunity Proof")
    table.add_column("Lifecycle Stage", style="bold white")
    table.add_column("Cluster", style="cyan")
    table.add_column("Immune State")
    table.add_column("Skew Ratio", justify="right")
    table.add_column("Latency", justify="right")
    table.add_column("Execution Plan", style="white")

    for row in timeline_rows:
        table.add_row(row["stage"], row["cluster"], row["state"], row["skew"], row["latency"], row["plan"])
    console.print(table)

    # Raw verbose EXPLAIN + schema stats context tokens across 3 diagnostic turns
    raw_explain_tokens = (len(json.dumps(probe_a_sick["raw_explain"])) // 4) * 3
    meko_antibody_tokens = len(antibody["compact_memory"]) // 4
    reduction_pct = round((1 - (meko_antibody_tokens / max(1, raw_explain_tokens))) * 100, 1)

    report = {
        "engine_mode": get_engine_mode(),
        "cluster_a_peak_latency_ms": probe_a_sick["execution_ms"],
        "cluster_a_cured_latency_ms": probe_a_cured["execution_ms"],
        "cluster_b_prodrome_state": probe_b_prodrome["state"],
        "cluster_b_peak_latency_ms": probe_b_protected["execution_ms"],
        "cluster_b_final_state": probe_b_protected["state"],
        "raw_explain_context_tokens": raw_explain_tokens,
        "meko_antibody_tokens": meko_antibody_tokens,
        "token_reduction_pct": reduction_pct,
        "total_decision_traces": len(bridge.decision_traces),
        "antibody": antibody,
    }
    pathlib.Path("phase2_immune_report.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
    console.print(
        f"\n[bold green]Context Token Reduction:[/bold green] {raw_explain_tokens} tokens -> "
        f"{meko_antibody_tokens} tokens ([bold]{reduction_pct}% reduction[/bold])"
    )
    console.print("[bold green]Saved full audit & trace report:[/bold green] phase2_immune_report.json & phase2_meko_audit.json")
    return report


if __name__ == "__main__":
    asyncio.run(run_end_to_end_immune_demo())

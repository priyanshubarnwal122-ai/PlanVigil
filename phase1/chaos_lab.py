import argparse
import json
import os
import pathlib
import time
from typing import Any

import psycopg
from dotenv import load_dotenv
from rich.console import Console
from rich.table import Table

load_dotenv()
console = Console()

TARGET_QUERY = """
SELECT o.order_id, o.amount_cents, e.event_type, e.created_at
FROM orders o
JOIN order_audit_events e ON e.order_id = o.order_id
WHERE o.tenant_id = 42
  AND o.region_code = 'AP-SOUTH'
  AND o.status = 'pending'
  AND e.event_type = 'PAYMENT_AUTH';
"""


def collect_plan_nodes(plan_node: dict[str, Any], acc: list[str] | None = None) -> list[str]:
    if acc is None:
        acc = []
    node_type = plan_node.get("Node Type", "Unknown")
    relation = plan_node.get("Relation Name")
    index = plan_node.get("Index Name")
    label = node_type
    if index:
        label += f"({index})"
    elif relation:
        label += f"[{relation}]"
    acc.append(label)
    for child in plan_node.get("Plans", []):
        collect_plan_nodes(child, acc)
    return acc


def find_orders_scan_stats(plan_node: dict[str, Any]) -> tuple[int, int]:
    """Extract (Plan Rows, Actual Rows) for the orders scan node."""
    if plan_node.get("Relation Name") == "orders":
        estimated = max(1, int(plan_node.get("Plan Rows", 1)))
        actual = int(plan_node.get("Actual Rows", 0)) * max(
            1, int(plan_node.get("Actual Loops", 1))
        )
        return estimated, actual
    for child in plan_node.get("Plans", []):
        result = find_orders_scan_stats(child)
        if result != (0, 0):
            return result
    return 0, 0


def run_explain_probe(conn: psycopg.Connection) -> dict[str, Any]:
    with conn.cursor() as cur:
        cur.execute(f"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {TARGET_QUERY}")
        raw = cur.fetchone()[0]

    root = raw[0]
    plan = root["Plan"]
    execution_ms = float(root["Execution Time"])
    estimated_rows, actual_rows = find_orders_scan_stats(plan)
    skew_ratio = round(actual_rows / max(1, estimated_rows), 2)

    if skew_ratio >= 15.0 and execution_ms >= 60.0:
        state = "PLAN_FLIP_CLIFF"
    elif skew_ratio >= 5.0:
        state = "PRODROME_DRIFT"
    else:
        state = "HEALTHY"

    return {
        "state": state,
        "execution_ms": round(execution_ms, 2),
        "orders_est_rows": estimated_rows,
        "orders_actual_rows": actual_rows,
        "skew_ratio": skew_ratio,
        "plan_nodes": collect_plan_nodes(plan),
        "raw_explain": raw,
    }


def inject_correlated_wave(
    conn: psycopg.Connection, batch_size: int, run_analyze: bool = False
) -> None:
    """Inject correlated flash-sale traffic for tenant 42 in AP-SOUTH."""
    with conn.cursor() as cur:
        cur.execute(
            """
            WITH inserted_orders AS (
                INSERT INTO orders
                    (tenant_id, region_code, status, priority_tier, amount_cents, created_at)
                SELECT 42, 'AP-SOUTH', 'pending', 'FLASH', 9900, NOW()
                FROM generate_series(1, %s)
                RETURNING order_id
            )
            INSERT INTO order_audit_events (order_id, event_type, worker_node, created_at)
            SELECT order_id, 'PAYMENT_AUTH', 'worker-flash-1', NOW()
            FROM inserted_orders;
            """,
            (batch_size,),
        )
    conn.commit()
    if run_analyze:
        with conn.cursor() as cur:
            cur.execute("ANALYZE orders")
            cur.execute("ANALYZE order_audit_events")
        conn.commit()


def reset_cluster(conn: psycopg.Connection, target: str) -> None:
    console.print("[yellow]Resetting database to clean 150k baseline...[/yellow]")
    sql_path = pathlib.Path(__file__).resolve().parent.parent / "db" / "init_schema.sql"
    sql_text = sql_path.read_text(encoding="utf-8")
    if target == "yb":
        sql_text = sql_text.replace(
            "CREATE EXTENSION IF NOT EXISTS pg_stat_statements;\n", ""
        )

    with conn.cursor() as cur:
        cur.execute(sql_text, prepare=False)
    conn.commit()
    console.print("[green]Reset complete.[/green]")


def main() -> None:
    parser = argparse.ArgumentParser(description="PlanVigil Phase 1 reproducible query-plan lab")
    parser.add_argument(
        "--target",
        choices=["cluster_a", "cluster_b", "yb"],
        default="cluster_a",
        help="Target database instance",
    )
    parser.add_argument("--reset", action="store_true", help="Reset target DB to clean baseline")
    args = parser.parse_args()

    dsn_map = {
        "cluster_a": os.getenv(
            "CLUSTER_A_DSN", "postgresql://postgres:planvigil@localhost:5432/orders_db"
        ),
        "cluster_b": os.getenv(
            "CLUSTER_B_DSN", "postgresql://postgres:planvigil@localhost:5434/orders_db"
        ),
        "yb": os.getenv("YUGABYTE_DSN", "postgresql://yugabyte:yugabyte@localhost:5433/yugabyte"),
    }
    target_dsn = dsn_map[args.target]

    with psycopg.connect(target_dsn, autocommit=True) as conn:
        if args.reset:
            reset_cluster(conn, args.target)
            return

        with conn.cursor() as cur:
            cur.execute("SELECT to_regclass('public.orders')")
            if cur.fetchone()[0] is None:
                console.print(f"[cyan]Initializing schema on {args.target}...[/cyan]")
                reset_cluster(conn, args.target)

        stages = [
            ("0. Baseline (Healthy)", 0, False),
            ("1. Wave 1 (+3k correlated rows)", 3000, False),
            ("2. Wave 2 (+15k correlated rows)", 15000, False),
            ("3. Wave 3 (+40k rows + post-ANALYZE skew)", 40000, True),
        ]

        results = []
        start = time.perf_counter()
        for label, batch_size, analyze in stages:
            if batch_size:
                inject_correlated_wave(conn, batch_size, run_analyze=analyze)
            probe = run_explain_probe(conn)
            probe["stage"] = label
            results.append(probe)
        elapsed = round(time.perf_counter() - start, 2)

        table = Table(title=f"PlanVigil Phase 1 Chaos Telemetry ({args.target.upper()}) — {elapsed}s")
        table.add_column("Stage", style="bold white")
        table.add_column("State", style="bold")
        table.add_column("Est. Rows", justify="right")
        table.add_column("Actual Rows", justify="right")
        table.add_column("Skew Ratio", justify="right")
        table.add_column("Latency (ms)", justify="right")
        table.add_column("Active Execution Plan", style="cyan")

        colors = {"HEALTHY": "green", "PRODROME_DRIFT": "yellow", "PLAN_FLIP_CLIFF": "red"}
        for result in results:
            color = colors[result["state"]]
            table.add_row(
                result["stage"],
                f"[{color}]{result['state']}[/{color}]",
                str(result["orders_est_rows"]),
                str(result["orders_actual_rows"]),
                f"{result['skew_ratio']}x",
                f"{result['execution_ms']} ms",
                " -> ".join(result["plan_nodes"][:4]),
            )
        console.print(table)

        report_path = pathlib.Path("phase1_baseline_report.json")
        report_path.write_text(
            json.dumps(
                {
                    "target": args.target,
                    "target_query": TARGET_QUERY.strip(),
                    "elapsed_seconds": elapsed,
                    "stages": results,
                },
                indent=2,
            ),
            encoding="utf-8",
        )
        console.print(f"\n[bold green]Saved EXPLAIN telemetry artifact:[/bold green] {report_path.resolve()}")


if __name__ == "__main__":
    main()

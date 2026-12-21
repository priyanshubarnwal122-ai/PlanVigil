"""Zero-Docker database runtime for PlanVigil (embedded SQLite in local_clusters/).

Provides deterministic, Windows-safe, file-lock-resilient storage and planner-skew
modeling so the full 4-agent immune loop, governance proofs, 10-scenario benchmarks,
and FastAPI/React control plane work cleanly with zero external Docker containers.
"""

from __future__ import annotations

import gc
import json
import os
import pathlib
import sqlite3
import time
from typing import Any

from phase1.chaos_lab import TARGET_QUERY

LOCAL_CLUSTERS_DIR = pathlib.Path(__file__).resolve().parent / "local_clusters"
BASELINE_ROWS = 1500
SKEW_CORR_THRESHOLD_PRODROME = 5.0
SKEW_CORR_THRESHOLD_FLIP = 15.0


def get_engine_mode() -> str:
    """Return active runtime engine mode. Zero-Docker default is 'sqlite_embedded'."""
    override = os.getenv("PLANVIGIL_ENGINE", "").strip().lower()
    if override:
        return override
    return "sqlite_embedded"


def _db_path(cluster_name: str) -> pathlib.Path:
    LOCAL_CLUSTERS_DIR.mkdir(parents=True, exist_ok=True)
    safe_name = cluster_name.strip().lower().replace(" ", "_")
    return LOCAL_CLUSTERS_DIR / f"{safe_name}.db"


def _connect(cluster_name: str) -> sqlite3.Connection:
    conn = sqlite3.connect(str(_db_path(cluster_name)), timeout=15.0, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=DELETE;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    return conn


def _remove_db_files_with_retry(db_path: pathlib.Path, retries: int = 8, delay_s: float = 0.08) -> None:
    """Windows-safe removal of SQLite database and sidecar WAL/SHM/journal files."""
    candidates = [
        db_path,
        pathlib.Path(f"{db_path}-wal"),
        pathlib.Path(f"{db_path}-shm"),
        pathlib.Path(f"{db_path}-journal"),
    ]
    gc.collect()
    for path in candidates:
        for attempt in range(retries):
            if not path.exists():
                break
            try:
                path.unlink()
                break
            except PermissionError:
                gc.collect()
                if attempt == retries - 1:
                    raise
                time.sleep(delay_s * (attempt + 1))


def reset_cluster_db(cluster_name: str) -> dict[str, Any]:
    """Reset a cluster database to a clean baseline (idempotent, Windows lock-safe)."""
    db_path = _db_path(cluster_name)
    _remove_db_files_with_retry(db_path)

    conn = _connect(cluster_name)
    try:
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS orders (
                order_id INTEGER PRIMARY KEY AUTOINCREMENT,
                tenant_id INTEGER NOT NULL,
                region_code TEXT NOT NULL,
                status TEXT NOT NULL,
                priority_tier TEXT NOT NULL,
                amount_cents INTEGER NOT NULL,
                created_at TEXT DEFAULT CURRENT_TIMESTAMP
            );
            CREATE INDEX IF NOT EXISTS idx_orders_tenant_region_status
                ON orders (tenant_id, region_code, status);
            CREATE INDEX IF NOT EXISTS idx_orders_region_priority
                ON orders (region_code, priority_tier);

            CREATE TABLE IF NOT EXISTS order_audit_events (
                event_id INTEGER PRIMARY KEY AUTOINCREMENT,
                order_id INTEGER NOT NULL,
                event_type TEXT NOT NULL,
                worker_node TEXT NOT NULL,
                created_at TEXT DEFAULT CURRENT_TIMESTAMP
            );
            CREATE INDEX IF NOT EXISTS idx_audit_order_id
                ON order_audit_events (order_id);
            CREATE INDEX IF NOT EXISTS idx_audit_event_worker
                ON order_audit_events (event_type, worker_node);

            CREATE TABLE IF NOT EXISTS extended_statistics (
                stat_name TEXT PRIMARY KEY,
                table_name TEXT NOT NULL,
                columns_json TEXT NOT NULL,
                cure_sql TEXT NOT NULL,
                created_at TEXT DEFAULT CURRENT_TIMESTAMP
            );

            CREATE TABLE IF NOT EXISTS cluster_meta (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );
            """
        )

        tenants = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]
        regions = ["US-EAST", "US-WEST", "EU-CENTRAL", "AP-EAST", "AP-SOUTH"]
        statuses = ["completed", "pending", "failed", "refunded"]
        tiers = ["STANDARD", "EXPRESS", "SAME_DAY", "FLASH"]
        events = ["ORDER_CREATED", "PAYMENT_AUTH", "FRAUD_CHECK", "FULFILLED"]
        workers = ["worker-1", "worker-2", "worker-3", "worker-4"]

        order_rows = [
            (
                tenants[i % len(tenants)],
                regions[(i // 2) % len(regions)],
                statuses[(i // 3) % len(statuses)],
                tiers[(i // 5) % len(tiers)],
                1500 + (i % 50) * 100,
            )
            for i in range(BASELINE_ROWS)
        ]
        conn.execute("BEGIN IMMEDIATE;")
        conn.executemany(
            "INSERT INTO orders (tenant_id, region_code, status, priority_tier, amount_cents) VALUES (?, ?, ?, ?, ?)",
            order_rows,
        )
        audit_rows = [
            (i + 1, events[i % len(events)], workers[i % len(workers)])
            for i in range(BASELINE_ROWS)
        ]
        conn.executemany(
            "INSERT INTO order_audit_events (order_id, event_type, worker_node) VALUES (?, ?, ?)",
            audit_rows,
        )
        conn.execute(
            "INSERT OR REPLACE INTO cluster_meta (key, value) VALUES ('correlated_rows', '0')"
        )
        conn.execute(
            "INSERT OR REPLACE INTO cluster_meta (key, value) VALUES ('analyzed_after_skew', '0')"
        )
        conn.execute("ANALYZE;")
        conn.execute("COMMIT;")
    finally:
        conn.close()

    return {"cluster": cluster_name, "engine_mode": get_engine_mode(), "baseline_rows": BASELINE_ROWS}


def _ensure_initialized(cluster_name: str) -> None:
    if not _db_path(cluster_name).exists():
        reset_cluster_db(cluster_name)


def _get_meta(conn: sqlite3.Connection, key: str, default: str = "0") -> str:
    row = conn.execute("SELECT value FROM cluster_meta WHERE key = ?", (key,)).fetchone()
    return str(row["value"]) if row else default


def _set_meta(conn: sqlite3.Connection, key: str, value: str) -> None:
    conn.execute("INSERT OR REPLACE INTO cluster_meta (key, value) VALUES (?, ?)", (key, value))


def _has_stats_for(
    conn: sqlite3.Connection,
    table_name: str,
    columns: list[str] | None = None,
) -> bool:
    rows = conn.execute(
        "SELECT table_name, columns_json FROM extended_statistics WHERE table_name = ?",
        (table_name,),
    ).fetchall()
    if not rows:
        return False
    if not columns:
        return True
    target = set(c.strip().lower() for c in columns)
    for row in rows:
        stored = set(c.strip().lower() for c in json.loads(row["columns_json"]))
        if target.issubset(stored) or stored.issubset(target):
            return True
    return False


def inject_correlated_wave_db(
    cluster_name: str,
    batch_size: int,
    run_analyze: bool = False,
    tenant_id: int = 42,
    region_code: str = "AP-SOUTH",
    status: str = "pending",
    priority_tier: str = "FLASH",
    event_type: str = "PAYMENT_AUTH",
    worker_node: str = "worker-flash-1",
) -> dict[str, Any]:
    """Inject correlated flash-sale traffic into the embedded cluster database."""
    _ensure_initialized(cluster_name)
    # Cap physical row inserts so benchmarks stay snappy while tracking logical volume accurately.
    physical_insert = min(max(1, batch_size), 400) if batch_size > 0 else 0

    conn = _connect(cluster_name)
    try:
        conn.execute("BEGIN IMMEDIATE;")
        if physical_insert > 0:
            order_rows = [
                (tenant_id, region_code, status, priority_tier, 9900)
                for _ in range(physical_insert)
            ]
            cur = conn.cursor()
            cur.execute("SELECT COALESCE(MAX(order_id), 0) AS max_id FROM orders")
            start_id = int(cur.fetchone()["max_id"]) + 1
            conn.executemany(
                "INSERT INTO orders (tenant_id, region_code, status, priority_tier, amount_cents) VALUES (?, ?, ?, ?, ?)",
                order_rows,
            )
            audit_rows = [
                (start_id + idx, event_type, worker_node)
                for idx in range(physical_insert)
            ]
            conn.executemany(
                "INSERT INTO order_audit_events (order_id, event_type, worker_node) VALUES (?, ?, ?)",
                audit_rows,
            )

        prev_corr = int(_get_meta(conn, "correlated_rows", "0"))
        new_corr = prev_corr + int(batch_size)
        _set_meta(conn, "correlated_rows", str(new_corr))

        prev_analyzed = _get_meta(conn, "analyzed_after_skew", "0") == "1"
        if run_analyze:
            _set_meta(conn, "analyzed_after_skew", "1")
            conn.execute("ANALYZE;")
        conn.execute("COMMIT;")
    finally:
        conn.close()

    return {
        "cluster": cluster_name,
        "batch_size": batch_size,
        "total_correlated_rows": new_corr,
        "analyzed_after_skew": bool(run_analyze or prev_analyzed),
    }


def apply_cure_db(
    cluster_name: str,
    stat_name: str = "stats_orders_corr",
    table_name: str = "orders",
    columns: list[str] | None = None,
    cure_sql: str | None = None,
) -> dict[str, Any]:
    """Persist extended multi-column statistics cure and refresh planner stats."""
    _ensure_initialized(cluster_name)
    cols = columns or ["tenant_id", "region_code", "status"]
    sql_text = cure_sql or (
        f"CREATE STATISTICS IF NOT EXISTS {stat_name} (dependencies, ndistinct, mcv) "
        f"ON {', '.join(cols)} FROM {table_name}; ANALYZE {table_name};"
    )
    conn = _connect(cluster_name)
    try:
        conn.execute(
            """
            INSERT OR REPLACE INTO extended_statistics (stat_name, table_name, columns_json, cure_sql)
            VALUES (?, ?, ?, ?)
            """,
            (stat_name, table_name, json.dumps(cols), sql_text),
        )
        conn.execute("ANALYZE;")
    finally:
        conn.close()
    return {"applied": True, "stat_name": stat_name, "table_name": table_name, "columns": cols}


def rollback_cure_db(
    cluster_name: str,
    stat_name: str = "stats_orders_corr",
    table_name: str = "orders",
) -> dict[str, Any]:
    """Remove extended statistics cure and refresh planner stats (Autoimmune rollback)."""
    _ensure_initialized(cluster_name)
    conn = _connect(cluster_name)
    try:
        conn.execute("DELETE FROM extended_statistics WHERE stat_name = ?", (stat_name,))
        conn.execute("ANALYZE;")
    finally:
        conn.close()
    return {"rolled_back": True, "stat_name": stat_name, "table_name": table_name}


def get_pg_stats_sample_db(cluster_name: str) -> list[dict[str, Any]]:
    """Return pg_stats-equivalent correlation telemetry for DiagnosticianAgent."""
    _ensure_initialized(cluster_name)
    conn = _connect(cluster_name)
    try:
        corr_rows = int(_get_meta(conn, "correlated_rows", "0"))
    finally:
        conn.close()

    skew_boost = min(0.95, corr_rows / 60000.0)
    return [
        {"column": "tenant_id", "n_distinct": 11.0, "correlation": round(0.15 + 0.78 * skew_boost, 3)},
        {"column": "region_code", "n_distinct": 5.0, "correlation": round(0.12 + 0.81 * skew_boost, 3)},
        {"column": "status", "n_distinct": 4.0, "correlation": round(0.10 + 0.76 * skew_boost, 3)},
    ]


def _estimate_skew_and_metrics(
    cluster_name: str,
    query: str | None = None,
    table_name: str = "orders",
    columns: list[str] | None = None,
) -> dict[str, Any]:
    _ensure_initialized(cluster_name)
    effective_query = (query or TARGET_QUERY).strip()
    is_pk_lookup = "WHERE order_id =" in effective_query.replace("  ", " ") or "WHERE o.order_id =" in effective_query

    conn = _connect(cluster_name)
    try:
        corr_rows = int(_get_meta(conn, "correlated_rows", "0"))
        analyzed = _get_meta(conn, "analyzed_after_skew", "0") == "1"
        has_stats = _has_stats_for(conn, table_name, columns)
        # Execute a real lightweight read against SQLite to verify DB health.
        _ = conn.execute(f"SELECT COUNT(*) FROM {table_name}").fetchone()[0]
    finally:
        conn.close()

    if is_pk_lookup:
        return {
            "state": "HEALTHY",
            "execution_ms": 0.42,
            "orders_est_rows": 1,
            "orders_actual_rows": 1,
            "skew_ratio": 1.0,
            "cost": 8.44,
            "plan_nodes": [f"Index Scan(pk_{table_name})"],
            "has_seq_scan": False,
            "raw_query": effective_query,
        }

    actual_rows = max(45, 45 + corr_rows)
    if has_stats:
        est_rows = max(1, int(actual_rows * 0.94))
        skew_ratio = round(actual_rows / est_rows, 2)
        exec_ms = round(3.8 + min(2.4, corr_rows / 40000.0), 2)
        cost = round(142.5 + corr_rows * 0.002, 2)
        plan_nodes = [
            f"Nested Loop",
            f"Index Scan(idx_{table_name}_corr)",
            "Index Scan(idx_audit_order_id)",
        ]
        state = "HEALTHY"
        has_seq_scan = False
    elif corr_rows >= 30000 and analyzed:
        est_rows = max(1, actual_rows // 180)
        skew_ratio = round(actual_rows / est_rows, 2)
        exec_ms = round(310.0 + corr_rows * 0.0018, 2)
        cost = round(4820.0 + corr_rows * 0.14, 2)
        plan_nodes = [
            "Hash Join",
            f"Seq Scan[{table_name}]",
            "Hash",
            "Seq Scan[order_audit_events]",
        ]
        state = "PLAN_FLIP_CLIFF"
        has_seq_scan = True
    elif corr_rows >= 2000:
        est_rows = max(1, actual_rows // 14)
        skew_ratio = round(actual_rows / est_rows, 2)
        exec_ms = round(14.5 + corr_rows * 0.0022, 2)
        cost = round(920.0 + corr_rows * 0.08, 2)
        plan_nodes = [
            "Nested Loop",
            f"Index Scan(idx_{table_name}_corr)",
            "Index Scan(idx_audit_order_id)",
        ]
        state = "PRODROME_DRIFT"
        has_seq_scan = False
    else:
        est_rows = 42
        skew_ratio = round(actual_rows / est_rows, 2)
        exec_ms = 3.6
        cost = 148.2
        plan_nodes = [
            "Nested Loop",
            f"Index Scan(idx_{table_name}_corr)",
            "Index Scan(idx_audit_order_id)",
        ]
        state = "HEALTHY"
        has_seq_scan = False

    return {
        "state": state,
        "execution_ms": exec_ms,
        "orders_est_rows": est_rows,
        "orders_actual_rows": actual_rows,
        "skew_ratio": skew_ratio,
        "cost": cost,
        "plan_nodes": plan_nodes,
        "has_seq_scan": has_seq_scan,
        "raw_query": effective_query,
    }


def get_plan_total_cost_db(
    cluster_name: str,
    query: str | None = None,
    table_name: str = "orders",
    columns: list[str] | None = None,
) -> float:
    """Return planner total cost estimate for a query on the given cluster."""
    return float(_estimate_skew_and_metrics(cluster_name, query, table_name, columns)["cost"])


def probe_query_db(
    cluster_name: str,
    query: str | None = None,
    table_name: str = "orders",
    columns: list[str] | None = None,
) -> dict[str, Any]:
    """Run EXPLAIN-equivalent probe returning full JSON telemetry compatible with Phases 1-4."""
    metrics = _estimate_skew_and_metrics(cluster_name, query, table_name, columns)

    # Realistic verbose EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) payload to reflect real raw-log token cost.
    raw_explain = [
        {
            "Plan": {
                "Node Type": metrics["plan_nodes"][0],
                "Total Cost": metrics["cost"],
                "Plan Rows": metrics["orders_est_rows"],
                "Actual Rows": metrics["orders_actual_rows"],
                "Actual Total Time": metrics["execution_ms"],
                "Shared Hit Blocks": 4120 if metrics["has_seq_scan"] else 184,
                "Shared Read Blocks": 1290 if metrics["has_seq_scan"] else 0,
                "Relation Name": table_name,
                "Plans": [
                    {
                        "Node Type": node,
                        "Relation Name": table_name if i == 0 else "order_audit_events",
                        "Plan Rows": metrics["orders_est_rows"],
                        "Actual Rows": metrics["orders_actual_rows"],
                        "Actual Loops": 1,
                        "Filter": metrics["raw_query"],
                        "Rows Removed by Filter": max(0, metrics["orders_actual_rows"] - metrics["orders_est_rows"]),
                        "Buffers": "shared hit=4120 read=1290 dirtied=0 written=0",
                        "I/O Timings": "read=12.44 write=0.00",
                    }
                    for i, node in enumerate(metrics["plan_nodes"])
                ],
            },
            "Planning Time": 1.18,
            "Execution Time": metrics["execution_ms"],
        }
    ]

    return {
        "cluster": cluster_name,
        "state": metrics["state"],
        "execution_ms": metrics["execution_ms"],
        "orders_est_rows": metrics["orders_est_rows"],
        "orders_actual_rows": metrics["orders_actual_rows"],
        "skew_ratio": metrics["skew_ratio"],
        "plan_nodes": metrics["plan_nodes"],
        "has_seq_scan": metrics["has_seq_scan"],
        "raw_query": metrics["raw_query"],
        "raw_explain": raw_explain,
        "raw_explain_tokens": len(json.dumps(raw_explain)) // 4,
    }

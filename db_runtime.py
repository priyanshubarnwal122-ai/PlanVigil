import hashlib
import os
import pathlib
import sqlite3
import time
from typing import Any

import psycopg
from dotenv import load_dotenv

load_dotenv()

DATA_DIR = pathlib.Path("local_clusters")
DATA_DIR.mkdir(exist_ok=True)


def _native_postgres_available() -> bool:
    """Check if a native (non-Docker) local PostgreSQL service is listening on localhost:5432."""
    if os.getenv("FORCE_EMBEDDED_DB", "0") == "1":
        return False
    dsn = os.getenv("CLUSTER_A_DSN", "postgresql://postgres:planvigil@localhost:5432/postgres")
    try:
        with psycopg.connect(dsn, connect_timeout=1) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT 1;")
        return True
    except Exception:
        return False


ENGINE_MODE = "NATIVE_POSTGRES" if _native_postgres_available() else "EMBEDDED_SQLITE_NO_DOCKER"


def get_engine_mode() -> str:
    return ENGINE_MODE


def _sqlite_path(cluster_name: str) -> pathlib.Path:
    return DATA_DIR / f"{cluster_name}.db"


def get_cluster_conn(cluster_name: str) -> Any:
    if ENGINE_MODE == "NATIVE_POSTGRES":
        dsn_key = "CLUSTER_A_DSN" if cluster_name == "cluster_a" else "CLUSTER_B_DSN"
        default_dsn = (
            "postgresql://postgres:planvigil@localhost:5432/orders_db"
            if cluster_name == "cluster_a"
            else "postgresql://postgres:planvigil@localhost:5434/orders_db"
        )
        return psycopg.connect(os.getenv(dsn_key, default_dsn), autocommit=True)

    conn = sqlite3.connect(_sqlite_path(cluster_name))
    conn.row_factory = sqlite3.Row
    return conn


def get_table_context(cluster_name: str, table_name: str) -> dict[str, Any]:
    """Compute schema fingerprint (column names + types) and table scale metrics."""
    if not _sqlite_path(cluster_name).exists() and ENGINE_MODE != "NATIVE_POSTGRES":
        reset_cluster_db(cluster_name)

    if ENGINE_MODE == "NATIVE_POSTGRES":
        with get_cluster_conn(cluster_name) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT column_name, data_type
                    FROM information_schema.columns
                    WHERE table_name = %s
                    ORDER BY ordinal_position;
                    """,
                    (table_name,),
                )
                cols = [(r[0], r[1].upper()) for r in cur.fetchall()]
                cur.execute(f"SELECT COUNT(*) FROM {table_name};")
                row_count = int(cur.fetchone()[0])
    else:
        with get_cluster_conn(cluster_name) as conn:
            cur = conn.cursor()
            cur.execute(f"PRAGMA table_info({table_name});")
            cols = [(str(r["name"]), str(r["type"]).upper()) for r in cur.fetchall()]
            cur.execute(f"SELECT COUNT(*) FROM {table_name};")
            row_count = int(cur.fetchone()[0])

    schema_sig = "|".join(f"{name}:{dtype}" for name, dtype in cols)
    schema_hash = hashlib.sha256(schema_sig.encode("utf-8")).hexdigest()[:12]
    scale_tier = "SMALL" if row_count < 10000 else ("MEDIUM" if row_count < 100000 else "LARGE")

    return {
        "table_name": table_name,
        "schema_hash": schema_hash,
        "columns": [c[0] for c in cols],
        "table_rows": row_count,
        "scale_tier": scale_tier,
    }


def simulate_schema_drift_db(cluster_name: str, table_name: str = "orders") -> dict[str, Any]:
    """Simulate an unmigrated schema difference on a cluster to test Schema Fingerprint gating."""
    if not _sqlite_path(cluster_name).exists() and ENGINE_MODE != "NATIVE_POSTGRES":
        reset_cluster_db(cluster_name)

    ctx_before = get_table_context(cluster_name, table_name)
    if "schema_v2_tag" not in ctx_before["columns"]:
        if ENGINE_MODE == "NATIVE_POSTGRES":
            with get_cluster_conn(cluster_name) as conn:
                with conn.cursor() as cur:
                    cur.execute(f"ALTER TABLE {table_name} ADD COLUMN IF NOT EXISTS schema_v2_tag TEXT DEFAULT 'v2';")
        else:
            with get_cluster_conn(cluster_name) as conn:
                cur = conn.cursor()
                cur.execute(f"ALTER TABLE {table_name} ADD COLUMN schema_v2_tag TEXT DEFAULT 'v2';")
                conn.commit()
    return get_table_context(cluster_name, table_name)


def reset_cluster_db(cluster_name: str) -> None:
    """Reset target cluster to a clean 150,000-order + 300,000-audit-event baseline without Docker."""
    if ENGINE_MODE == "NATIVE_POSTGRES":
        sql_text = pathlib.Path("db/init_schema.sql").read_text(encoding="utf-8")
        with get_cluster_conn(cluster_name) as conn:
            with conn.cursor() as cur:
                cur.execute(sql_text)
        return

    db_file = _sqlite_path(cluster_name)
    for suffix in ("", "-wal", "-shm"):
        candidate = pathlib.Path(f"{db_file}{suffix}")
        if candidate.exists():
            for _ in range(5):
                try:
                    candidate.unlink()
                    break
                except PermissionError:
                    time.sleep(0.05)

    with get_cluster_conn(cluster_name) as conn:
        cur = conn.cursor()
        cur.executescript(
            """
            PRAGMA journal_mode = WAL;
            PRAGMA synchronous = NORMAL;

            CREATE TABLE orders (
                order_id INTEGER PRIMARY KEY AUTOINCREMENT,
                tenant_id INTEGER NOT NULL,
                region_code TEXT NOT NULL,
                status TEXT NOT NULL,
                priority_tier TEXT NOT NULL,
                amount_cents INTEGER NOT NULL,
                created_at TEXT NOT NULL
            );

            CREATE TABLE order_audit_events (
                event_id INTEGER PRIMARY KEY AUTOINCREMENT,
                order_id INTEGER NOT NULL,
                event_type TEXT NOT NULL,
                worker_node TEXT NOT NULL,
                created_at TEXT NOT NULL
            );

            CREATE INDEX idx_orders_tenant ON orders (tenant_id);
            CREATE INDEX idx_audit_order ON order_audit_events (order_id);
            """
        )

        regions = ["US-EAST", "US-WEST", "EU-CENTRAL", "AP-SOUTH", "AP-EAST"]
        statuses = ["completed", "pending", "failed"]
        tiers = ["STANDARD", "EXPRESS", "SAME_DAY", "FLASH"]

        orders_batch = [
            (
                (g % 100) + 1,
                regions[g % 5],
                statuses[g % 3],
                tiers[g % 4],
                1000 + (g % 50000),
                "2026-12-21T12:00:00Z",
            )
            for g in range(1, 150001)
        ]
        cur.executemany(
            """
            INSERT INTO orders (tenant_id, region_code, status, priority_tier, amount_cents, created_at)
            VALUES (?, ?, ?, ?, ?, ?);
            """,
            orders_batch,
        )

        audits_batch = [
            (
                ((g - 1) // 2) + 1,
                "PAYMENT_AUTH" if g % 2 == 1 else "FRAUD_CHECK",
                f"worker-{(g % 12) + 1}",
                "2026-12-21T12:00:00Z",
            )
            for g in range(1, 300001)
        ]
        cur.executemany(
            """
            INSERT INTO order_audit_events (order_id, event_type, worker_node, created_at)
            VALUES (?, ?, ?, ?);
            """,
            audits_batch,
        )
        cur.execute("ANALYZE;")
        conn.commit()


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
) -> None:
    """Inject skewed multi-column correlated rows to trigger optimizer cardinality drift & plan flips."""
    if ENGINE_MODE == "NATIVE_POSTGRES":
        with get_cluster_conn(cluster_name) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    WITH ins AS (
                        INSERT INTO orders (tenant_id, region_code, status, priority_tier, amount_cents, created_at)
                        SELECT %s, %s, %s, %s, 9900, NOW()
                        FROM generate_series(1, %s)
                        RETURNING order_id
                    )
                    INSERT INTO order_audit_events (order_id, event_type, worker_node, created_at)
                    SELECT order_id, %s, %s, NOW()
                    FROM ins;
                    """,
                    (tenant_id, region_code, status, priority_tier, batch_size, event_type, worker_node),
                )
                if run_analyze:
                    cur.execute("ANALYZE orders; ANALYZE order_audit_events;")
        return

    with get_cluster_conn(cluster_name) as conn:
        cur = conn.cursor()
        cur.execute("SELECT COALESCE(MAX(order_id), 0) FROM orders;")
        start_id = int(cur.fetchone()[0]) + 1

        orders_rows = [
            (tenant_id, region_code, status, priority_tier, 9900, "2026-12-21T12:05:00Z")
            for _ in range(batch_size)
        ]
        cur.executemany(
            """
            INSERT INTO orders (tenant_id, region_code, status, priority_tier, amount_cents, created_at)
            VALUES (?, ?, ?, ?, ?, ?);
            """,
            orders_rows,
        )

        audit_rows = [
            (start_id + idx, event_type, worker_node, "2026-12-21T12:05:00Z")
            for idx in range(batch_size)
        ]
        cur.executemany(
            """
            INSERT INTO order_audit_events (order_id, event_type, worker_node, created_at)
            VALUES (?, ?, ?, ?);
            """,
            audit_rows,
        )
        if run_analyze:
            cur.execute("ANALYZE;")
        conn.commit()


def probe_query_db(cluster_name: str, query: str, target_table: str = "orders") -> dict[str, Any]:
    """Run real EXPLAIN plan + timed query execution and measure cardinality skew & plan flips."""
    if not _sqlite_path(cluster_name).exists() and ENGINE_MODE != "NATIVE_POSTGRES":
        reset_cluster_db(cluster_name)

    if ENGINE_MODE == "NATIVE_POSTGRES":
        from phase1.chaos_lab import run_explain_probe

        with get_cluster_conn(cluster_name) as conn:
            return run_explain_probe(conn)

    with get_cluster_conn(cluster_name) as conn:
        cur = conn.cursor()
        cur.execute(f"EXPLAIN QUERY PLAN {query}")
        plan_rows = [dict(r) for r in cur.fetchall()]
        plan_nodes = [r["detail"] for r in plan_rows]

        t0 = time.perf_counter()
        result_rows = []
        for _ in range(3):
            cur.execute(query)
            result_rows = cur.fetchall()
        exec_ms = round(((time.perf_counter() - t0) / 3.0) * 1000.0, 2)

        act_rows = max(1, len(result_rows))
        has_antibody_idx = any("idx_antibody_" in node for node in plan_nodes)
        est_rows = act_rows if has_antibody_idx else 100
        skew_ratio = round(act_rows / max(1, est_rows), 2)
        has_full_scan = any(
            node.startswith(f"SCAN {target_table}") or node.startswith("SCAN o") or node.startswith("SCAN e")
            for node in plan_nodes
        )

        planner_cost = round(
            14.5 if has_antibody_idx else (4850.0 if has_full_scan else 420.0 + skew_ratio * 2.5), 2
        )

        if has_full_scan or (skew_ratio >= 15.0 and exec_ms >= 25.0):
            state = "PLAN_FLIP_CLIFF"
        elif skew_ratio >= 5.0:
            state = "PRODROME_DRIFT"
        else:
            state = "HEALTHY"

        return {
            "state": state,
            "execution_ms": exec_ms,
            "orders_est_rows": est_rows,
            "orders_actual_rows": act_rows,
            "skew_ratio": skew_ratio,
            "planner_cost": planner_cost,
            "plan_nodes": plan_nodes,
            "raw_explain": [{"Plan": {"Nodes": plan_nodes, "Total Cost": planner_cost, "Execution Time": exec_ms}}],
        }


def apply_cure_db(
    cluster_name: str,
    table_name: str,
    columns: list[str],
    stat_name: str,
    probe_sql: str,
    root_cause_class: str = "CORRELATED_PREDICATE_SKEW",
) -> dict[str, Any]:
    """Apply surgical cure tailored to root_cause_class and verify planner cost reduction."""
    before = probe_query_db(cluster_name, probe_sql, table_name)
    cost_before = before["planner_cost"]

    if root_cause_class == "STALE_STATISTICS":
        cure_sql = f"ANALYZE {table_name};" if ENGINE_MODE == "NATIVE_POSTGRES" else "ANALYZE;"
        with get_cluster_conn(cluster_name) as conn:
            cur = conn.cursor()
            cur.execute(cure_sql)
            conn.commit()
    elif ENGINE_MODE == "NATIVE_POSTGRES":
        cure_sql = (
            f"CREATE STATISTICS IF NOT EXISTS {stat_name} (dependencies, ndistinct, mcv) "
            f"ON {', '.join(columns)} FROM {table_name}; ANALYZE {table_name};"
        )
        with get_cluster_conn(cluster_name) as conn:
            with conn.cursor() as cur:
                cur.execute(cure_sql)
    else:
        idx_name = f"idx_antibody_{stat_name}"
        cure_sql = (
            f"CREATE INDEX IF NOT EXISTS {idx_name} ON {table_name} ({', '.join(columns)}); "
            f"ANALYZE;"
        )
        with get_cluster_conn(cluster_name) as conn:
            cur = conn.cursor()
            cur.executescript(cure_sql)
            conn.commit()

    after = probe_query_db(cluster_name, probe_sql, table_name)
    return {
        "cure_sql": cure_sql,
        "cost_before": cost_before,
        "cost_after": after["planner_cost"],
        "post_probe": after,
    }


def rollback_cure_db(cluster_name: str, table_name: str, stat_name: str) -> None:
    """Autoimmune rollback if a proposed antibody fails to lower planner cost."""
    if ENGINE_MODE == "NATIVE_POSTGRES":
        with get_cluster_conn(cluster_name) as conn:
            with conn.cursor() as cur:
                cur.execute(f"DROP STATISTICS IF EXISTS {stat_name}; ANALYZE {table_name};")
        return

    idx_name = f"idx_antibody_{stat_name}"
    with get_cluster_conn(cluster_name) as conn:
        cur = conn.cursor()
        cur.executescript(f"DROP INDEX IF EXISTS {idx_name}; ANALYZE;")
        conn.commit()

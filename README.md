# PlanVigil — Autonomous Query-Plan Regression & Cardinality-Drift Immune Network

> **Built for Meko ContextCon ("Remember Everything")** • Themes: **02 Incident Response (`Never Solve It Twice`)**, **07 Agent Auditability (`Show Your Work`)**, and **08 Token Efficiency (`Do More With Fewer Tokens`)**

**PlanVigil** is a biological-immune-system-inspired multi-agent network for PostgreSQL and YugabyteDB. Instead of reacting *after* a silent cost-based optimizer plan flip (`Index Scan` -> `Seq Scan`) degrades p99 latency, PlanVigil detects early **cardinality estimation skew** (`Actual Rows / Plan Rows`), distills privacy-sanitized SQL AST antibodies via `pglast`, stores them in **Meko's 3-tier persistent memory**, and preemptively inoculates sister database clusters before a single query slows down.

---

## Architecture & Meko 3-Tier Memory Governance

1. **`cluster_a_private` (Isolated Datapack):** Holds raw telemetry, SQL logs, and schema stats for Cluster A. Strictly inaccessible to Cluster B agents.
2. **`cluster_b_private` (Isolated Datapack):** Holds raw telemetry for Cluster B. Strictly inaccessible to Cluster A agents.
3. **`fleet_antibodies` (Shared Meko Memory):** Holds only verified, literal-stripped SQL AST fingerprints (`$1, $2, ...`), multi-column correlation signatures, and `CREATE STATISTICS` / `ANALYZE` cures.

### The 4 Autonomous Agents
* **`SentinelAgent`:** Continuously samples `EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)` to detect cardinality-skew prodromes before latency spikes.
* **`DiagnosticianAgent`:** Queries `pg_stats` (`correlation`, `n_distinct`) and synthesizes extended multi-column statistics cures.
* **`SanitizerAgent`:** Strips all private tenant IDs and string literals via `pglast` AST traversal and promotes compact ~160-token antibodies to Meko.
* **`InoculatorAgent`:** Watches sister clusters for early skew drift, queries Meko's `fleet_antibodies`, verifies planner cost improvement via an **Autoimmune Safety Guard** (rolling back automatically if cost does not improve), and inoculates preemptively.

---

## Quickstart (One-Command Local Reproduction)

### Prerequisites
* Docker Desktop (with WSL 2)
* Python 3.11+ & Node.js 20+
* Free Meko Cloud API Key (`https://mekodata.ai`)

### 1. Start PostgreSQL 17 & YugabyteDB Clusters
```bash
cp .env.example .env
# Add your MEKO_API_KEY inside .env
docker compose up -d
```

### 2. Install Python & Frontend Dependencies

```bash
python -m venv .venv
# Windows PowerShell: .\.venv\Scripts\Activate.ps1
pip install -e .
cd frontend && npm install && cd ..
```

### 3. Run the CLI Suites or Launch the Split-Screen Control Console

```bash
# Phase 1: Verify Meko MCP connection & trigger reproducible plan flip
python -m phase1.check_meko
python -m phase1.chaos_lab --target cluster_a

# Phase 2: End-to-end 4-agent cross-cluster immune loop
python -m phase2.immune_loop

# Phase 3: Governance proofs & 10-scenario Baseline vs. Meko benchmark
python -m phase3.benchmark_suite

# Phase 4: Launch FastAPI Control Plane + React Split-Screen Dashboard
uvicorn phase4.api:app --port 8000
# In a second terminal:
cd frontend && npm run dev
```

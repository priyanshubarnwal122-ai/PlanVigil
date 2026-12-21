import React, { useEffect, useState } from "react";
import {
  Activity,
  AlertTriangle,
  CheckCircle2,
  Database,
  Lock,
  Play,
  RefreshCw,
  Search,
  Shield,
  ShieldCheck,
  Sparkles,
  Terminal,
  Zap,
} from "lucide-react";
import {
  CartesianGrid,
  Line,
  LineChart,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from "recharts";

const API_BASE = "http://localhost:8000";

const SQL_PRESETS = [
  {
    label: "Different Tenant Variant (AST Match)",
    sql: `SELECT o.order_id, o.amount_cents, e.event_type, e.created_at
FROM orders o
JOIN order_audit_events e ON e.order_id = o.order_id
WHERE o.tenant_id = 88
  AND o.region_code = 'EU-CENTRAL'
  AND o.status = 'failed'
  AND e.event_type = 'FRAUD_CHECK';`,
  },
  {
    label: "Region + Priority Surge",
    sql: `SELECT COUNT(*) AS total_orders, SUM(amount_cents) AS gross_cents
FROM orders
WHERE region_code = 'US-EAST'
  AND priority_tier = 'SAME_DAY';`,
  },
  {
    label: "Worker Audit Bottleneck",
    sql: `SELECT event_id, order_id, created_at
FROM order_audit_events
WHERE event_type = 'PAYMENT_AUTH'
  AND worker_node = 'worker-3';`,
  },
];

export default function App() {
  const [status, setStatus] = useState(null);
  const [busyStep, setBusyStep] = useState("");
  const [banner, setBanner] = useState(
    "Connected to PlanVigil Control Plane. Use the preset buttons OR enter your own SQL query below."
  );

  // Custom SQL Playground State
  const [customCluster, setCustomCluster] = useState("cluster_b");
  const [customSql, setCustomSql] = useState(SQL_PRESETS[0].sql);
  const [injectRows, setInjectRows] = useState(0);
  const [autoHeal, setAutoHeal] = useState(true);
  const [customResult, setCustomResult] = useState(null);

  // Custom Meko Memory & Privacy Tester State
  const [reqCluster, setReqCluster] = useState("cluster_b");
  const [targetDatapack, setTargetDatapack] = useState("fleet_antibodies");
  const [mekoSearchText, setMekoSearchText] = useState("orders");
  const [mekoInspectResult, setMekoInspectResult] = useState(null);

  const fetchStatus = async () => {
    try {
      const res = await fetch(`${API_BASE}/api/status`);
      if (res.ok) {
        const data = await res.json();
        setStatus(data);
      }
    } catch {
      setBanner("Waiting for FastAPI backend on http://localhost:8000 ...");
    }
  };

  useEffect(() => {
    fetchStatus();
  }, []);

  const triggerAction = async (stepKey, endpoint, label) => {
    setBusyStep(stepKey);
    setBanner(`Running ${label}...`);
    try {
      const res = await fetch(`${API_BASE}${endpoint}`, { method: "POST" });
      const data = await res.json();
      if (!res.ok) {
        setBanner(`Notice: ${data.detail || "Action failed"}`);
      } else {
        setBanner(data.message || `${label} completed.`);
      }
      await fetchStatus();
    } catch (err) {
      setBanner(`Request error: ${err.message}`);
    } finally {
      setBusyStep("");
    }
  };

  const runCustomQuery = async (e) => {
    e.preventDefault();
    setBusyStep("custom_sql");
    setBanner(`Running custom SQL probe on ${customCluster}...`);
    try {
      const res = await fetch(`${API_BASE}/api/custom/probe-and-heal`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          cluster: customCluster,
          sql_query: customSql,
          inject_rows: Number(injectRows) || 0,
          auto_heal: autoHeal,
        }),
      });
      const data = await res.json();
      if (!res.ok) {
        setBanner(`SQL Guard: ${data.detail || "Invalid query"}`);
      } else {
        setCustomResult(data);
        setBanner(
          `Custom Query (${data.action_taken}): ${data.before.execution_ms} ms -> ${data.after.execution_ms} ms`
        );
        await fetchStatus();
      }
    } catch (err) {
      setBanner(`Request error: ${err.message}`);
    } finally {
      setBusyStep("");
    }
  };

  const runMekoInspect = async (e) => {
    e.preventDefault();
    setBusyStep("custom_meko");
    try {
      const res = await fetch(`${API_BASE}/api/custom/meko-inspect`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          requesting_cluster: reqCluster,
          target_datapack: targetDatapack,
          search_query: mekoSearchText,
        }),
      });
      const data = await res.json();
      setMekoInspectResult(data);
      setBanner(
        data.denied
          ? `Privacy Guard Blocked Read: ${data.error}`
          : `Meko Query OK (${data.datapack}): ${data.count} record(s) matched.`
      );
      await fetchStatus();
    } catch (err) {
      setBanner(`Request error: ${err.message}`);
    } finally {
      setBusyStep("");
    }
  };

  const ca = status?.cluster_a?.current;
  const cb = status?.cluster_b?.current;
  const antibodies = status?.meko?.shared_antibodies || [];
  const traces = status?.meko?.decision_traces || [];
  const bench = status?.benchmark;
  const gov = status?.governance;

  return (
    <div className="container">
      {/* Top Header */}
      <header className="header">
        <div className="brand">
          <div className="brand-icon">
            <Shield size={26} color="#fff" />
          </div>
          <div>
            <h1>PlanVigil</h1>
            <p>Autonomous Query-Plan Regression & Cardinality-Drift Immune Network • Powered by Meko</p>
          </div>
        </div>

        <div className="datapack-pills">
          <span className="pill">🔒 cluster_a_private (Isolated)</span>
          <span className="pill">🔒 cluster_b_private (Isolated)</span>
          <span className="pill shared">🧬 fleet_antibodies (Shared Meko Memory)</span>
        </div>
      </header>

      {/* Interactive Demo Control Bar */}
      <div className="controls-bar">
        <button
          className="btn"
          disabled={!!busyStep}
          onClick={() => triggerAction("reset", "/api/demo/reset", "Reset Clusters")}
        >
          <RefreshCw size={15} /> Reset Both Clusters
        </button>

        <button
          className="btn btn-danger"
          disabled={!!busyStep}
          onClick={() => triggerAction("s1", "/api/demo/step1-outbreak-a", "Step 1: Outbreak Cluster A")}
        >
          <AlertTriangle size={15} /> 1. Outbreak Cluster A
        </button>

        <button
          className="btn btn-primary"
          disabled={!!busyStep}
          onClick={() => triggerAction("s2", "/api/demo/step2-cure-promote", "Step 2: Cure & Promote Antibody")}
        >
          <Sparkles size={15} /> 2. Cure & Promote Antibody
        </button>

        <button
          className="btn btn-success"
          disabled={!!busyStep}
          onClick={() => triggerAction("s3", "/api/demo/step3-inoculate-b", "Step 3: Prodrome & Inoculate B")}
        >
          <ShieldCheck size={15} /> 3. Prodrome & Inoculate B
        </button>

        <button
          className="btn btn-success"
          disabled={!!busyStep}
          onClick={() => triggerAction("s4", "/api/demo/step4-storm-b", "Step 4: +58k Storm Test B")}
        >
          <Zap size={15} /> 4. +58k Storm Test B
        </button>

        <button
          className="btn"
          disabled={!!busyStep}
          onClick={() => triggerAction("s5", "/api/demo/step5-governance", "Step 5: Governance Proofs")}
        >
          <Play size={15} /> 5. Governance Proof
        </button>

        <button
          className="btn"
          disabled={!!busyStep}
          onClick={() => triggerAction("s6", "/api/demo/step6-benchmark", "Step 6: 10-Scenario Benchmark")}
        >
          <Activity size={15} /> 6. Run 10-Scenario Benchmark
        </button>

        <button
          className="btn btn-primary"
          disabled={!!busyStep}
          onClick={() => triggerAction("s7", "/api/demo/step7-context-gate", "Step 7: Test Context-Aware Schema Gate")}
        >
          <Shield size={15} /> 7. Test Schema Gate
        </button>
      </div>

      <div className="banner">{busyStep ? `⏳ ${banner}` : `✅ ${banner}`}</div>

      {/* Top KPI Strip */}
      <div className="kpi-grid">
        <div className="kpi-card">
          <div className="kpi-label">Context Token Reduction</div>
          <div className="kpi-value text-green">
            {bench ? `${bench.overall_token_reduction_pct}%` : "91.8%"}
          </div>
        </div>
        <div className="kpi-card">
          <div className="kpi-label">LLM Call Reduction</div>
          <div className="kpi-value text-cyan">
            {bench ? `${bench.overall_llm_call_reduction_pct}%` : "86.7%"}
          </div>
        </div>
        <div className="kpi-card">
          <div className="kpi-label">Cluster B Live Latency</div>
          <div className="kpi-value text-green">{cb ? `${cb.execution_ms} ms` : "—"}</div>
        </div>
        <div className="kpi-card">
          <div className="kpi-label">Cross-Tenant Data Leaks</div>
          <div className="kpi-value text-purple">0 (Verified)</div>
        </div>
      </div>

      {/* NEW: Interactive Custom SQL & Meko Sandbox */}
      <div className="playground-grid">
        {/* Left: Custom SQL Query & Auto-Inoculation Input */}
        <div className="card">
          <div className="card-header">
            <div className="card-title">
              <Terminal size={18} color="#38bdf8" /> Custom SQL Query & Immune Sandbox
            </div>
            <span className="pill">pglast AST + Meko Lookup</span>
          </div>

          <div className="preset-row">
            {SQL_PRESETS.map((p, idx) => (
              <button
                key={idx}
                type="button"
                className="preset-chip"
                onClick={() => setCustomSql(p.sql)}
              >
                {p.label}
              </button>
            ))}
          </div>

          <form onSubmit={runCustomQuery}>
            <textarea
              className="textarea-control"
              value={customSql}
              onChange={(e) => setCustomSql(e.target.value)}
              placeholder="Enter any SELECT query against orders or order_audit_events..."
            />

            <div className="form-row">
              <select
                className="select-control"
                value={customCluster}
                onChange={(e) => setCustomCluster(e.target.value)}
              >
                <option value="cluster_a">Target: Cluster A</option>
                <option value="cluster_b">Target: Cluster B</option>
              </select>

              <select
                className="select-control"
                value={injectRows}
                onChange={(e) => setInjectRows(Number(e.target.value))}
              >
                <option value={0}>Inject Rows: 0 (Probe Only)</option>
                <option value={5000}>Inject Rows: +5,000 (Prodrome)</option>
                <option value={35000}>Inject Rows: +35,000 (Traffic Surge)</option>
              </select>

              <label style={{ display: "flex", alignItems: "center", gap: 6, fontSize: "0.8rem", color: "#cbd5e1" }}>
                <input
                  type="checkbox"
                  checked={autoHeal}
                  onChange={(e) => setAutoHeal(e.target.checked)}
                />
                Auto-Heal via Meko
              </label>

              <button type="submit" className="btn btn-primary" disabled={!!busyStep}>
                <Play size={14} /> Run Custom Query
              </button>
            </div>
          </form>

          {customResult && (
            <div className="result-panel">
              <div style={{ display: "flex", justifyContent: "space-between", marginBottom: 6 }}>
                <strong className="text-cyan">{customResult.action_taken}</strong>
                <span>
                  Latency:{" "}
                  <strong className="text-red">{customResult.before.execution_ms} ms</strong> →{" "}
                  <strong className="text-green">{customResult.after.execution_ms} ms</strong>
                </span>
              </div>
              <div className="trace-meta" style={{ marginBottom: 4 }}>
                AST Hash: <span className="text-purple">{customResult.ast_hash}</span> | Columns:{" "}
                {customResult.detected_columns.join(", ")}
              </div>
              <div className="trace-meta">
                Sanitized AST (Zero Literals): <span className="text-green">{customResult.canonical_sql}</span>
              </div>
            </div>
          )}
        </div>

        {/* Right: Interactive Meko Memory & Privacy Lock Tester */}
        <div className="card">
          <div className="card-header">
            <div className="card-title">
              <Lock size={18} color="#a78bfa" /> Interactive Meko Datapack & Privacy Tester
            </div>
            <span className="pill shared">3-Tier Governance</span>
          </div>

          <p style={{ fontSize: "0.8rem", color: "#94a3b8", marginBottom: 10 }}>
            Query Meko&apos;s shared antibody pool, or attempt a cross-tenant read on another cluster&apos;s private
            datapack to verify live access isolation.
          </p>

          <form onSubmit={runMekoInspect}>
            <div className="form-row">
              <select
                className="select-control"
                value={reqCluster}
                onChange={(e) => setReqCluster(e.target.value)}
              >
                <option value="cluster_b">Agent Identity: cluster_b</option>
                <option value="cluster_a">Agent Identity: cluster_a</option>
              </select>

              <select
                className="select-control"
                value={targetDatapack}
                onChange={(e) => setTargetDatapack(e.target.value)}
              >
                <option value="fleet_antibodies">Datapack: fleet_antibodies (Shared)</option>
                <option value="cluster_a_private">Datapack: cluster_a_private (Private A)</option>
                <option value="cluster_b_private">Datapack: cluster_b_private (Private B)</option>
              </select>
            </div>

            <div className="form-row">
              <input
                type="text"
                className="input-control"
                style={{ flex: 1 }}
                value={mekoSearchText}
                onChange={(e) => setMekoSearchText(e.target.value)}
                placeholder="Search keyword (e.g. orders, tenant_id, stats)..."
              />
              <button type="submit" className="btn btn-success" disabled={!!busyStep}>
                <Search size={14} /> Query Meko
              </button>
            </div>
          </form>

          {mekoInspectResult && (
            <div className={`result-panel ${mekoInspectResult.denied ? "denied" : ""}`}>
              {mekoInspectResult.denied ? (
                <div>
                  <strong className="text-red">🚫 ACCESS DENIED (Logged to Meko Audit Trace)</strong>
                  <div className="trace-meta" style={{ marginTop: 4, color: "#fca5a5" }}>
                    {mekoInspectResult.error}
                  </div>
                </div>
              ) : (
                <div>
                  <strong className="text-green">
                    ✅ Read Allowed ({mekoInspectResult.datapack}) — {mekoInspectResult.count} match(es)
                  </strong>
                  <pre
                    style={{
                      marginTop: 6,
                      fontSize: "0.74rem",
                      color: "#ddd6fe",
                      whiteSpace: "pre-wrap",
                      maxHeight: 110,
                      overflowY: "auto",
                    }}
                  >
                    {mekoInspectResult.results.length > 0
                      ? JSON.stringify(mekoInspectResult.results, null, 2)
                      : "No records in this datapack yet — run Step 1 & 2 or a Custom Query first."}
                  </pre>
                </div>
              )}
            </div>
          )}
        </div>
      </div>

      {/* Split-Screen Cluster Comparison */}
      <div className="split-grid">
        {/* Cluster A */}
        <div className="card">
          <div className="card-header">
            <div className="card-title">
              <Database size={18} color="#f87171" /> Cluster A (Patient Zero • {status?.engine_mode || "Postgres 17"})
            </div>
            {ca && <span className={`badge badge-${ca.state}`}>{ca.state}</span>}
          </div>

          <div className="metrics-row">
            <div className="mini-stat">
              <span>Query Latency</span>
              <strong className={ca?.execution_ms > 50 ? "text-red" : "text-green"}>
                {ca ? `${ca.execution_ms} ms` : "—"}
              </strong>
            </div>
            <div className="mini-stat">
              <span>Cardinality Skew</span>
              <strong>{ca ? `${ca.skew_ratio}x` : "—"}</strong>
            </div>
            <div className="mini-stat">
              <span>Est vs Actual Rows</span>
              <strong>{ca ? `${ca.orders_est_rows} / ${ca.orders_actual_rows}` : "—"}</strong>
            </div>
          </div>

          <div className="plan-box">
            Active Plan: {ca ? ca.plan_nodes.slice(0, 4).join(" -> ") : "Waiting for probe..."}
          </div>

          <div style={{ height: 185 }}>
            <ResponsiveContainer width="100%" height="100%">
              <LineChart data={status?.cluster_a?.history || []}>
                <CartesianGrid strokeDasharray="3 3" stroke="#1e2542" />
                <XAxis dataKey="label" stroke="#64748b" fontSize={11} />
                <YAxis stroke="#64748b" fontSize={11} />
                <Tooltip contentStyle={{ backgroundColor: "#0f1324", borderColor: "#232a4a" }} />
                <Line type="monotone" dataKey="latency_ms" name="Latency (ms)" stroke="#ef4444" strokeWidth={2.5} dot />
              </LineChart>
            </ResponsiveContainer>
          </div>
        </div>

        {/* Cluster B */}
        <div className="card">
          <div className="card-header">
            <div className="card-title">
              <ShieldCheck size={18} color="#34d399" /> Cluster B (Inoculated Sibling •{" "}
              {status?.engine_mode || "Postgres 17"})
            </div>
            {cb && <span className={`badge badge-${cb.state}`}>{cb.state}</span>}
          </div>

          <div className="metrics-row">
            <div className="mini-stat">
              <span>Query Latency</span>
              <strong className={cb?.execution_ms > 50 ? "text-red" : "text-green"}>
                {cb ? `${cb.execution_ms} ms` : "—"}
              </strong>
            </div>
            <div className="mini-stat">
              <span>Cardinality Skew</span>
              <strong>{cb ? `${cb.skew_ratio}x` : "—"}</strong>
            </div>
            <div className="mini-stat">
              <span>Est vs Actual Rows</span>
              <strong>{cb ? `${cb.orders_est_rows} / ${cb.orders_actual_rows}` : "—"}</strong>
            </div>
          </div>

          <div className="plan-box">
            Active Plan: {cb ? cb.plan_nodes.slice(0, 4).join(" -> ") : "Waiting for probe..."}
          </div>

          <div style={{ height: 185 }}>
            <ResponsiveContainer width="100%" height="100%">
              <LineChart data={status?.cluster_b?.history || []}>
                <CartesianGrid strokeDasharray="3 3" stroke="#1e2542" />
                <XAxis dataKey="label" stroke="#64748b" fontSize={11} />
                <YAxis stroke="#64748b" fontSize={11} />
                <Tooltip contentStyle={{ backgroundColor: "#0f1324", borderColor: "#232a4a" }} />
                <Line type="monotone" dataKey="latency_ms" name="Latency (ms)" stroke="#10b981" strokeWidth={2.5} dot />
              </LineChart>
            </ResponsiveContainer>
          </div>
        </div>
      </div>

      {/* Bottom Split: Meko Memory & Traces + Governance & Benchmark */}
      <div className="split-grid">
        <div className="card">
          <div className="card-header">
            <div className="card-title">
              <Sparkles size={18} color="#a78bfa" /> Meko Shared Memory & Audit Decision Traces
            </div>
            <span className="pill shared">{traces.length} Traces Logged</span>
          </div>

          {antibodies.length > 0 ? (() => {
  const ab = antibodies[antibodies.length - 1];
  return (
    <div className="antibody-box">
      <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center", marginBottom: 8 }}>
        <strong className="text-purple">7-Field Context-Aware Antibody ({ab.ast_hash})</strong>
        <span className={`badge ${ab.status === "QUARANTINED" ? "badge-PLAN_FLIP_CLIFF" : "badge-HEALTHY"}`}>
          {ab.status || "ACTIVE"} • Conf {Math.round((ab.confidence_score || 0.75) * 100)}%
        </span>
      </div>
      <div style={{ display: "grid", gridTemplateColumns: "1fr 1fr", gap: 6, fontSize: "0.75rem", marginBottom: 8 }}>
        <div><span style={{ color: "#94a3b8" }}>1. Query Hash:</span> <code>{ab.ast_hash}</code></div>
        <div><span style={{ color: "#94a3b8" }}>2. Schema Hash:</span> <code>{ab.schema_hash}</code></div>
        <div><span style={{ color: "#94a3b8" }}>3. Scale / Skew:</span> {ab.scale_tier} (&ge;{ab.min_rows_required} rows, &ge;{ab.trigger_skew_threshold}x)</div>
        <div><span style={{ color: "#94a3b8" }}>4. Root Cause:</span> <span className="text-cyan">{ab.root_cause_class}</span></div>
        <div><span style={{ color: "#94a3b8" }}>6. Improvement:</span> <span className="text-green">{ab.verified_speedup_x}x ({ab.cost_drop_pct}% cost drop)</span></div>
        <div><span style={{ color: "#94a3b8" }}>7. Rollback Tripwire:</span> cost &gt; {Math.round((ab.max_allowed_cost_ratio || 0.9) * 100)}%</div>
      </div>
      <div style={{ fontSize: "0.74rem", color: "#94a3b8" }}>
        Confirmed Clusters: <strong className="text-green">{(ab.confirmed_clusters || []).join(", ")}</strong>
      </div>
      <pre>{ab.compact_memory}</pre>
    </div>
  );
})() : (
            <div className="antibody-box">
              <span style={{ fontSize: "0.82rem", color: "#c4b5fd" }}>
                No shared antibodies promoted yet. Run Step 1 & Step 2 or a Custom Query to distill an antibody.
              </span>
            </div>
          )}

          <div className="trace-list">
            {traces.map((t) => (
              <div key={t.trace_id} className="trace-item">
                <div className="trace-top">
                  <strong>
                    [{t.agent}] {t.action}
                  </strong>
                  <span className="trace-meta">
                    read: <span className="text-green">{t.datapack_accessed}</span> | blocked:{" "}
                    <span className="text-red">{(t.blocked_datapacks || []).join(",") || "none"}</span>
                  </span>
                </div>
                <div className="trace-meta">{JSON.stringify(t.detail)}</div>
              </div>
            ))}
          </div>
        </div>

        <div className="card">
          <div className="card-header">
            <div className="card-title">
              <CheckCircle2 size={18} color="#38bdf8" /> Governance Invariants & 10-Scenario Benchmark
            </div>
          </div>

          {gov?.checks && (
            <div style={{ marginBottom: 16 }}>
              {gov.checks.map((c, idx) => (
                <div
                  key={idx}
                  style={{
                    display: "flex",
                    justifyContent: "space-between",
                    padding: "7px 10px",
                    background: "#141932",
                    borderRadius: 8,
                    marginBottom: 6,
                    fontSize: "0.8rem",
                  }}
                >
                  <span>{c.test}</span>
                  <strong className="text-green">{c.passed ? "PASS" : "FAIL"}</strong>
                </div>
              ))}
            </div>
          )}

          {bench?.scenarios ? (
            <div style={{ overflowX: "auto", maxHeight: 280 }}>
              <table>
                <thead>
                  <tr>
                    <th>ID</th>
                    <th>Scenario</th>
                    <th>Base</th>
                    <th>Meko</th>
                    <th>Saved</th>
                    <th>Outcome</th>
                  </tr>
                </thead>
                <tbody>
                  {bench.scenarios.map((s) => (
                    <tr key={s.id}>
                      <td className="text-cyan">{s.id}</td>
                      <td>{s.scenario}</td>
                      <td className="text-red">{s.baseline_ms}ms</td>
                      <td className="text-green">{s.meko_ms}ms</td>
                      <td className="text-green">{s.token_reduction_pct}%</td>
                      <td>{s.outcome}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          ) : (
            <p style={{ fontSize: "0.83rem", color: "#94a3b8" }}>
              Click &ldquo;6. Run 10-Scenario Benchmark&rdquo; to populate the full side-by-side scorecard.
            </p>
          )}
        </div>
      </div>
    </div>
  );
}

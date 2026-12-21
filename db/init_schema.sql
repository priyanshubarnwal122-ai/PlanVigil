CREATE EXTENSION IF NOT EXISTS pg_stat_statements;

DROP TABLE IF EXISTS order_audit_events CASCADE;
DROP TABLE IF EXISTS orders CASCADE;

CREATE TABLE orders (
    order_id BIGSERIAL PRIMARY KEY,
    tenant_id INT NOT NULL,
    region_code VARCHAR(16) NOT NULL,
    status VARCHAR(24) NOT NULL,
    priority_tier VARCHAR(16) NOT NULL,
    amount_cents BIGINT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE order_audit_events (
    event_id BIGSERIAL PRIMARY KEY,
    order_id BIGINT NOT NULL REFERENCES orders(order_id) ON DELETE CASCADE,
    event_type VARCHAR(32) NOT NULL,
    worker_node VARCHAR(32) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Single-column and partial composite indexes; no extended statistics yet.
CREATE INDEX idx_orders_tenant_status ON orders (tenant_id, status);
CREATE INDEX idx_orders_region_priority ON orders (region_code, priority_tier);
CREATE INDEX idx_audit_order_event ON order_audit_events (order_id, event_type);

-- Seed balanced data across 100 tenants, 5 regions, 3 statuses, and 4 tiers.
INSERT INTO orders (tenant_id, region_code, status, priority_tier, amount_cents, created_at)
SELECT
    (g % 100) + 1,
    (ARRAY['US-EAST', 'US-WEST', 'EU-CENTRAL', 'AP-SOUTH', 'AP-EAST'])[(g % 5) + 1],
    (ARRAY['completed', 'pending', 'failed'])[(g % 3) + 1],
    (ARRAY['STANDARD', 'EXPRESS', 'SAME_DAY', 'FLASH'])[(g % 4) + 1],
    1000 + (g % 50000),
    NOW() - ((g % 10000) || ' seconds')::INTERVAL
FROM generate_series(1, 150000) AS g;

-- Seed two audit events per order.
INSERT INTO order_audit_events (order_id, event_type, worker_node, created_at)
SELECT
    ((g - 1) / 2) + 1,
    CASE WHEN g % 2 = 1 THEN 'PAYMENT_AUTH' ELSE 'FRAUD_CHECK' END,
    'worker-' || ((g % 12) + 1),
    NOW() - ((g % 10000) || ' seconds')::INTERVAL
FROM generate_series(1, 300000) AS g;

ANALYZE orders;
ANALYZE order_audit_events;

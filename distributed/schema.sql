CREATE TABLE IF NOT EXISTS tenants (
 id text PRIMARY KEY, token_hash text UNIQUE NOT NULL, concurrency integer NOT NULL CHECK(concurrency>0), weight integer NOT NULL DEFAULT 1 CHECK(weight>0), virtual_finish double precision NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS runs (
 id text PRIMARY KEY, tenant text NOT NULL REFERENCES tenants(id), idem text NOT NULL, request_hash text NOT NULL, payload jsonb NOT NULL,
 status text NOT NULL CHECK(status IN ('QUEUED','DISPATCHED','RUNNING','SUCCEEDED','FAILED','CANCELLED','TIMED_OUT','NEEDS_RECONCILIATION')),
 priority integer NOT NULL DEFAULT 0, step integer NOT NULL DEFAULT 0, attempt integer NOT NULL DEFAULT 0, max_attempts integer NOT NULL DEFAULT 3,
 generation bigint NOT NULL DEFAULT 0, lease_until timestamptz, available_at timestamptz NOT NULL DEFAULT now(), deadline timestamptz NOT NULL,
 cancelled boolean NOT NULL DEFAULT false, result jsonb, error text, created timestamptz NOT NULL DEFAULT now(), updated timestamptz NOT NULL DEFAULT now(), UNIQUE(tenant,idem)
);
CREATE INDEX IF NOT EXISTS runs_schedule ON runs(tenant,status,priority DESC,created);
CREATE INDEX IF NOT EXISTS runs_recovery ON runs(status,lease_until);
CREATE TABLE IF NOT EXISTS events (id bigserial PRIMARY KEY, run_id text NOT NULL REFERENCES runs(id), created timestamptz NOT NULL DEFAULT now(), kind text NOT NULL, detail jsonb NOT NULL DEFAULT '{}');
CREATE INDEX IF NOT EXISTS events_run ON events(run_id,id);
CREATE TABLE IF NOT EXISTS effects (run_id text NOT NULL REFERENCES runs(id), operation_id text NOT NULL UNIQUE, status text NOT NULL, result jsonb, PRIMARY KEY(run_id,operation_id));
CREATE TABLE IF NOT EXISTS outbox (id bigserial PRIMARY KEY, run_id text NOT NULL REFERENCES runs(id), generation bigint NOT NULL, created timestamptz NOT NULL DEFAULT now(), delivered_at timestamptz, UNIQUE(run_id,generation));
CREATE INDEX IF NOT EXISTS outbox_pending ON outbox(id) WHERE delivered_at IS NULL;

ALTER TABLE tenants ADD COLUMN IF NOT EXISTS rate_per_second double precision NOT NULL DEFAULT 100;
ALTER TABLE tenants ADD COLUMN IF NOT EXISTS burst double precision NOT NULL DEFAULT 1000;
ALTER TABLE tenants ADD COLUMN IF NOT EXISTS tokens double precision NOT NULL DEFAULT 1000;
ALTER TABLE tenants ADD COLUMN IF NOT EXISTS token_updated timestamptz NOT NULL DEFAULT clock_timestamp();

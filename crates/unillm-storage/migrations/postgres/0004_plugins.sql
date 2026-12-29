-- Protobuf/gRPC plugin registrations (agentgateway-inspired). Mirrors ../sqlite/0004_plugins.sql.
CREATE TABLE plugins (
  id            UUID        PRIMARY KEY,
  name          TEXT        NOT NULL UNIQUE,
  endpoint      TEXT        NOT NULL,
  enabled       BOOLEAN     NOT NULL DEFAULT true,
  priority      INT         NOT NULL DEFAULT 0,
  timeout_ms    BIGINT      NOT NULL DEFAULT 5000,
  failure_mode  TEXT        NOT NULL DEFAULT 'fail_open',
  hooks         JSONB       NOT NULL DEFAULT '["on_request"]',
  model_filter  JSONB       NOT NULL DEFAULT '[]',
  config        JSONB       NOT NULL DEFAULT '{}',
  created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX ix_plugins_priority ON plugins(priority);

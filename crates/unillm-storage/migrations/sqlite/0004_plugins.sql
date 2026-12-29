-- Protobuf/gRPC plugin registrations (agentgateway-inspired).
CREATE TABLE plugins (
  id            TEXT    PRIMARY KEY,
  name          TEXT    NOT NULL UNIQUE,
  endpoint      TEXT    NOT NULL,
  enabled       INTEGER NOT NULL DEFAULT 1,
  priority      INTEGER NOT NULL DEFAULT 0,
  timeout_ms    INTEGER NOT NULL DEFAULT 5000,
  failure_mode  TEXT    NOT NULL DEFAULT 'fail_open',
  hooks         TEXT    NOT NULL DEFAULT '["on_request"]', -- JSON array of hook names
  model_filter  TEXT    NOT NULL DEFAULT '[]',             -- JSON array of model patterns
  config        TEXT    NOT NULL DEFAULT '{}',             -- JSON object forwarded to plugin
  created_at    TEXT    NOT NULL,
  updated_at    TEXT    NOT NULL
);
CREATE INDEX ix_plugins_priority ON plugins(priority);

-- First-class Provider table (1 Provider -> N Keys).
CREATE TABLE providers (
  id              TEXT    PRIMARY KEY,
  name            TEXT    NOT NULL UNIQUE,
  provider_type   TEXT    NOT NULL,                      -- openai | anthropic | openrouter | deepseek
  base_url        TEXT    NOT NULL,
  default_headers TEXT    NOT NULL DEFAULT '{}',         -- JSON object of shared upstream headers
  timeout_secs    INTEGER,
  max_retries     INTEGER NOT NULL DEFAULT 2,
  enabled         INTEGER NOT NULL DEFAULT 1,
  created_at      TEXT    NOT NULL,                      -- RFC3339
  updated_at      TEXT    NOT NULL
);

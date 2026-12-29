-- Multi-key provider pool table (Bifrost-inspired). Stores weighted upstream API keys per provider.
CREATE TABLE provider_keys (
  id            TEXT    PRIMARY KEY,
  provider      TEXT    NOT NULL,
  name          TEXT    NOT NULL,
  api_key       TEXT    NOT NULL,
  base_url      TEXT,
  models        TEXT    NOT NULL DEFAULT '[]',           -- JSON array of model patterns; [] or ["*"] = all
  weight        REAL    NOT NULL DEFAULT 1.0,
  extra_headers TEXT    NOT NULL DEFAULT '{}',           -- JSON object of extra upstream headers
  enabled       INTEGER NOT NULL DEFAULT 1,
  created_at    TEXT    NOT NULL,                        -- RFC3339
  updated_at    TEXT    NOT NULL,
  UNIQUE (provider, name)
);
CREATE INDEX ix_provider_keys_provider ON provider_keys(provider);

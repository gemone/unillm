-- Multi-key provider pool table (Bifrost-inspired). Mirrors ../sqlite/0003_provider_keys.sql.
CREATE TABLE provider_keys (
  id            UUID             PRIMARY KEY,
  provider      TEXT             NOT NULL,
  name          TEXT             NOT NULL,
  api_key       TEXT             NOT NULL,
  base_url      TEXT,
  models        JSONB            NOT NULL DEFAULT '[]',
  weight        DOUBLE PRECISION NOT NULL DEFAULT 1.0,
  extra_headers JSONB            NOT NULL DEFAULT '{}',
  enabled       BOOLEAN          NOT NULL DEFAULT true,
  created_at    TIMESTAMPTZ      NOT NULL DEFAULT now(),
  updated_at    TIMESTAMPTZ      NOT NULL DEFAULT now(),
  UNIQUE (provider, name)
);
CREATE INDEX ix_provider_keys_provider ON provider_keys(provider);

-- First-class Provider table (1 Provider -> N Keys). Mirrors ../sqlite/0005_providers.sql.
CREATE TABLE providers (
  id              UUID        PRIMARY KEY,
  name            TEXT        NOT NULL UNIQUE,
  provider_type   TEXT        NOT NULL,
  base_url        TEXT        NOT NULL,
  default_headers JSONB       NOT NULL DEFAULT '{}',
  timeout_secs    INT,
  max_retries     INT         NOT NULL DEFAULT 2,
  enabled         BOOLEAN     NOT NULL DEFAULT true,
  created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Multi-plugin attachment on providers and routes, plus global/scoped plugin execution.
-- Mirrors ../sqlite/0006_provider_route_plugins.sql.
ALTER TABLE providers ADD COLUMN plugins JSONB NOT NULL DEFAULT '[]'::jsonb;
ALTER TABLE routes ADD COLUMN plugins JSONB NOT NULL DEFAULT '[]'::jsonb;
ALTER TABLE plugins ADD COLUMN scope TEXT NOT NULL DEFAULT 'global';

-- Multi-plugin attachment on providers and routes, plus global/scoped plugin execution.
ALTER TABLE providers ADD COLUMN plugins TEXT NOT NULL DEFAULT '[]';
ALTER TABLE routes ADD COLUMN plugins TEXT NOT NULL DEFAULT '[]';
ALTER TABLE plugins ADD COLUMN scope TEXT NOT NULL DEFAULT 'global';

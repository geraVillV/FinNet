CREATE TABLE finnet_schema_version (version integer PRIMARY KEY);
CREATE TABLE finnet_configs (config_version text PRIMARY KEY, signal_threshold numeric NOT NULL CHECK (signal_threshold >= 0), minimum_net_margin numeric NOT NULL CHECK (minimum_net_margin >= 0));
CREATE TABLE finnet_evaluations (
 evaluation_id text PRIMARY KEY, evaluated_at timestamptz NOT NULL,
 payload jsonb NOT NULL
);
CREATE TABLE finnet_episodes (
 episode_id text PRIMARY KEY, condition_id text NOT NULL, strategy text NOT NULL,
 config_version text NOT NULL, size numeric NOT NULL CHECK (size > 0),
 status text NOT NULL CHECK (status IN ('ACTIVE','CLOSED')),
 last_positive_at timestamptz NOT NULL, ended_at timestamptz,
 revision bigint NOT NULL CHECK (revision > 0), payload jsonb NOT NULL,
 CHECK ((status = 'ACTIVE' AND ended_at IS NULL AND payload->>'end_reason' IS NULL) OR (status = 'CLOSED' AND ended_at IS NOT NULL AND ended_at >= last_positive_at AND payload->>'end_reason' IS NOT NULL))
);
CREATE UNIQUE INDEX IF NOT EXISTS finnet_one_active_episode ON finnet_episodes
 (condition_id, strategy, config_version, size) WHERE status = 'ACTIVE';
CREATE TABLE finnet_summaries (
 universe_id text NOT NULL, config_version text NOT NULL, strategy text NOT NULL,
 size numeric NOT NULL CHECK (size > 0), window_start timestamptz NOT NULL,
 window_end timestamptz NOT NULL CHECK (window_end > window_start),
 revision bigint NOT NULL CHECK (revision > 0), payload jsonb NOT NULL,
 PRIMARY KEY (universe_id, config_version, strategy, size, window_start, window_end)
);
INSERT INTO finnet_schema_version VALUES (3);

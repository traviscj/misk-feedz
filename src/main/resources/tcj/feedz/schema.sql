-- misk-feedz canonical tables (MySQL). Copy each statement into your own migrations: the library
-- checks for them at startup but never creates or alters anything.
--
-- Every feed table additionally needs:
--   id            BIGINT primary key
--   feed_sync_id  BIGINT NULL, with a UNIQUE KEY   -- set to NULL by every mutation of the row
--   shard         INT NOT NULL                      -- only if consumers fetch by shard

CREATE TABLE sequences (
  id BIGINT NOT NULL AUTO_INCREMENT,
  name VARCHAR(255) NOT NULL,
  value BIGINT NOT NULL DEFAULT 0,
  publishing_enabled TINYINT(1) NOT NULL DEFAULT 1,
  PRIMARY KEY (id),
  UNIQUE KEY u_name (name)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- Timestamps are UTC. updated_at moves only on operator changes (enable/disable, rewind, reshard);
-- last_advanced_at moves only when a consumer's commit moves token.
CREATE TABLE feed_cursors (
  id BIGINT NOT NULL AUTO_INCREMENT,
  consumer VARCHAR(255) NOT NULL,
  feed VARCHAR(64) NOT NULL,
  shard INT NOT NULL DEFAULT 0,
  shard_count INT NOT NULL DEFAULT 1,
  token VARCHAR(255) NULL,
  enabled TINYINT(1) NOT NULL DEFAULT 1,
  created_at DATETIME(3) NOT NULL,
  updated_at DATETIME(3) NOT NULL,
  last_advanced_at DATETIME(3) NULL,
  PRIMARY KEY (id),
  UNIQUE KEY u_consumer_feed_shard (consumer, feed, shard)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

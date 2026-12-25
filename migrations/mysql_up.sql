-- All times are UTC and come from the clock of the MySQL server.
-- The collation is binary: "High" and "high" are two queues.
CREATE TABLE IF NOT EXISTS jobs (
    id              BIGINT UNSIGNED   NOT NULL AUTO_INCREMENT PRIMARY KEY,
    queue           VARCHAR(50)       NOT NULL,
    handler         VARCHAR(100)      NOT NULL,
    payload         MEDIUMTEXT        NOT NULL,           -- not JSON, which would rewrite numbers and key order
    idempotency_key VARCHAR(191)      NULL,
    attempts        SMALLINT UNSIGNED NOT NULL DEFAULT 0,
    max_attempts    SMALLINT UNSIGNED NOT NULL,
    timeout_us      BIGINT            NOT NULL DEFAULT 0, -- 0 means no limit
    status          ENUM('pending','running','done','failed') NOT NULL DEFAULT 'pending',
    error_message   TEXT              NULL,
    lease_token     CHAR(32)          NOT NULL DEFAULT '',
    lease_until     DATETIME(6)       NULL,
    available_at    DATETIME(6)       NOT NULL,
    created_at      DATETIME(6)       NOT NULL,
    finished_at     DATETIME(6)       NULL,
    UNIQUE KEY uniq_idempotency_key (idempotency_key),
    KEY idx_claim (queue, status, available_at, id),
    KEY idx_lease (status, lease_until),
    KEY idx_finished (status, finished_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

CREATE TABLE IF NOT EXISTS paused_queues (
    queue VARCHAR(50) NOT NULL PRIMARY KEY
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;

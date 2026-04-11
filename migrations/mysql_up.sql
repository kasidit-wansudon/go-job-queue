CREATE TABLE IF NOT EXISTS jobs (
    id            BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    queue         VARCHAR(50)     NOT NULL DEFAULT 'default',
    handler       VARCHAR(100)    NOT NULL,
    payload       JSON            NOT NULL,
    attempts      TINYINT         NOT NULL DEFAULT 0,
    max_attempts  TINYINT         NOT NULL DEFAULT 3,
    status        ENUM('pending','running','done','failed') NOT NULL DEFAULT 'pending',
    error_message TEXT,
    available_at  DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP,
    started_at    DATETIME,
    completed_at  DATETIME,
    created_at    DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_queue_status_available (queue, status, available_at)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS dead_letter_jobs (
    id            BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    original_id   BIGINT UNSIGNED NOT NULL,
    queue         VARCHAR(50)     NOT NULL,
    handler       VARCHAR(100)    NOT NULL,
    payload       JSON            NOT NULL,
    error_message TEXT,
    failed_at     DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP
) ENGINE=InnoDB;

CREATE TABLE webtoon_accounts (
  owner_id VARCHAR(20) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
  deleted_at BIGINT NULL,
  delete_operation_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin NULL,
  delete_requested_at VARCHAR(40) CHARACTER SET ascii COLLATE ascii_bin NULL
) ENGINE=InnoDB;

CREATE TABLE webtoon_jobs (
  job_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
  owner_id VARCHAR(20) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  expires_at BIGINT NOT NULL,
  work_at BIGINT NULL,
  state_json JSON NULL,
  KEY webtoon_job_owner (owner_id, job_id),
  KEY webtoon_job_work (work_at, job_id),
  KEY webtoon_job_expiry (expires_at, job_id)
) ENGINE=InnoDB;

CREATE TABLE webtoon_idempotency (
  owner_id VARCHAR(20) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  operation VARCHAR(48) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  request_key VARCHAR(128) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  digest CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  job_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  PRIMARY KEY (owner_id, operation, request_key),
  KEY webtoon_idempotency_job (job_id)
) ENGINE=InnoDB;

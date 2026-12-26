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

-- 公開前の物理キーと転送識別子を保持する。退会で JSON が消えても本文を含めずに転送を追跡する。
CREATE TABLE webtoon_asset_writes (
  intent_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
  job_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  revision BIGINT NOT NULL,
  objects_json JSON NOT NULL,
  started_at BIGINT NOT NULL,
  discard_at BIGINT NULL,
  multipart_scope CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NULL,
  recover_at BIGINT NULL,
  fenced TINYINT NOT NULL DEFAULT 0,
  KEY webtoon_multipart_due (multipart_scope, recover_at, intent_id),
  KEY webtoon_asset_job (job_id),
  KEY webtoon_asset_discard (discard_at, intent_id)
) ENGINE=InnoDB;

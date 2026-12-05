CREATE TABLE IF NOT EXISTS namespaces (
    namespace TEXT PRIMARY KEY,
    head_seq INTEGER NOT NULL DEFAULT 0,
    min_valid_seq INTEGER NOT NULL DEFAULT 0,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

ALTER TABLE files ADD COLUMN last_seq INTEGER NOT NULL DEFAULT 0;
CREATE INDEX IF NOT EXISTS idx_files_ns_seq ON files(namespace, last_seq);

CREATE TABLE versions_new (
    file_id TEXT REFERENCES files(id),
    version INTEGER,
    blob_sha256 TEXT REFERENCES blobs(sha256),
    size_bytes INTEGER,
    op TEXT NOT NULL CHECK(op IN ('put', 'delete')),
    seq INTEGER NOT NULL,
    created_by TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY(file_id, version),
    CHECK((op = 'put' AND blob_sha256 IS NOT NULL) OR (op = 'delete' AND blob_sha256 IS NULL))
);

INSERT INTO versions_new (file_id, version, blob_sha256, size_bytes, op, seq, created_by, created_at)
SELECT file_id, version, blob_sha256, size_bytes, 'put', 0, created_by, created_at
FROM versions;

DROP TABLE versions;
ALTER TABLE versions_new RENAME TO versions;

CREATE INDEX IF NOT EXISTS idx_versions_blob ON versions(blob_sha256);

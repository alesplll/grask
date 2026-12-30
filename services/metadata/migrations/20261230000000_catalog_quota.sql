-- +goose Up
-- NULL means no reservation, 0 means a charged empty object.
ALTER TABLE upload_operations ADD COLUMN reserved_bytes bigint CHECK (reserved_bytes >= 0);
CREATE INDEX buckets_quota_owner ON buckets(owner_id);

-- A version contributes at most once in any MVCC snapshot. Publication
-- replaces a reservation with the actual blob, including historical versions.
CREATE VIEW quota_charges AS
SELECT b.owner_id, b.id AS bucket_id, v.size_bytes AS bytes
FROM buckets b JOIN objects o ON o.bucket_id=b.id JOIN versions v ON v.object_id=o.id
WHERE v.kind='blob' AND v.state='committed'
UNION ALL
SELECT b.owner_id, b.id, u.reserved_bytes
FROM upload_operations u JOIN objects o ON o.id=u.object_id AND o.pending_version_id=u.version_id
JOIN buckets b ON b.id=o.bucket_id AND b.owner_id=u.owner_id
WHERE u.reserved_bytes IS NOT NULL AND NOT u.aborted AND u.version_result IS NULL;

-- +goose Down
DROP VIEW quota_charges;
DROP INDEX buckets_quota_owner;
ALTER TABLE upload_operations DROP COLUMN reserved_bytes;

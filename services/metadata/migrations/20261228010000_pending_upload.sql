-- +goose Up
-- The journal must survive removal of both the version and its generation.
ALTER TABLE upload_operations
    ADD COLUMN object_id uuid,
    ADD COLUMN version_id uuid UNIQUE,
    ADD CONSTRAINT upload_target_pair CHECK ((object_id IS NULL) = (version_id IS NULL));

-- Drained pre-upgrade intents have no version to finalize. Fence them and
-- enqueue only unclaimed blobs, just as the old expiry worker did.
WITH stale AS (
    UPDATE upload_operations SET aborted=true WHERE NOT aborted AND version_result IS NULL
    RETURNING blob_id
), discarded AS (
    INSERT INTO registered_blobs SELECT blob_id FROM stale ON CONFLICT DO NOTHING RETURNING blob_id
)
INSERT INTO object_delete_outbox(object_id, version_id, blob_id, retire_object)
SELECT gen_random_uuid(), gen_random_uuid(), blob_id, false FROM discarded;

-- Both explicit abort and the expiration worker lock the journal first.
-- Never clear a newer pointer or retire grants on a failed overwrite.
-- +goose StatementBegin
CREATE FUNCTION cleanup_pending_upload() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM 1 FROM objects WHERE id=NEW.object_id FOR UPDATE;
    DELETE FROM versions WHERE id=NEW.version_id AND object_id=NEW.object_id
        AND state='pending' AND blob_id=NEW.blob_id;
    UPDATE objects SET pending_version_id=NULL
        WHERE id=NEW.object_id AND pending_version_id=NEW.version_id;
    IF FOUND THEN
        DELETE FROM objects WHERE id=NEW.object_id AND current_version_id IS NULL
            AND NOT EXISTS (SELECT FROM versions WHERE object_id=NEW.object_id);
    END IF;
    INSERT INTO object_delete_outbox(object_id,version_id,blob_id,retire_object)
    VALUES (NEW.object_id,NEW.version_id,NEW.blob_id,false);
    RETURN NEW;
END;
$$;
-- +goose StatementEnd
CREATE TRIGGER abort_pending_upload AFTER UPDATE OF aborted ON upload_operations
    FOR EACH ROW WHEN (NEW.aborted AND NOT OLD.aborted AND NEW.version_id IS NOT NULL)
    EXECUTE FUNCTION cleanup_pending_upload();

-- +goose Down
-- Fence unfinished uploads before removing the only link to their versions.
UPDATE upload_operations SET aborted=true WHERE NOT aborted AND version_result IS NULL;
DROP TRIGGER abort_pending_upload ON upload_operations;
DROP FUNCTION cleanup_pending_upload();
ALTER TABLE upload_operations DROP COLUMN object_id, DROP COLUMN version_id;

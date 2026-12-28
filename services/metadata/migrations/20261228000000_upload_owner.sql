-- +goose Up
-- Existing rows store the owner in the protobuf begin_request. Reserve the nil
-- UUID for these rows until Metadata decodes them on first access.
ALTER TABLE upload_operations
    ADD COLUMN owner_id uuid NOT NULL DEFAULT '00000000-0000-0000-0000-000000000000',
    DROP CONSTRAINT upload_operations_pkey;
ALTER TABLE upload_operations
    ALTER COLUMN owner_id DROP DEFAULT,
    ADD PRIMARY KEY (operation_id, owner_id);

-- +goose Down
-- Fail atomically rather than discard results if two owners reused an ID.
ALTER TABLE upload_operations DROP CONSTRAINT upload_operations_pkey;
ALTER TABLE upload_operations ADD PRIMARY KEY (operation_id);
ALTER TABLE upload_operations DROP COLUMN owner_id;

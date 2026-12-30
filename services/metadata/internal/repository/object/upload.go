package object

import (
	"context"
	"errors"

	"github.com/alesplll/grask/shared/pkg/go-kit/client/db"
	pb "github.com/alesplll/grask/shared/pkg/go/metadata/v1"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v4"
	"google.golang.org/protobuf/proto"
)

type UploadJournal struct{ DB db.DB }

type UploadOperation struct {
	ObjectID, VersionID string
	CreatedAt           int64
	ReservedBytes       int64 // -1 until the first quota reservation
	BlobID              string
	BeginRequest        []byte
	CommitRequest       []byte
	VersionResult       []byte
	Aborted             bool
}

// UploadKey is scoped to PUT by the dedicated upload_operations table.
type UploadKey struct {
	OperationID string
	OwnerID     string
}

// ScopeLegacy runs in the caller's transaction before looking up or inserting
// an operation. Never infer the original owner from the caller or current bucket.
func (j UploadJournal) ScopeLegacy(ctx context.Context, id string) error {
	var raw []byte
	err := j.DB.QueryRowContext(ctx, db.Query{Name: "upload_journal:LockLegacy", QueryRaw: `
 SELECT begin_request FROM upload_operations
 WHERE operation_id=$1 AND owner_id=$2 FOR UPDATE`}, id, uuid.Nil.String()).Scan(&raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	var original pb.UploadObject
	if err := proto.Unmarshal(raw, &original); err != nil {
		return err
	}
	owner, err := uuid.Parse(original.GetOwnerId())
	if err != nil || owner == uuid.Nil {
		return errors.New("invalid owner in legacy upload")
	}
	_, err = j.DB.ExecContext(ctx, db.Query{Name: "upload_journal:ScopeLegacy", QueryRaw: `
 UPDATE upload_operations SET owner_id=$3 WHERE operation_id=$1 AND owner_id=$2`}, id, uuid.Nil.String(), owner.String())
	return err
}

func (j UploadJournal) Begin(ctx context.Context, key UploadKey, blobID string, request []byte) error {
	_, err := j.DB.ExecContext(ctx, db.Query{Name: "upload_journal:Begin", QueryRaw: `
INSERT INTO upload_operations (operation_id, owner_id, blob_id, begin_request)
VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING`}, key.OperationID, key.OwnerID, blobID, request)
	return err
}

func (j UploadJournal) Lock(ctx context.Context, key UploadKey) (UploadOperation, error) {
	var operation UploadOperation
	err := j.DB.QueryRowContext(ctx, db.Query{Name: "upload_journal:Lock", QueryRaw: `
SELECT coalesce(u.object_id::text,''), coalesce(u.version_id::text,''),
 coalesce((SELECT floor(extract(epoch from created_at)*1000)::bigint FROM versions WHERE id=u.version_id),0),
 coalesce(reserved_bytes,-1),blob_id::text, begin_request, commit_request, version_result, aborted
FROM upload_operations u WHERE operation_id = $1 AND owner_id = $2 FOR UPDATE`}, key.OperationID, key.OwnerID).Scan(
		&operation.ObjectID, &operation.VersionID, &operation.CreatedAt, &operation.ReservedBytes, &operation.BlobID, &operation.BeginRequest, &operation.CommitRequest, &operation.VersionResult, &operation.Aborted,
	)
	return operation, err
}

func (j UploadJournal) Commit(ctx context.Context, key UploadKey, request, result []byte) error {
	_, err := j.DB.ExecContext(ctx, db.Query{Name: "upload_journal:Commit", QueryRaw: `
UPDATE upload_operations SET commit_request = $3, version_result = $4
WHERE operation_id = $1 AND owner_id = $2`}, key.OperationID, key.OwnerID, request, result)
	return err
}

func (j UploadJournal) Abort(ctx context.Context, key UploadKey) error {
	_, err := j.DB.ExecContext(ctx, db.Query{Name: "upload_journal:Abort", QueryRaw: `
UPDATE upload_operations SET aborted = true WHERE operation_id = $1 AND owner_id = $2`}, key.OperationID, key.OwnerID)
	return err
}

// ExpirePending fences abandoned uploads under the same row lock as CommitUpload.
// The terminal state and blob cleanup command must survive a crash together.
func (j UploadJournal) ExpirePending(ctx context.Context) error {
	_, err := j.expireBatch(ctx)
	return err
}

// Recover drains stale reservations before the first gRPC call. Unexpired
// uploads may still have a live Gateway and must remain charged.
func (j UploadJournal) Recover(ctx context.Context) error {
	for {
		n, err := j.expireBatch(ctx)
		if err != nil || n < 100 {
			return err
		}
	}
}

func (j UploadJournal) expireBatch(ctx context.Context) (int64, error) {
	tag, err := j.DB.ExecContext(ctx, db.Query{Name: "upload_journal:ExpirePending", QueryRaw: `
 WITH stale AS (
   SELECT blob_id FROM upload_operations
   WHERE NOT aborted AND version_result IS NULL
     AND created_at < now() - interval '24 hours'
   ORDER BY created_at LIMIT 100 FOR UPDATE SKIP LOCKED
 )
 UPDATE upload_operations u SET aborted=true FROM stale WHERE u.blob_id=stale.blob_id`})
	return tag.RowsAffected(), err
}

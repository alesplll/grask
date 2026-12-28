package object

import (
	"context"
	"errors"

	domainerrors "github.com/alesplll/grask/services/metadata/internal/errors/domain_errors"
	"github.com/alesplll/grask/services/metadata/internal/model"
	"github.com/alesplll/grask/shared/pkg/go-kit/client/db"
	pb "github.com/alesplll/grask/shared/pkg/go/metadata/v1"
	"github.com/jackc/pgx/v4"
)

// Reserve runs under the journal lock. Lock the bucket and generation before
// allocating the next number, including when a legacy writer races this PUT.
func (j UploadJournal) Reserve(ctx context.Context, key UploadKey, obj *pb.UploadObject) (*pb.UploadVersion, error) {
	access := AccessRepository(j)
	if err := access.Lock(ctx, obj.BucketName, obj.Key, model.Access{BucketID: obj.BucketId, OwnerID: key.OwnerID, ObjectID: obj.ExpectedObjectId}); err != nil {
		return nil, err
	}
	id := obj.ExpectedObjectId
	if id == "" {
		err := j.DB.QueryRowContext(ctx, db.Query{Name: "upload:CreateKey", QueryRaw: `INSERT INTO objects(bucket_id,key) VALUES ($1,$2) RETURNING id`}, obj.BucketId, obj.Key).Scan(&id)
		if err != nil {
			return nil, err
		}
	}
	v := &pb.UploadVersion{ObjectId: id}
	err := j.DB.QueryRowContext(ctx, db.Query{Name: "upload:Reserve", QueryRaw: `
 WITH candidate AS (
    SELECT id FROM objects WHERE id=$1 AND pending_version_id IS NULL AND status='active'
 ), claimed AS (
    INSERT INTO registered_blobs(blob_id) SELECT $2::uuid FROM candidate
    ON CONFLICT DO NOTHING RETURNING blob_id
 ), reserved AS (
    INSERT INTO versions(object_id,blob_id,version_number)
    SELECT $1,blob_id,(SELECT coalesce(max(version_number),0)+1 FROM versions WHERE object_id=$1)
    FROM claimed RETURNING id,created_at
 ), linked AS (
    UPDATE objects SET pending_version_id=r.id FROM reserved r WHERE objects.id=$1 RETURNING r.id
 )
 UPDATE upload_operations SET object_id=$1,version_id=r.id FROM reserved r
 WHERE operation_id=$3 AND owner_id=$4
 RETURNING r.id,floor(extract(epoch from r.created_at)*1000)::bigint`}, id, obj.BlobId, key.OperationID, key.OwnerID).Scan(&v.VersionId, &v.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, domainerrors.ErrObjectBusy
	}
	return v, err
}

// Finalize accepts only the version named by the locked intent and still
// pending on this generation. The caller saves the result in the same tx.
func (j UploadJournal) Finalize(ctx context.Context, op UploadOperation, obj *pb.UploadObject) (*pb.UploadVersion, error) {
	v := &pb.UploadVersion{ObjectId: op.ObjectID, VersionId: op.VersionID}
	err := j.DB.QueryRowContext(ctx, db.Query{Name: "upload:Finalize", QueryRaw: `
 WITH target AS (
    SELECT o.id FROM objects o JOIN buckets b ON b.id=o.bucket_id
    WHERE o.id=$1 AND o.pending_version_id=$2 AND o.status='active'
      AND b.id=$3 AND b.owner_id=$4 AND b.name=$5 AND o.key=$6 FOR UPDATE OF o
 ), published AS (
    UPDATE versions v SET state='committed',committed_at=clock_timestamp(),
       size_bytes=$7,etag=$8,content_type=$9
    FROM target t WHERE v.id=$2 AND v.object_id=t.id AND v.blob_id=$10 AND v.state='pending'
    RETURNING v.id,v.created_at,v.object_id
 )
 UPDATE objects o SET current_version_id=p.id,pending_version_id=NULL FROM published p
 WHERE o.id=p.object_id AND o.pending_version_id=p.id
 RETURNING floor(extract(epoch from p.created_at)*1000)::bigint`}, op.ObjectID, op.VersionID, obj.BucketId, obj.OwnerId, obj.BucketName, obj.Key, obj.SizeBytes, obj.Etag, obj.ContentType, obj.BlobId).Scan(&v.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, domainerrors.ErrGenerationChanged
	}
	return v, err
}

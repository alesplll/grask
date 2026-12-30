package object

import (
	"context"

	"github.com/alesplll/grask/shared/pkg/go-kit/client/db"
	quota "github.com/alesplll/grask/shared/pkg/go/quota/v1"
)

// LockOwner serializes competing growth across all buckets of one owner.
// Use a separate statement for the subsequent READ COMMITTED snapshot.
func (j UploadJournal) LockOwner(ctx context.Context, owner string) error {
	_, err := j.DB.ExecContext(ctx, db.Query{Name: "quota:LockOwner", QueryRaw: `SELECT pg_advisory_xact_lock(hashtextextended($1,80))`}, owner)
	return err
}

func (j UploadJournal) Usage(ctx context.Context, id string, bucket bool) (*quota.ResourceUsage, error) {
	sql := `SELECT coalesce(sum(bytes),0)::bigint,count(*),
 (SELECT count(*) FROM buckets WHERE owner_id=$1) FROM quota_charges WHERE owner_id=$1`
	if bucket {
		sql = `SELECT coalesce(sum(bytes),0)::bigint,count(*),0 FROM quota_charges WHERE bucket_id=$1`
	}
	result := &quota.ResourceUsage{}
	err := j.DB.QueryRowContext(ctx, db.Query{Name: "quota:Usage", QueryRaw: sql}, id).Scan(&result.Bytes, &result.Objects, &result.Buckets)
	return result, err
}

func (j UploadJournal) ReserveBytes(ctx context.Context, key UploadKey, bytes int64) error {
	_, err := j.DB.ExecContext(ctx, db.Query{Name: "quota:Reserve", QueryRaw: `
 UPDATE upload_operations SET reserved_bytes=$3 WHERE owner_id=$1 AND operation_id=$2`}, key.OwnerID, key.OperationID, bytes)
	return err
}

func (j UploadJournal) BucketCount(ctx context.Context, owner string) (int64, error) {
	var count int64
	err := j.DB.QueryRowContext(ctx, db.Query{Name: "quota:BucketCount", QueryRaw: "SELECT count(*) FROM buckets WHERE owner_id=$1"}, owner).Scan(&count)
	return count, err
}

package metadata

import (
	"context"
	"strings"

	domainerrors "github.com/alesplll/grask/services/metadata/internal/errors/domain_errors"
	"github.com/alesplll/grask/services/metadata/internal/repository"
	objectrepo "github.com/alesplll/grask/services/metadata/internal/repository/object"
	"github.com/alesplll/grask/shared/pkg/go-kit/client/db"
	"github.com/alesplll/grask/shared/pkg/go-kit/sys"
	"github.com/alesplll/grask/shared/pkg/go-kit/sys/codes"
	"github.com/alesplll/grask/shared/pkg/go-kit/sys/validate"
	pb "github.com/alesplll/grask/shared/pkg/go/metadata/v1"
	quota "github.com/alesplll/grask/shared/pkg/go/quota/v1"
	"google.golang.org/protobuf/proto"
)

var errReservation = sys.NewCommonError("upload has no matching quota reservation", codes.FailedPrecondition)

type ledger struct {
	quota.UnimplementedQuotaLedgerServer
	uploads uploadHandler
	buckets repository.BucketRepository
}

func NewLedger(database db.DB, tx db.TxManager, buckets repository.BucketRepository) quota.QuotaLedgerServer {
	return &ledger{uploads: uploadHandler{journal: objectrepo.UploadJournal{DB: database}, tx: tx}, buckets: buckets}
}

func (l *ledger) ReadUsage(ctx context.Context, r *quota.GetUsageRequest) (*quota.GetUsageResponse, error) {
	kind, id, _ := strings.Cut(r.GetSubjectId(), ":")
	if (kind != "user" && kind != "bucket") || !uploadUUID(id) {
		return nil, validate.NewValidationErrors("invalid quota subject")
	}
	usage, err := l.uploads.journal.Usage(ctx, id, kind == "bucket")
	if err != nil {
		return nil, err
	}
	return &quota.GetUsageResponse{Usage: usage}, nil
}

func (l *ledger) CreateLimitedBucket(ctx context.Context, r *quota.CreateLimitedBucketRequest) (*quota.CreateBucketResponse, error) {
	b := r.GetBucket()
	if !uploadUUID(b.GetOwnerId()) || b.GetName() == "" || r.BucketsLimit < -1 {
		return nil, validate.NewValidationErrors("invalid bucket or limit")
	}
	out := &quota.CreateBucketResponse{}
	j := l.uploads.journal
	err := l.uploads.tx.ReadCommitted(ctx, func(ctx context.Context) error {
		if err := j.LockOwner(ctx, b.OwnerId); err != nil {
			return err
		}
		n, err := j.BucketCount(ctx, b.OwnerId)
		if err != nil {
			return err
		}
		if r.BucketsLimit >= 0 && n >= r.BucketsLimit {
			exists, _, _, err := l.buckets.Head(ctx, b.Name)
			if err != nil {
				return err
			}
			if exists {
				return domainerrors.ErrBucketAlreadyExists
			}
			out.Denied = true
			return nil
		}
		bucket, err := l.buckets.Create(ctx, b.Name, b.OwnerId, false)
		if err != nil {
			return err
		}
		out.BucketId = bucket.ID
		return nil
	})
	return out, err
}

// Reserve operates on the same row lock as commit, abort and expiration.
// A retry, including an older chunk, cannot add a second charge.
func (l *ledger) Reserve(ctx context.Context, r *quota.ReserveRequest) (*quota.CheckQuotaResponse, error) {
	u := r.GetUpload()
	if !uploadUUID(u.GetOwnerId()) || !uploadUUID(u.GetBucketId()) || !uploadUUID(u.GetOperationId()) || !uploadUUID(u.GetVersionId()) || u.Bytes < 0 || r.OwnerLimits == nil || r.BucketLimits == nil {
		return nil, validate.NewValidationErrors("invalid reservation")
	}
	key := objectrepo.UploadKey{OwnerID: u.OwnerId, OperationID: u.OperationId}
	out := &quota.CheckQuotaResponse{}
	j := l.uploads.journal
	err := l.uploads.withLockedUpload(ctx, key, func(ctx context.Context, op objectrepo.UploadOperation) error {
		var start pb.UploadObject
		if err := proto.Unmarshal(op.BeginRequest, &start); err != nil {
			return err
		}
		if op.VersionID != u.VersionId || start.BucketId != u.BucketId || start.OwnerId != u.OwnerId || (start.SizeBytes >= 0 && start.SizeBytes != u.Bytes) {
			return errUploadConflict
		}
		if op.Aborted {
			return errReservation
		}
		if op.ReservedBytes >= u.Bytes {
			out.Allowed = true
			return nil
		}
		if op.VersionResult != nil {
			return errReservation
		}
		if err := j.LockOwner(ctx, key.OwnerID); err != nil {
			return err
		}
		extra := u.Bytes - max(op.ReservedBytes, 0)
		for _, scope := range []struct {
			id     string
			bucket bool
			limits *quota.GetQuotaResponse
		}{
			{u.OwnerId, false, r.OwnerLimits}, {u.BucketId, true, r.BucketLimits},
		} {
			used, err := j.Usage(ctx, scope.id, scope.bucket)
			if err != nil {
				return err
			}
			limit := scope.limits
			if limit.BytesLimit < -1 || limit.ObjectsLimit < -1 {
				return validate.NewValidationErrors("invalid quota limit")
			}
			if limit.BytesLimit >= 0 && extra > limit.BytesLimit-used.Bytes {
				out.Code = quota.DenyCode_DENY_CODE_USER_STORAGE_EXCEEDED
				if scope.bucket {
					out.Code = quota.DenyCode_DENY_CODE_BUCKET_STORAGE_EXCEEDED
				}
				out.Reason = "byte limit reached"
				return nil
			}
			if op.ReservedBytes < 0 && limit.ObjectsLimit >= 0 && used.Objects >= limit.ObjectsLimit {
				out.Code = quota.DenyCode_DENY_CODE_USER_OBJECT_LIMIT_REACHED
				out.Reason = "object limit reached"
				return nil
			}
		}
		out.Allowed = true
		return j.ReserveBytes(ctx, key, u.Bytes)
	})
	return out, err
}

package metadata

import (
	"context"
	"errors"

	objectrepo "github.com/alesplll/grask/services/metadata/internal/repository/object"
	"github.com/alesplll/grask/shared/pkg/go-kit/client/db"
	"github.com/alesplll/grask/shared/pkg/go-kit/sys"
	"github.com/alesplll/grask/shared/pkg/go-kit/sys/codes"
	"github.com/alesplll/grask/shared/pkg/go-kit/sys/validate"
	pb "github.com/alesplll/grask/shared/pkg/go/metadata/v1"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v4"
	"google.golang.org/protobuf/proto"
)

var (
	errUploadConflict = sys.NewCommonError("upload operation identity conflict", codes.AlreadyExists)
	errUploadMissing  = sys.NewCommonError("upload operation not found", codes.NotFound)
)

type uploadHandler struct {
	pb.UnimplementedUploadServiceServer
	journal objectrepo.UploadJournal
	tx      db.TxManager
}

func NewUploadHandler(database db.DB, tx db.TxManager) pb.UploadServiceServer {
	return &uploadHandler{journal: objectrepo.UploadJournal{DB: database}, tx: tx}
}

func (h *uploadHandler) BeginUpload(ctx context.Context, req *pb.BeginUploadRequest) (*pb.UploadResult, error) {
	id, object := req.GetOperationId(), req.GetObject()
	if err := validateUpload(id, object); err != nil {
		return nil, err
	}
	if object.GetSizeBytes() < -1 || object.GetEtag() != "" {
		return nil, validate.NewValidationErrors("begin upload requires a valid expected size and an empty etag")
	}
	request, err := proto.Marshal(object)
	if err != nil {
		return nil, err
	}
	key := objectrepo.UploadKey{OperationID: id, OwnerID: object.GetOwnerId()}
	var result *pb.UploadResult
	err = h.tx.ReadCommitted(ctx, func(ctx context.Context) error {
		if err := h.journal.ScopeLegacy(ctx, id); err != nil {
			return err
		}
		if err := h.journal.Begin(ctx, key, object.GetBlobId(), request); err != nil {
			return err
		}
		op, err := h.journal.Lock(ctx, key)
		if errors.Is(err, pgx.ErrNoRows) {
			return errUploadConflict
		}
		if err != nil {
			return err
		}
		if err := checkUploadRequest(op.BeginRequest, object); err != nil {
			return err
		}
		if op.VersionID == "" && !op.Aborted && op.VersionResult == nil {
			version, err := h.journal.Reserve(ctx, key, object)
			if err != nil {
				return err
			}
			result = &pb.UploadResult{Version: version}
			return nil
		}
		result, err = uploadResult(op)
		return err
	})
	return result, err
}

func (h *uploadHandler) CommitUpload(ctx context.Context, req *pb.CommitUploadRequest) (*pb.UploadResult, error) {
	id, object := req.GetOperationId(), req.GetObject()
	if err := validateUpload(id, object); err != nil {
		return nil, err
	}
	if object.GetSizeBytes() < 0 || object.GetEtag() == "" {
		return nil, validate.NewValidationErrors("commit upload requires the actual size and etag")
	}
	key := objectrepo.UploadKey{OperationID: id, OwnerID: object.GetOwnerId()}
	var result *pb.UploadResult
	err := h.withLockedUpload(ctx, key, func(ctx context.Context, op objectrepo.UploadOperation) error {
		if err := matchVersion(op, req.GetVersionId()); err != nil {
			return err
		}
		if op.CommitRequest != nil {
			if err := checkUploadRequest(op.CommitRequest, object); err != nil {
				return err
			}
			var err error
			result, err = uploadResult(op)
			return err
		}

		var begun pb.UploadObject
		if err := proto.Unmarshal(op.BeginRequest, &begun); err != nil {
			return err
		}
		if begun.GetSizeBytes() != -1 && begun.GetSizeBytes() != object.GetSizeBytes() {
			return errUploadConflict
		}
		begun.SizeBytes, begun.Etag = object.GetSizeBytes(), object.GetEtag()
		if !proto.Equal(&begun, object) {
			return errUploadConflict
		}
		if op.Aborted {
			result = &pb.UploadResult{Aborted: true}
			return nil
		}

		if op.ReservedBytes != object.SizeBytes {
			return errReservation
		}
		version, err := h.journal.Finalize(ctx, op, object)
		if err != nil {
			return err
		}
		request, err := proto.Marshal(object)
		if err != nil {
			return err
		}
		versionBytes, err := proto.Marshal(version)
		if err != nil {
			return err
		}
		if err := h.journal.Commit(ctx, key, request, versionBytes); err != nil {
			return err
		}
		result = &pb.UploadResult{Committed: true, Version: version}
		return nil
	})
	return result, err
}

func (h *uploadHandler) AbortUpload(ctx context.Context, req *pb.AbortUploadRequest) (*pb.UploadResult, error) {
	id := req.GetOperationId()
	key := objectrepo.UploadKey{OperationID: id, OwnerID: req.GetOwnerId()}
	if !uploadUUID(id) || !uploadUUID(key.OwnerID) {
		return nil, validate.NewValidationErrors("invalid upload operation or owner id")
	}
	var result *pb.UploadResult
	err := h.withLockedUpload(ctx, key, func(ctx context.Context, op objectrepo.UploadOperation) error {
		if err := matchVersion(op, req.GetVersionId()); err != nil {
			return err
		}
		if op.Aborted || op.VersionResult != nil {
			var err error
			result, err = uploadResult(op)
			return err
		}
		if err := h.journal.Abort(ctx, key); err != nil {
			return err
		}
		result = &pb.UploadResult{Aborted: true}
		return nil
	})
	return result, err
}

func (h *uploadHandler) withLockedUpload(ctx context.Context, key objectrepo.UploadKey, fn func(context.Context, objectrepo.UploadOperation) error) error {
	return h.tx.ReadCommitted(ctx, func(ctx context.Context) error {
		if err := h.journal.ScopeLegacy(ctx, key.OperationID); err != nil {
			return err
		}
		op, err := h.journal.Lock(ctx, key)
		if errors.Is(err, pgx.ErrNoRows) {
			return errUploadMissing
		}
		if err != nil {
			return err
		}
		return fn(ctx, op)
	})
}

func validateUpload(id string, object *pb.UploadObject) error {
	for _, value := range []string{id, object.GetBlobId(), object.GetBucketId(), object.GetOwnerId()} {
		if !uploadUUID(value) {
			return validate.NewValidationErrors("invalid upload operation or object scope id")
		}
	}
	if object.GetBucketName() == "" || object.GetKey() == "" ||
		(object.GetExpectedObjectId() != "" && !uploadUUID(object.GetExpectedObjectId())) {
		return validate.NewValidationErrors("invalid upload object scope")
	}
	return nil
}

func uploadUUID(value string) bool {
	id, err := uuid.Parse(value)
	return err == nil && value == id.String() && id != uuid.Nil
}

func checkUploadRequest(stored []byte, request *pb.UploadObject) error {
	var expected pb.UploadObject
	if err := proto.Unmarshal(stored, &expected); err != nil {
		return err
	}
	if !proto.Equal(&expected, request) {
		return errUploadConflict
	}
	return nil
}

func uploadResult(op objectrepo.UploadOperation) (*pb.UploadResult, error) {
	if !op.Aborted && op.VersionResult == nil {
		return &pb.UploadResult{Version: &pb.UploadVersion{ObjectId: op.ObjectID, VersionId: op.VersionID, CreatedAt: op.CreatedAt}}, nil
	}
	if op.VersionResult == nil {
		return &pb.UploadResult{Aborted: op.Aborted}, nil
	}
	version := &pb.UploadVersion{}
	if err := proto.Unmarshal(op.VersionResult, version); err != nil {
		return nil, err
	}
	if version.GetObjectId() == "" || version.GetVersionId() == "" {
		return nil, errors.New("journal contains an incomplete upload result")
	}
	return &pb.UploadResult{Committed: true, Version: version}, nil
}

// Pre-migration terminal entries had no explicit reservation. They cannot mutate the catalog.
func matchVersion(op objectrepo.UploadOperation, id string) error {
	if op.VersionID == "" && id == "" {
		return nil
	}
	if !uploadUUID(id) {
		return validate.NewValidationErrors("invalid upload version id")
	}
	if op.VersionID == "" && op.VersionResult != nil {
		result, err := uploadResult(op)
		if err != nil {
			return err
		}
		if result.Version.VersionId == id {
			return nil
		}
	}
	if op.VersionID != id {
		return errUploadConflict
	}
	return nil
}

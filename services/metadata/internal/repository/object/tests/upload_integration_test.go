//go:build integration

package tests

import (
	domainerrors "github.com/alesplll/grask/services/metadata/internal/errors/domain_errors"
	metadatahandler "github.com/alesplll/grask/services/metadata/internal/handler/metadata"
	objectrepo "github.com/alesplll/grask/services/metadata/internal/repository/object"
	"github.com/alesplll/grask/shared/pkg/go-kit/client/db/transaction"
	pb "github.com/alesplll/grask/shared/pkg/go/metadata/v1"
	"google.golang.org/protobuf/proto"
)

func (s *ObjectRepositorySuite) uploadHandler() pb.UploadServiceServer {
	tx := transaction.NewTransactionManager(s.client.DB())
	return metadatahandler.NewUploadHandler(s.client.DB(), tx)
}

func (s *ObjectRepositorySuite) uploadRequests(size int64) (*pb.BeginUploadRequest, *pb.CommitUploadRequest, *pb.AbortUploadRequest) {
	s.mustRecreateBucket(s.bucketID(), s.bucketName(), s.ownerID())
	operationID := s.FixtureUUID(s.T().Name(), "operation")
	begin := &pb.BeginUploadRequest{OperationId: operationID, Object: &pb.UploadObject{
		BucketName: s.bucketName(), BucketId: s.bucketID(), OwnerId: s.ownerID(), Key: "key",
		BlobId: s.blobID("upload"), SizeBytes: size, ContentType: "text/plain",
	}}
	object := proto.Clone(begin.GetObject()).(*pb.UploadObject)
	object.SizeBytes = 10
	object.Etag = "etag"
	return begin, &pb.CommitUploadRequest{OperationId: operationID, Object: object}, &pb.AbortUploadRequest{OperationId: operationID, OwnerId: s.ownerID()}
}

func (s *ObjectRepositorySuite) TestUploadCommitResponseCanBeRecovered() {
	ctx := s.Context()
	begin, commit, abort := s.uploadRequests(-1)
	upload := s.uploadHandler()
	pending, err := upload.BeginUpload(ctx, begin)
	s.Require().NoError(err)
	commit.VersionId, abort.VersionId = pending.Version.VersionId, pending.Version.VersionId
	s.reserveUpload(commit)
	s.False(pending.GetCommitted())
	s.False(pending.GetAborted())
	s.Equal(int64(1), s.MustCountWhere("versions", "state='pending'"))

	first, err := upload.CommitUpload(ctx, commit)
	s.Require().NoError(err)
	s.Require().True(first.GetCommitted())
	s.Require().NotEmpty(first.GetVersion().GetVersionId())
	s.NotZero(first.GetVersion().GetCreatedAt())

	// A fresh handler recovers the original outcome from PostgreSQL.
	upload = s.uploadHandler()
	retry, err := upload.CommitUpload(ctx, commit)
	s.Require().NoError(err)
	s.True(proto.Equal(first, retry))
	retry, err = upload.BeginUpload(ctx, begin)
	s.Require().NoError(err)
	s.True(proto.Equal(first, retry))

	conflict := proto.Clone(commit).(*pb.CommitUploadRequest)
	conflict.Object.Etag = "different"
	_, err = upload.CommitUpload(ctx, conflict)
	s.Require().ErrorContains(err, "identity conflict")

	retry, err = upload.AbortUpload(ctx, abort)
	s.Require().NoError(err)
	s.True(proto.Equal(first, retry))
	s.Equal(int64(1), s.MustCountWhere("versions", "blob_id=$1", begin.Object.BlobId))
	s.Equal(int64(0), s.MustCountWhere("object_delete_outbox", "blob_id=$1", begin.Object.BlobId))
}

func (s *ObjectRepositorySuite) TestUploadAbortSchedulesOneCleanup() {
	ctx := s.Context()
	begin, commit, abort := s.uploadRequests(10)
	upload := s.uploadHandler()
	pending, err := upload.BeginUpload(ctx, begin)
	s.Require().NoError(err)
	commit.VersionId, abort.VersionId = pending.Version.VersionId, pending.Version.VersionId
	s.reserveUpload(commit)

	different := proto.Clone(begin).(*pb.BeginUploadRequest)
	different.Object.Key = "other"
	_, err = upload.BeginUpload(ctx, different)
	s.Require().ErrorContains(err, "identity conflict")

	different.OperationId = s.FixtureUUID(s.T().Name(), "other operation")
	_, err = upload.BeginUpload(ctx, different)
	s.Require().ErrorContains(err, "identity conflict")

	badSize := proto.Clone(commit).(*pb.CommitUploadRequest)
	badSize.Object.SizeBytes++
	_, err = upload.CommitUpload(ctx, badSize)
	s.Require().ErrorContains(err, "identity conflict")

	for i := 0; i < 2; i++ {
		result, err := upload.AbortUpload(ctx, abort)
		s.Require().NoError(err)
		s.True(result.GetAborted())
		s.False(result.GetCommitted())
	}
	result, err := upload.CommitUpload(ctx, commit)
	s.Require().NoError(err)
	s.True(result.GetAborted())
	s.Equal(int64(0), s.MustCount("versions"))
	s.Equal(int64(1), s.MustCountWhere("object_delete_outbox", "blob_id=$1 AND NOT retire_object", begin.Object.BlobId))
}

func (s *ObjectRepositorySuite) TestUploadGenerationChangeLeavesAbortableOperation() {
	ctx := s.Context()
	begin, commit, abort := s.uploadRequests(10)
	upload := s.uploadHandler()
	pending, err := upload.BeginUpload(ctx, begin)
	s.Require().NoError(err)
	commit.VersionId, abort.VersionId = pending.Version.VersionId, pending.Version.VersionId
	s.reserveUpload(commit)

	s.mustRecreateObject(s.objectID("replacement"), s.bucketID(), "key", nil, "active")
	_, err = upload.CommitUpload(ctx, commit)
	s.Require().ErrorIs(err, domainerrors.ErrGenerationChanged)
	s.Equal(int64(0), s.MustCount("versions"))
	s.Equal(int64(0), s.MustCountWhere("object_delete_outbox", "blob_id=$1", begin.Object.BlobId))

	result, err := upload.AbortUpload(ctx, abort)
	s.Require().NoError(err)
	s.True(result.GetAborted())
	s.Equal(int64(1), s.MustCountWhere("object_delete_outbox", "blob_id=$1 AND NOT retire_object", begin.Object.BlobId))
}

func (s *ObjectRepositorySuite) TestUploadCommitAndAbortSerialize() {
	ctx := s.Context()
	begin, commit, abort := s.uploadRequests(10)
	upload := s.uploadHandler()
	pending, err := upload.BeginUpload(ctx, begin)
	s.Require().NoError(err)
	commit.VersionId, abort.VersionId = pending.Version.VersionId, pending.Version.VersionId
	s.reserveUpload(commit)

	type outcome struct {
		result *pb.UploadResult
		err    error
	}
	committed, aborted := make(chan outcome, 1), make(chan outcome, 1)
	go func() {
		result, err := upload.CommitUpload(ctx, commit)
		committed <- outcome{result, err}
	}()
	go func() {
		result, err := upload.AbortUpload(ctx, abort)
		aborted <- outcome{result, err}
	}()

	publication, cleanup := <-committed, <-aborted
	s.Require().NoError(publication.err)
	s.Require().NoError(cleanup.err)
	s.True(proto.Equal(publication.result, cleanup.result))
	if publication.result.GetCommitted() {
		s.Equal(int64(1), s.MustCountWhere("versions", "blob_id=$1", begin.Object.BlobId))
		s.Equal(int64(0), s.MustCountWhere("object_delete_outbox", "blob_id=$1", begin.Object.BlobId))
	} else {
		s.True(publication.result.GetAborted())
		s.Equal(int64(0), s.MustCountWhere("versions", "blob_id=$1", begin.Object.BlobId))
		s.Equal(int64(1), s.MustCountWhere("object_delete_outbox", "blob_id=$1", begin.Object.BlobId))
	}
}

func (s *ObjectRepositorySuite) TestUploadExpirationFencesDelayedCommit() {
	ctx := s.Context()
	begin, commit, abort := s.uploadRequests(10)
	upload := s.uploadHandler()
	pending, err := upload.BeginUpload(ctx, begin)
	s.Require().NoError(err)
	commit.VersionId, abort.VersionId = pending.Version.VersionId, pending.Version.VersionId
	s.reserveUpload(commit)
	journal := objectrepo.UploadJournal{DB: s.client.DB()}
	s.Require().NoError(journal.ExpirePending(ctx))
	s.Zero(s.MustCount("object_delete_outbox"))
	s.MustExec("UPDATE upload_operations SET created_at=now()-interval '25 hours'")
	s.Require().NoError(journal.ExpirePending(ctx))
	s.Require().NoError(journal.ExpirePending(ctx))
	result, err := upload.CommitUpload(ctx, commit)
	s.Require().NoError(err)
	s.True(result.GetAborted())
	s.Zero(s.MustCount("versions"))
	s.Equal(int64(1), s.MustCountWhere("object_delete_outbox", "blob_id=$1 AND NOT retire_object", begin.Object.BlobId))
}

func (s *ObjectRepositorySuite) TestUploadOverwriteAbortPreservesCurrentAndFencesStaleCommands() {
	ctx := s.Context()
	begin, commit, abort := s.uploadRequests(10)
	server := s.uploadHandler()
	first, err := server.BeginUpload(ctx, begin)
	s.Require().NoError(err)
	commit.VersionId = first.Version.VersionId
	s.reserveUpload(commit)
	published, err := server.CommitUpload(ctx, commit)
	s.Require().NoError(err)
	s.True(proto.Equal(first.Version, published.Version))

	begin.OperationId = s.FixtureUUID(s.T().Name(), "overwrite")
	begin.Object.ExpectedObjectId = first.Version.ObjectId
	begin.Object.BlobId = s.blobID("replacement")
	pending, err := server.BeginUpload(ctx, begin)
	s.Require().NoError(err)
	s.Equal(int64(1), s.MustCountWhere("objects", "current_version_id=$1 AND pending_version_id=$2", first.Version.VersionId, pending.Version.VersionId))
	_, err = s.repo.GetMeta(ctx, s.bucketName(), "key", pending.Version.VersionId)
	s.ErrorIs(err, domainerrors.ErrObjectNotFound)
	_, err = s.repo.Delete(ctx, s.bucketName(), "key", "")
	s.ErrorIs(err, domainerrors.ErrObjectBusy)
	_, _, err = s.repo.InsertVersion(ctx, first.Version.ObjectId, s.blobID("legacy"), 1, "tag", "text/plain")
	s.ErrorIs(err, domainerrors.ErrObjectBusy)
	competitor := proto.Clone(begin).(*pb.BeginUploadRequest)
	competitor.OperationId = s.FixtureUUID(s.T().Name(), "competitor")
	competitor.Object.BlobId = s.blobID("competitor")
	_, err = server.BeginUpload(ctx, competitor)
	s.ErrorIs(err, domainerrors.ErrObjectBusy)
	s.Equal(int64(2), s.MustCount("upload_operations"))

	commit.OperationId, abort.OperationId = begin.OperationId, begin.OperationId
	commit.Object = proto.Clone(begin.Object).(*pb.UploadObject)
	commit.Object.Etag = "replacement"
	for _, wrong := range []string{"", first.Version.VersionId} {
		abort.VersionId, commit.VersionId = wrong, wrong
		_, err = server.AbortUpload(ctx, abort)
		s.Require().Error(err)
		_, err = server.CommitUpload(ctx, commit)
		s.Require().Error(err)
	}
	s.Zero(s.MustCount("object_delete_outbox"))
	abort.VersionId, commit.VersionId = pending.Version.VersionId, pending.Version.VersionId
	_, err = server.AbortUpload(ctx, abort)
	s.Require().NoError(err)
	s.Equal(int64(1), s.MustCountWhere("objects", "current_version_id=$1 AND pending_version_id IS NULL", first.Version.VersionId))
	s.Equal(int64(1), s.MustCountWhere("object_delete_outbox", "object_id=$1 AND version_id=$2 AND blob_id=$3 AND NOT retire_object", first.Version.ObjectId, pending.Version.VersionId, begin.Object.BlobId))
	next, err := server.BeginUpload(ctx, competitor)
	s.Require().NoError(err)
	late, err := server.CommitUpload(ctx, commit)
	s.Require().NoError(err)
	s.True(late.Aborted)
	s.Equal(int64(1), s.MustCountWhere("objects", "current_version_id=$1 AND pending_version_id=$2", first.Version.VersionId, next.Version.VersionId))
}

func (s *ObjectRepositorySuite) TestUploadOutboxFailureRollsBackAbort() {
	ctx := s.Context()
	begin, _, abort := s.uploadRequests(10)
	server := s.uploadHandler()
	pending, err := server.BeginUpload(ctx, begin)
	s.Require().NoError(err)
	abort.VersionId = pending.Version.VersionId
	s.MustExec("ALTER TABLE object_delete_outbox ADD CONSTRAINT reject_cleanup CHECK (false) NOT VALID")
	defer s.MustExec("ALTER TABLE object_delete_outbox DROP CONSTRAINT reject_cleanup")
	_, err = server.AbortUpload(ctx, abort)
	s.Require().ErrorContains(err, "reject_cleanup")
	replay, err := server.BeginUpload(ctx, begin)
	s.Require().NoError(err)
	s.True(proto.Equal(pending, replay))
	s.Equal(int64(1), s.MustCountWhere("objects", "pending_version_id=$1 AND current_version_id IS NULL", abort.VersionId))
}

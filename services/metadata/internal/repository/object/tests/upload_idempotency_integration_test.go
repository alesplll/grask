//go:build integration

package tests

import (
	"sync"

	objectrepo "github.com/alesplll/grask/services/metadata/internal/repository/object"
	pb "github.com/alesplll/grask/shared/pkg/go/metadata/v1"
	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
)

// Release all callers together and join every goroutine before asserting or
// resetting the database. Each handler uses its own transaction per RPC.
func (s *ObjectRepositorySuite) raceUpload(call func(pb.UploadServiceServer) (*pb.UploadResult, error)) *pb.UploadResult {
	s.T().Helper()
	var responses [8]*pb.UploadResult
	var errs [8]error
	start := make(chan struct{})
	var group sync.WaitGroup
	for i := range responses {
		server := s.uploadHandler()
		group.Go(func() {
			<-start
			responses[i], errs[i] = call(server)
		})
	}
	close(start)
	group.Wait()
	for i, err := range errs {
		s.Require().NoError(err)
		s.Require().NotNil(responses[i])
		s.Require().True(proto.Equal(responses[0], responses[i]))
	}
	return responses[0]
}

func (s *ObjectRepositorySuite) TestUploadConcurrentDuplicatesPublishOnce() {
	ctx := s.Context()
	begin, commit, _ := s.uploadRequests(10)
	pending := s.raceUpload(func(server pb.UploadServiceServer) (*pb.UploadResult, error) {
		return server.BeginUpload(ctx, begin)
	})
	s.False(pending.Committed || pending.Aborted)
	s.Equal(int64(1), s.MustCount("upload_operations"))
	s.Equal(int64(1), s.MustCountWhere("versions", "state='pending'"))
	commit.VersionId = pending.Version.VersionId
	s.reserveUpload(commit)
	result := s.raceUpload(func(server pb.UploadServiceServer) (*pb.UploadResult, error) {
		return server.CommitUpload(ctx, commit)
	})
	s.Require().True(result.Committed)
	s.Equal(int64(1), s.MustCount("versions"))
	s.Equal(int64(1), s.MustCountWhere("objects", "id=$1 AND current_version_id=$2", result.Version.ObjectId, result.Version.VersionId))
	s.Zero(s.MustCount("object_delete_outbox"))
}

func (s *ObjectRepositorySuite) TestUploadIdenticalContentIndependentOperations() {
	ctx := s.Context()
	begin, commit, _ := s.uploadRequests(10)
	s.MustExec("UPDATE buckets SET versioning_enabled=true WHERE id=$1", begin.Object.BucketId)
	server := s.uploadHandler()
	pending, err := server.BeginUpload(ctx, begin)
	s.Require().NoError(err)
	commit.VersionId = pending.Version.VersionId
	s.reserveUpload(commit)
	first, err := server.CommitUpload(ctx, commit)
	s.Require().NoError(err)
	next := proto.Clone(begin).(*pb.BeginUploadRequest)
	next.OperationId = uuid.NewString()
	next.Object.ExpectedObjectId = first.Version.ObjectId
	next.Object.BlobId = uuid.NewString()
	secondPending, err := server.BeginUpload(ctx, next)
	s.Require().NoError(err)
	obj := proto.Clone(next.Object).(*pb.UploadObject)
	obj.Etag = commit.Object.Etag
	nextCommit := &pb.CommitUploadRequest{OperationId: next.OperationId, Object: obj, VersionId: secondPending.Version.VersionId}
	s.reserveUpload(nextCommit)
	second, err := server.CommitUpload(ctx, nextCommit)
	s.Require().NoError(err)
	s.Equal(first.Version.ObjectId, second.Version.ObjectId)
	s.NotEqual(first.Version.VersionId, second.Version.VersionId)
	retry, err := s.uploadHandler().CommitUpload(ctx, commit)
	s.Require().NoError(err)
	s.True(proto.Equal(first, retry))
	s.Equal(int64(2), s.MustCountWhere("versions", "object_id=$1 AND etag=$2", first.Version.ObjectId, obj.Etag))
	s.Equal(int64(1), s.MustCountWhere("versions", "id=$1 AND version_number=2", second.Version.VersionId))
	s.Equal(int64(1), s.MustCountWhere("objects", "current_version_id=$1", second.Version.VersionId))
}

func (s *ObjectRepositorySuite) TestUploadOwnerIsolationAndExpiration() {
	ctx := s.Context()
	begin, commit, abort := s.uploadRequests(10)
	server := s.uploadHandler()
	pending, err := server.BeginUpload(ctx, begin)
	s.Require().NoError(err)
	commit.VersionId = pending.Version.VersionId
	s.reserveUpload(commit)
	other := proto.Clone(begin).(*pb.BeginUploadRequest)
	other.Object.OwnerId = uuid.NewString()
	other.Object.BlobId = uuid.NewString()
	other.Object.BucketId = uuid.NewString()
	other.Object.BucketName = "other"
	s.mustRecreateBucket(other.Object.BucketId, other.Object.BucketName, other.Object.OwnerId)
	_, err = server.AbortUpload(ctx, &pb.AbortUploadRequest{OperationId: begin.OperationId})
	s.Require().Error(err)
	otherAbort := &pb.AbortUploadRequest{OperationId: begin.OperationId, OwnerId: other.Object.OwnerId}
	_, err = server.AbortUpload(ctx, otherAbort)
	s.Require().ErrorContains(err, "operation not found")
	otherPending, err := server.BeginUpload(ctx, other)
	s.Require().NoError(err)
	otherAbort.VersionId = otherPending.Version.VersionId
	s.Equal(int64(2), s.MustCount("upload_operations"))
	first, err := server.CommitUpload(ctx, commit)
	s.Require().NoError(err)
	s.Require().True(first.Committed)
	s.MustExec("UPDATE upload_operations SET created_at=now()-interval '25 hours' WHERE owner_id=$1", other.Object.OwnerId)
	journal := objectrepo.UploadJournal{DB: s.client.DB()}
	s.Require().NoError(journal.ExpirePending(ctx))
	outcome, err := server.AbortUpload(ctx, otherAbort)
	s.Require().NoError(err)
	s.True(outcome.Aborted)
	s.Nil(outcome.Version)
	abort.VersionId = commit.VersionId
	original, err := server.AbortUpload(ctx, abort)
	s.Require().NoError(err)
	s.True(proto.Equal(first, original))
	s.Equal(int64(1), s.MustCount("object_delete_outbox"))
	s.Equal(int64(1), s.MustCountWhere("object_delete_outbox", "blob_id=$1", other.Object.BlobId))
}

func (s *ObjectRepositorySuite) TestUploadLegacyOwnerComesFromJournal() {
	ctx := s.Context()
	begin, commit, abort := s.uploadRequests(10)
	server := s.uploadHandler()
	pending, err := server.BeginUpload(ctx, begin)
	s.Require().NoError(err)
	commit.VersionId = pending.Version.VersionId
	s.reserveUpload(commit)
	result, err := server.CommitUpload(ctx, commit)
	s.Require().NoError(err)
	// Simulate a pre-migration entry after the original bucket has gone.
	s.MustExec("UPDATE upload_operations SET owner_id=$1,object_id=NULL,version_id=NULL", uuid.Nil.String())
	s.MustExec("DELETE FROM buckets WHERE id=$1", begin.Object.BucketId)
	_, err = server.AbortUpload(ctx, &pb.AbortUploadRequest{OperationId: begin.OperationId, OwnerId: uuid.NewString()})
	s.Require().ErrorContains(err, "operation not found")
	recovered, err := server.AbortUpload(ctx, abort)
	s.Require().NoError(err)
	s.True(proto.Equal(result, recovered))
	s.Equal(int64(1), s.MustCountWhere("upload_operations", "owner_id=$1", abort.OwnerId))
}

func (s *ObjectRepositorySuite) TestUploadCommitRejectsChangedFingerprint() {
	ctx := s.Context()
	begin, commit, _ := s.uploadRequests(-1)
	server := s.uploadHandler()
	pending, err := server.BeginUpload(ctx, begin)
	s.Require().NoError(err)
	commit.VersionId = pending.Version.VersionId
	s.reserveUpload(commit)
	result, err := server.CommitUpload(ctx, commit)
	s.Require().NoError(err)
	for name, change := range map[string]func(*pb.UploadObject){
		"bucket":     func(o *pb.UploadObject) { o.BucketId = uuid.NewString() },
		"name":       func(o *pb.UploadObject) { o.BucketName = "changed" },
		"key":        func(o *pb.UploadObject) { o.Key = "changed" },
		"blob":       func(o *pb.UploadObject) { o.BlobId = uuid.NewString() },
		"size":       func(o *pb.UploadObject) { o.SizeBytes++ },
		"type":       func(o *pb.UploadObject) { o.ContentType = "image/png" },
		"generation": func(o *pb.UploadObject) { o.ExpectedObjectId = uuid.NewString() },
	} {
		changed := proto.Clone(commit).(*pb.CommitUploadRequest)
		change(changed.Object)
		_, err = server.CommitUpload(ctx, changed)
		s.Require().ErrorContains(err, "identity conflict", name)
	}
	replay, err := server.CommitUpload(ctx, commit)
	s.Require().NoError(err)
	s.True(proto.Equal(result, replay))
	s.Equal(int64(1), s.MustCount("versions"))
}

func (s *ObjectRepositorySuite) TestUploadConcurrentConflictingBegins() {
	ctx := s.Context()
	begin, _, _ := s.uploadRequests(10)
	other := proto.Clone(begin).(*pb.BeginUploadRequest)
	other.Object.BlobId = uuid.NewString()
	var group sync.WaitGroup
	start := make(chan struct{})
	var errs [2]error
	for i, request := range []*pb.BeginUploadRequest{begin, other} {
		server := s.uploadHandler()
		group.Go(func() {
			<-start
			_, errs[i] = server.BeginUpload(ctx, request)
		})
	}
	close(start)
	group.Wait()
	winner := begin
	if errs[0] != nil {
		winner = other
		errs[0], errs[1] = errs[1], errs[0]
	}
	s.Require().NoError(errs[0])
	s.Require().ErrorContains(errs[1], "identity conflict")
	s.Equal(int64(1), s.MustCount("upload_operations"))
	s.Equal(int64(1), s.MustCountWhere("upload_operations", "blob_id=$1", winner.Object.BlobId))
	s.Equal(int64(1), s.MustCountWhere("versions", "state='pending'"))
}

//go:build integration

package tests

import (
	"sync"

	metadatahandler "github.com/alesplll/grask/services/metadata/internal/handler/metadata"
	bucketrepo "github.com/alesplll/grask/services/metadata/internal/repository/bucket"
	objectrepo "github.com/alesplll/grask/services/metadata/internal/repository/object"
	"github.com/alesplll/grask/shared/pkg/go-kit/client/db/transaction"
	pb "github.com/alesplll/grask/shared/pkg/go/metadata/v1"
	quota "github.com/alesplll/grask/shared/pkg/go/quota/v1"
	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
)

func (s *ObjectRepositorySuite) ledger() quota.QuotaLedgerServer {
	return metadatahandler.NewLedger(s.client.DB(), transaction.NewTransactionManager(s.client.DB()), bucketrepo.NewRepository(s.client))
}

func reservation(c *pb.CommitUploadRequest) *quota.ReserveRequest {
	return &quota.ReserveRequest{Upload: &quota.ReserveUploadRequest{OwnerId: c.Object.OwnerId, BucketId: c.Object.BucketId, OperationId: c.OperationId, VersionId: c.VersionId, Bytes: c.Object.SizeBytes}, OwnerLimits: &quota.GetQuotaResponse{BytesLimit: -1, ObjectsLimit: -1}, BucketLimits: &quota.GetQuotaResponse{BytesLimit: -1, ObjectsLimit: -1}}
}
func (s *ObjectRepositorySuite) reserveUpload(c *pb.CommitUploadRequest) {
	s.T().Helper()
	response, err := s.ledger().Reserve(s.Context(), reservation(c))
	s.Require().NoError(err)
	s.Require().True(response.Allowed)
}

func (s *ObjectRepositorySuite) checkUsage(bytes, objects, buckets int64) {
	s.T().Helper()
	for _, subject := range []string{"user:" + s.ownerID(), "bucket:" + s.bucketID()} {
		result, err := s.ledger().ReadUsage(s.Context(), &quota.GetUsageRequest{SubjectId: subject})
		s.Require().NoError(err)
		s.Equal(bytes, result.Usage.Bytes, subject)
		s.Equal(objects, result.Usage.Objects, subject)
		if subject == "user:"+s.ownerID() {
			s.Equal(buckets, result.Usage.Buckets)
		} else {
			s.Zero(result.Usage.Buckets)
		}
	}
}

func (s *ObjectRepositorySuite) TestQuotaStreamRetryAndRecovery() {
	ctx := s.Context()
	begin, commit, abort := s.uploadRequests(-1)
	server := s.uploadHandler()
	start, err := server.BeginUpload(ctx, begin)
	s.Require().NoError(err)
	commit.VersionId = start.Version.VersionId
	abort.VersionId = commit.VersionId
	_, err = server.CommitUpload(ctx, commit)
	s.Require().ErrorContains(err, "reservation")
	req := reservation(commit)
	req.BucketLimits.BytesLimit = 10
	for _, n := range []int64{0, 3, 3, 10, 5, 11} {
		req.Upload.Bytes = n
		res, err := s.ledger().Reserve(ctx, req)
		s.Require().NoError(err)
		s.Equal(n <= 10, res.Allowed)
	}
	s.checkUsage(10, 1, 1)
	wrong := proto.Clone(req).(*quota.ReserveRequest)
	wrong.Upload.VersionId = uuid.NewString()
	_, err = s.ledger().Reserve(ctx, wrong)
	s.Require().ErrorContains(err, "identity conflict")
	j := objectrepo.UploadJournal{DB: s.client.DB()}
	s.Require().NoError(j.Recover(ctx))
	s.checkUsage(10, 1, 1)
	s.MustExec("UPDATE upload_operations SET created_at=now()-interval '25 hours'")
	for range 2 {
		s.Require().NoError(j.Recover(ctx))
		s.checkUsage(0, 0, 1)
	}
	result, err := server.CommitUpload(ctx, commit)
	s.Require().NoError(err)
	s.True(result.Aborted)
	_, err = s.ledger().Reserve(ctx, req)
	s.Require().Error(err)
	s.Equal(int64(1), s.MustCount("object_delete_outbox"))
}

func (s *ObjectRepositorySuite) TestQuotaConcurrentGrowth() {
	ctx := s.Context()
	begin, commit, _ := s.uploadRequests(10)
	var requests []*quota.ReserveRequest
	for range 8 {
		begin.OperationId = uuid.NewString()
		begin.Object.BlobId = uuid.NewString()
		begin.Object.Key = uuid.NewString()
		start, err := s.uploadHandler().BeginUpload(ctx, begin)
		s.Require().NoError(err)
		commit.OperationId, commit.VersionId = begin.OperationId, start.Version.VersionId
		req := reservation(commit)
		req.OwnerLimits.ObjectsLimit = 1
		requests = append(requests, req)
	}
	var wg sync.WaitGroup
	var errors [8]error
	var results [8]*quota.CheckQuotaResponse
	start := make(chan struct{})
	for i, r := range requests {
		ledger := s.ledger()
		wg.Go(func() { <-start; results[i], errors[i] = ledger.Reserve(ctx, r) })
	}
	close(start)
	wg.Wait()
	allowed := 0
	for i, res := range results {
		s.Require().NoError(errors[i])
		if res.Allowed {
			allowed++
			again, err := s.ledger().Reserve(ctx, requests[i])
			s.Require().NoError(err)
			s.True(again.Allowed)
		}
	}
	s.Equal(1, allowed)
	s.checkUsage(10, 1, 1)
}

func (s *ObjectRepositorySuite) TestQuotaRetainedVersionsAndDeleteReplay() {
	ctx := s.Context()
	begin, commit, _ := s.uploadRequests(10)
	s.MustExec("UPDATE buckets SET versioning_enabled=true WHERE id=$1", s.bucketID())
	server := s.uploadHandler()
	versions := []string{}
	for i := range 2 {
		pending, err := server.BeginUpload(ctx, begin)
		s.Require().NoError(err)
		commit.OperationId = begin.OperationId
		commit.VersionId = pending.Version.VersionId
		commit.Object = proto.Clone(begin.Object).(*pb.UploadObject)
		commit.Object.Etag = "same"
		s.reserveUpload(commit)
		s.checkUsage(int64(i+1)*10, int64(i+1), 1)
		for range 2 {
			result, err := server.CommitUpload(ctx, commit)
			s.Require().NoError(err)
			s.True(result.Committed)
			s.reserveUpload(commit)
			s.checkUsage(int64(i+1)*10, int64(i+1), 1)
		}
		versions = append(versions, commit.VersionId)
		begin.OperationId = uuid.NewString()
		begin.Object.BlobId = uuid.NewString()
		begin.Object.ExpectedObjectId = pending.Version.ObjectId
	}
	marker, err := s.repo.Delete(ctx, s.bucketName(), "key", "")
	s.Require().NoError(err)
	s.True(marker.DeleteMarker)
	s.checkUsage(20, 2, 1)
	for i, id := range versions {
		_, err = s.repo.Delete(ctx, s.bucketName(), "key", id)
		s.Require().NoError(err)
		_, err = s.repo.Delete(ctx, s.bucketName(), "key", id)
		s.Require().Error(err)
		s.checkUsage(int64(1-i)*10, int64(1-i), 1)
	}
	// A late successful reserve/commit replay cannot charge a deleted version.
	s.reserveUpload(commit)
	_, err = server.CommitUpload(ctx, commit)
	s.Require().NoError(err)
	s.checkUsage(0, 0, 1)
}

func (s *ObjectRepositorySuite) TestQuotaBucketRace() {
	ctx := s.Context()
	owner := s.ownerID()
	var wg sync.WaitGroup
	var results [6]*quota.CreateBucketResponse
	var errs [6]error
	start := make(chan struct{})
	for i := range results {
		ledger := s.ledger()
		wg.Go(func() {
			<-start
			results[i], errs[i] = ledger.CreateLimitedBucket(ctx, &quota.CreateLimitedBucketRequest{
				Bucket: &quota.CreateBucketRequest{OwnerId: owner, Name: uuid.NewString()}, BucketsLimit: 1,
			})
		})
	}
	close(start)
	wg.Wait()
	created := 0
	for i, result := range results {
		s.Require().NoError(errs[i])
		if !result.Denied {
			created++
			s.NotEmpty(result.BucketId)
		}
	}
	s.Equal(1, created)
	s.checkUsage(0, 0, 1)
}

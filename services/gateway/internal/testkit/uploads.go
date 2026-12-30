package testkit

import (
	"context"

	pb "github.com/alesplll/grask/shared/pkg/go/metadata/v1"
	quota "github.com/alesplll/grask/shared/pkg/go/quota/v1"
	storage "github.com/alesplll/grask/shared/pkg/go/storage/v1"
	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type UploadState struct {
	DenyAfter, LoseResponses                  int
	BeginTimeout, CommitTimeout, AbortTimeout bool
	Begins                                    int
	FailQuota, FailPublish, FailAbort         bool
	WrongVersion                              bool
	LoseQuotaResponse                         bool
	Checks, Commits, Aborts, Refunds          int
	Usage, Objects                            int64
	OperationID, Subject, Bucket              string
	reserved                                  *pb.UploadVersion
	published                                 *pb.UploadResult
}

func (u *Upstream) registerUploads(registrar grpc.ServiceRegistrar) {
	pb.RegisterUploadServiceServer(registrar, &uploadServer{u: u})
	quota.RegisterQuotaServiceServer(registrar, &quotaServer{u: u})
}

func (s *storageServer) StoreOwnedObject(stream storage.DataStorageService_StoreOwnedObjectServer) error {
	return s.StoreObject(stream)
}

type uploadServer struct {
	pb.UnimplementedUploadServiceServer
	u *Upstream
}
type quotaServer struct {
	quota.UnimplementedQuotaServiceServer
	u *Upstream
}

func (s *uploadServer) BeginUpload(ctx context.Context, r *pb.BeginUploadRequest) (*pb.UploadResult, error) {
	if s.u.OnMetadata != nil {
		if err := s.u.OnMetadata(ctx, "BeginUpload"); err != nil {
			return nil, err
		}
	}
	s.u.Lock()
	defer s.u.Unlock()
	a := &s.u.Upload
	a.Begins++
	if r.Object.GetOwnerId() != s.u.OwnerID || (a.BeginTimeout && a.Begins == 2 && a.OperationID != r.OperationId) {
		return nil, status.Error(codes.InvalidArgument, "changed operation scope")
	}
	if a.OperationID != r.OperationId {
		a.reserved = &pb.UploadVersion{VersionId: uuid.NewString(), ObjectId: uuid.NewString()}
		a.published = nil
	}
	a.OperationID = r.OperationId
	if a.BeginTimeout && a.Begins == 1 {
		return nil, status.Error(codes.DeadlineExceeded, "begin response lost")
	}
	return &pb.UploadResult{Version: a.reserved}, nil
}

func (s *uploadServer) CommitUpload(_ context.Context, r *pb.CommitUploadRequest) (*pb.UploadResult, error) {
	u := s.u
	u.Lock()
	defer u.Unlock()
	a := &u.Upload
	a.Commits++
	if r.VersionId != a.reserved.GetVersionId() || a.OperationID != r.OperationId || u.Blobs[r.Object.BlobId] == nil {
		return nil, status.Error(codes.InvalidArgument, "unknown operation or blob")
	}
	if a.FailPublish {
		return nil, status.Error(codes.Internal, "cannot publish")
	}
	if a.published == nil {
		a.published = &pb.UploadResult{Committed: true, Version: a.reserved}
		if a.WrongVersion {
			a.published.Version = &pb.UploadVersion{VersionId: uuid.NewString(), ObjectId: a.reserved.ObjectId}
		}
	}
	if a.CommitTimeout && a.Commits == 1 {
		return nil, status.Error(codes.DeadlineExceeded, "commit response lost")
	}
	if a.Commits <= a.LoseResponses {
		return nil, status.Error(codes.Unavailable, "response lost")
	}
	return a.published, nil
}
func (s *uploadServer) AbortUpload(_ context.Context, r *pb.AbortUploadRequest) (*pb.UploadResult, error) {
	s.u.Lock()
	defer s.u.Unlock()
	a := &s.u.Upload
	a.Aborts++
	if r.VersionId != a.reserved.GetVersionId() || r.OwnerId != s.u.OwnerID || a.OperationID != r.OperationId {
		return nil, status.Error(codes.InvalidArgument, "wrong operation scope")
	}
	if a.AbortTimeout && a.Aborts == 1 {
		return nil, status.Error(codes.DeadlineExceeded, "abort response lost")
	}
	if a.FailAbort {
		return nil, status.Error(codes.Unavailable, "offline")
	}
	if a.published != nil {
		return a.published, nil
	}
	if a.Objects != 0 {
		a.Refunds++
		a.Usage = 0
		a.Objects = 0
	}
	return &pb.UploadResult{Aborted: true}, nil
}

func (s *quotaServer) ReserveUpload(_ context.Context, r *quota.ReserveUploadRequest) (*quota.CheckQuotaResponse, error) {
	s.u.Lock()
	defer s.u.Unlock()
	a := &s.u.Upload
	a.Checks++
	if a.FailQuota {
		return nil, status.Error(codes.Unavailable, "offline")
	}
	if a.DenyAfter > 0 && a.Checks >= a.DenyAfter {
		return &quota.CheckQuotaResponse{}, nil
	}
	if r.OwnerId != s.u.OwnerID || r.VersionId != a.reserved.GetVersionId() || r.OperationId != a.OperationID {
		return nil, status.Error(codes.InvalidArgument, "unknown reservation")
	}
	a.Subject, a.Bucket = "user:"+r.OwnerId, "bucket:"+r.BucketId
	a.Usage = max(a.Usage, r.Bytes)
	a.Objects = 1
	if a.LoseQuotaResponse && a.Checks == 1 {
		return nil, status.Error(codes.DeadlineExceeded, "reservation acknowledged too late")
	}
	return &quota.CheckQuotaResponse{Allowed: true}, nil
}

func (s *quotaServer) CreateBucket(ctx context.Context, r *quota.CreateBucketRequest) (*quota.CreateBucketResponse, error) {
	v, err := (&metadataServer{u: s.u}).CreateBucket(ctx, &pb.CreateBucketRequest{Name: r.Name, OwnerId: r.OwnerId})
	if err != nil {
		return nil, err
	}
	return &quota.CreateBucketResponse{BucketId: v.BucketId}, nil
}

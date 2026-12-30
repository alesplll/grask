package object

import (
	"context"
	"io"
	"time"

	domainerrors "github.com/alesplll/grask/services/gateway/internal/errors/domain_errors"
	quota "github.com/alesplll/grask/shared/pkg/go/quota/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type reservation struct {
	service                           quota.QuotaServiceClient
	timeout                           time.Duration
	owner, bucket, operation, version string
	bytes                             int64
}

// A lost response can be retried with the same absolute total. Never replay
// the HTTP reader or a Storage write to recover a quota acknowledgement.
func (r *reservation) reserve(ctx context.Context, n int64) error {
	req := &quota.ReserveUploadRequest{OwnerId: r.owner, BucketId: r.bucket, OperationId: r.operation, VersionId: r.version, Bytes: r.bytes + n}
	for attempt := 0; ; attempt++ {
		call, cancel := context.WithTimeout(ctx, r.timeout)
		response, err := r.service.ReserveUpload(call, req)
		cancel()
		if err != nil || response == nil {
			if attempt == 0 && ctx.Err() == nil && (status.Code(err) == codes.Unavailable || status.Code(err) == codes.DeadlineExceeded) {
				continue
			}
			return domainerrors.ErrQuotaUnavailable
		}
		if !response.Allowed {
			return domainerrors.ErrQuotaExceeded
		}
		r.bytes = req.Bytes
		return nil
	}
}

// For chunked HTTP reserve new bytes before forwarding them to the gRPC stream.
type meteredReader struct {
	ctx   context.Context
	body  io.Reader
	quota *reservation
}

func (m *meteredReader) Read(p []byte) (int, error) {
	n, err := m.body.Read(p)
	if n > 0 {
		if reserveErr := m.quota.reserve(m.ctx, int64(n)); reserveErr != nil {
			return 0, reserveErr
		}
	}
	return n, err
}
